use anydb_base::OwnedDatum;
use anydb_pg_parser::{DeleteStmt, InsertSource, InsertStmt, UpdateStmt};
use anydb_trigger::Action;

use super::{
  super::coerce_for_column,
  exec::{eval_expr, eval_values, fetch_rows, fire_instead, run_select},
  returning::ReturningProjReq,
  *,
};

/// Builds the `INSERT` row and fires the view triggers.
pub(super) async fn view_insert<B: KvStore + Clone + 'static>(
  ctx: &mut ViewWriteCtx<'_, B>,
  insert: &InsertStmt<'_>,
) -> PgResult<()> {
  let bridge = ctx.bridge;
  let catalog = ctx.catalog;
  let meta = ctx.meta;
  let parsed = ctx.parsed;
  let sql = ctx.sql;
  let trigger_set = ctx.trigger_set;
  let returning = ctx.returning;
  let budget = ctx.budget;
  let abort = ctx.abort;
  let host = &mut *ctx.host;
  let out_rows = &mut *ctx.out_rows;
  let affected = &mut *ctx.affected;
  if insert.on_conflict.is_some() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT is not supported on a view target",
    ));
  }
  let target_col_li = if insert.column_li.is_empty() {
    meta.column_li.iter().map(|col| col.col_id).collect()
  } else {
    let mut out = Vec::new();
    let column_li = node_list_idents(&parsed.arena, insert.column_li)
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "invalid INSERT column list"))?;
    for part in column_li {
      let ord = column_ordinal(meta, &part)?;
      out.push(meta.column_li[ord].col_id);
    }
    out
  };
  let source_rows: Vec<Vec<OwnedDatum>> = match &insert.source {
    InsertSource::DefaultValues => vec![Vec::new()],
    InsertSource::Values(row_li) => eval_values(parsed, sql, meta, host, *row_li)?,
    InsertSource::Query(query_id) => {
      let query_sql = parsed.stmt(*query_id).span().slice(sql);
      run_select(bridge, catalog, query_sql).await?
    }
  };
  for source in source_rows {
    let mut values = vec![OwnedDatum::Null; meta.column_li.len()];
    if source.len() > target_col_li.len() {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "INSERT has more expressions than target columns",
      ));
    }
    for (idx, &col_id) in target_col_li.iter().enumerate() {
      let ord = RowImage::ordinal(meta, col_id)
        .ok_or_else(|| pg_error(SQLSTATE_UNDEFINED_COLUMN, "INSERT target column vanished"))?;
      let value = source.get(idx).cloned().unwrap_or(OwnedDatum::Null);
      values[ord] = coerce_for_column(&meta.column_li[ord], value)?;
    }
    let new = RowImage::new(values);
    let action = fire_instead(ViewFireReq {
      bridge,
      meta,
      set: trigger_set,
      event: Event::Insert,
      old: None,
      new: Some(new),
      host: &mut *host,
      budget,
      abort,
    })
    .await?;
    let row = match action {
      Action::Proceed(row) => row,
      Action::Continue => continue,
      Action::Skip => continue,
    };
    *affected += 1;
    returning.project(ReturningProjReq {
      parsed,
      sql,
      meta,
      host: &*host,
      old: None,
      new: Some(&row),
      out_rows: &mut *out_rows,
    })?;
  }
  Ok(())
}

/// Builds one `UPDATE` row image per selected row and fires the view triggers.
pub(super) async fn view_update<B: KvStore + Clone + 'static>(
  ctx: &mut ViewWriteCtx<'_, B>,
  update: &UpdateStmt<'_>,
) -> PgResult<()> {
  let bridge = ctx.bridge;
  let catalog = ctx.catalog;
  let meta = ctx.meta;
  let relation_sql = ctx.relation_sql;
  let parsed = ctx.parsed;
  let sql = ctx.sql;
  let trigger_set = ctx.trigger_set;
  let returning = ctx.returning;
  let budget = ctx.budget;
  let abort = ctx.abort;
  let host = &mut *ctx.host;
  let out_rows = &mut *ctx.out_rows;
  let affected = &mut *ctx.affected;
  let rows = fetch_rows(
    bridge,
    catalog,
    relation_sql,
    update.where_clause,
    parsed,
    sql,
  )
  .await?;
  let mut assign_li = Vec::new();
  for &id in parsed.arena.list_slice(update.set_li) {
    let Node::Assign(assign) = parsed.arena.node(id) else {
      continue;
    };
    let name = assignment_column(parsed, assign.target)?;
    let ord = column_ordinal(meta, &name)?;
    let value_sql = parsed.expr(assign.value).span().slice(sql).to_owned();
    assign_li.push((
      ord,
      value_sql,
      matches!(parsed.expr(assign.value), Expr::Default { .. }),
    ));
  }
  for row in rows {
    let old = RowImage::new(row);
    let mut new = old.clone();
    for (ord, value_sql, is_default) in &assign_li {
      let value = if *is_default {
        OwnedDatum::Null
      } else {
        eval_expr(host, meta, value_sql, Some(&old), None)?
      };
      new.val_li[*ord] = coerce_for_column(&meta.column_li[*ord], value)?;
    }
    let action = fire_instead(ViewFireReq {
      bridge,
      meta,
      set: trigger_set,
      event: Event::Update,
      old: Some(&old),
      new: Some(new),
      host: &mut *host,
      budget,
      abort,
    })
    .await?;
    let row = match action {
      Action::Proceed(row) => row,
      Action::Continue => continue,
      Action::Skip => continue,
    };
    *affected += 1;
    returning.project(ReturningProjReq {
      parsed,
      sql,
      meta,
      host: &*host,
      old: Some(&old),
      new: Some(&row),
      out_rows: &mut *out_rows,
    })?;
  }
  Ok(())
}

/// Fires the view `DELETE` triggers for each selected row.
pub(super) async fn view_delete<B: KvStore + Clone + 'static>(
  ctx: &mut ViewWriteCtx<'_, B>,
  delete: &DeleteStmt<'_>,
) -> PgResult<()> {
  let bridge = ctx.bridge;
  let catalog = ctx.catalog;
  let meta = ctx.meta;
  let relation_sql = ctx.relation_sql;
  let parsed = ctx.parsed;
  let sql = ctx.sql;
  let trigger_set = ctx.trigger_set;
  let returning = ctx.returning;
  let budget = ctx.budget;
  let abort = ctx.abort;
  let host = &mut *ctx.host;
  let out_rows = &mut *ctx.out_rows;
  let affected = &mut *ctx.affected;
  let rows = fetch_rows(
    bridge,
    catalog,
    relation_sql,
    delete.where_clause,
    parsed,
    sql,
  )
  .await?;
  for row in rows {
    let old = RowImage::new(row);
    let action = fire_instead(ViewFireReq {
      bridge,
      meta,
      set: trigger_set,
      event: Event::Delete,
      old: Some(&old),
      new: None,
      host: &mut *host,
      budget,
      abort,
    })
    .await?;
    let row = match action {
      Action::Skip => continue,
      Action::Continue | Action::Proceed(_) => old,
    };
    *affected += 1;
    returning.project(ReturningProjReq {
      parsed,
      sql,
      meta,
      host: &*host,
      old: Some(&row),
      new: None,
      out_rows: &mut *out_rows,
    })?;
  }
  Ok(())
}
