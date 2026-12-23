//! `ALTER TABLE ... ADD CONSTRAINT ... NOT NULL` execution.

use anydb_base::DatabaseId;

use super::{resolve::*, validate::*, *};
use crate::engine::OrgId;

/// Validates and installs a `NOT NULL` table constraint (including partitioned leaves).
pub(super) async fn exec_add_not_null<B: KvStore + Clone + 'static>(
  req: AddConstraintReq<'_, '_, B>,
  tc: &TableConstraint<'_>,
  attrs: &ConstraintAttrs,
  explicit_name: Option<&str>,
  is_partitioned: bool,
) -> PgResult<()> {
  let AddConstraintReq {
    ctx,
    bridge,
    embed,
    dirty,
    rollback,
    ..
  } = req;
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  if attrs.not_valid {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "NOT NULL constraints cannot be marked NOT VALID",
    ));
  }
  let col_li = resolve_local_col_li(arena, &embed.meta, tc.column_li)?;
  let [cid] = col_li.as_slice() else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "NOT NULL constraint requires exactly one column",
    ));
  };
  let col_name = embed
    .meta
    .column(*cid)
    .map_or("col", |c| c.name.as_str())
    .to_owned();
  let name = resolve_constraint_name(
    engine,
    auth,
    &embed.meta,
    explicit_name,
    &format!("{}_{}_not_null", embed.meta.name.as_str(), col_name),
    false,
  )?;
  let target_meta_li = collect_target_meta_li(engine, auth, &embed.meta, is_partitioned);
  for target_meta in &target_meta_li {
    let store =
      TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
    let target_cid = if target_meta.table_id == embed.meta.table_id {
      *cid
    } else {
      map_parent_col_id(&embed.meta, target_meta, *cid)
    };
    let row_li = scan_rows_with_ctx(engine, bridge, &store, &[target_cid], budget).await?;
    for (_, val_li) in &row_li {
      if val_li
        .iter()
        .find(|(id, _)| *id == target_cid)
        .is_none_or(|(_, val)| val.is_null())
      {
        let target_col_name = target_meta
          .column(target_cid)
          .map_or(col_name.as_str(), |c| c.name.as_str());
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "column \"{target_col_name}\" of relation \"{}\" contains null values",
              target_meta.name.as_str()
            ),
          )
          .with_table(target_meta.name.as_str())
          .with_column(target_col_name),
        ));
      }
    }
  }
  if let Some(col) = embed.meta.column_li.iter_mut().find(|c| c.col_id == *cid) {
    col.not_null = true;
  }
  let con_oid = engine
    .alloc_nonzero_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let con = ConstraintMeta {
    name: LocalHipStr::from(name.as_str()),
    pg_oid: con_oid,
    kind: ConstraintKind::NotNull,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![*cid],
    expr_raw: None,
  };
  embed.meta.constraint_li.push(con.clone());
  *dirty = true;
  if is_partitioned && !attrs.no_inherit {
    propagate_constraint_to_leaves(LeafPropagateReq {
      engine,
      auth,
      parent_meta: &embed.meta,
      con: &con,
      fk: None,
      rollback,
      budget,
    })
    .await?;
  }
  Ok(())
}
