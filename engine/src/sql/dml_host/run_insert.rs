// `INSERT ... [ON CONFLICT ...] [RETURNING ...]` through `InsertExec`.

use crate::sql::dml_host::host::{HostCfg, HostKind};

/// Whether a default expression calls `nextval(...)`.
pub(super) fn is_nextval_expr(expr: &str) -> bool {
  let lower = expr.to_ascii_lowercase();
  lower.match_indices("nextval").any(|(start, _)| {
    lower[start.saturating_add("nextval".len())..]
      .trim_start()
      .starts_with('(')
  })
}

/// One omitted column whose catalog default is evaluated per row.
struct DefaultColumn {
  /// Target column.
  col_id: ColId,
  /// Stored default expression.
  expr: String,
}

/// Precompiled mapping from one insert row to the executor input layout.
///
/// Source columns are looked up once instead of scanning the supplied list for
/// every output column of every row, so a wide `INSERT`/`COPY` costs `O(C)` per
/// row rather than `O(C^2)`.
pub(super) struct InsertRowMapper {
  /// Position in `source_row` of every output column, when supplied.
  pub(super) source_pos_li: Vec<Option<usize>>,
  /// Position in the catalog default list of every omitted output column.
  pub(super) default_pos_li: Vec<Option<usize>>,
}

impl InsertRowMapper {
  /// Builds the mapping of `cfg_col_li` against the supplied and default columns.
  pub(super) fn new(
    cfg_col_li: &[ColId],
    target_col_li: &[ColId],
    default_col_id_li: &[ColId],
  ) -> Self {
    let mut source_map = HashMap::default();
    for (pos, col) in target_col_li.iter().enumerate() {
      // A repeated target column keeps its last occurrence, matching the
      // previous reverse scan over the supplied list.
      source_map.insert(*col, pos);
    }
    let mut default_map = HashMap::default();
    for (pos, col) in default_col_id_li.iter().enumerate() {
      default_map.insert(*col, pos);
    }
    let source_pos_li: Vec<Option<usize>> = cfg_col_li
      .iter()
      .map(|col| source_map.get(col).copied())
      .collect();
    let default_pos_li: Vec<Option<usize>> = cfg_col_li
      .iter()
      .zip(&source_pos_li)
      .map(|(col, supplied)| {
        supplied
          .is_none()
          .then(|| default_map.get(col).copied())
          .flatten()
      })
      .collect();
    Self {
      source_pos_li,
      default_pos_li,
    }
  }
}

async fn run_insert<B: KvClient>(
  ctx: DmlExecCtx<'_, B>,
  insert: &InsertNode,
  defer_autoid: bool,
) -> PgResult<DmlOut<B>> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(insert.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let target_col_li = col_ref_li(plan_ref, insert.col_li.clone())?;
  super::default::reject_generated_insert(&table, &target_col_li)?;
  if let Some(conflict) = &insert.on_conflict
    && let ConflictAction::Update { set_li, .. } = &conflict.action
  {
    if let Some(trigger_set) = bridge.engine.tier2.trigger_set(table.table_id.get()) {
      let role = bridge
        .guc
        .get("session_replication_role")
        .and_then(|raw| ReplRole::parse(raw))
        .unwrap_or_default();
      trigger_set
        .check_on_conflict_update(role)
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    }
    for assignment in assignment_li(plan_ref, set_li.clone())? {
      super::default::reject_generated_update_col(&table, assignment.col_id)?;
    }
  }
  let mut expr_li = Vec::new();
  if insert.source_plan.is_none() {
    expr_li.extend(expr_ref_li(plan_ref, insert.source_li.clone())?);
  }
  if let Some(check) = insert.check {
    expr_li.push(check);
  }
  if let Some(conflict) = &insert.on_conflict {
    if let Some(expr) = conflict.using_filter {
      expr_li.push(expr);
    }
    if let Some(expr) = conflict.check {
      expr_li.push(expr);
    }
    match &conflict.action {
      ConflictAction::Update {
        set_li,
        where_clause,
      } => {
        for assignment in assignment_li(plan_ref, set_li.clone())? {
          expr_li.push(assignment.value);
        }
        if let Some(expr) = where_clause {
          expr_li.push(*expr);
        }
      }
      ConflictAction::Select { where_clause, .. } => {
        if let Some(expr) = where_clause {
          expr_li.push(*expr);
        }
      }
      ConflictAction::Nothing => {}
    }
  }
  expr_li.extend(expr_ref_li(plan_ref, insert.returning_li.clone())?);
  let (stmt_slot, corr) = dml_statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::clone(ctx.plan_rc);
  let mut cfg_col_li = target_col_li.clone();
  let mut default_col_li = Vec::new();
  for col in &full {
    if target_col_li.contains(col) || Some(*col) == table.identity_col {
      continue;
    }
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.attgenerated != GeneratedKind::None {
      continue;
    }
    if let Some(OwnedDatum::Text(expr)) = &column.default_val
      && !is_nextval_expr(expr.as_str())
    {
      cfg_col_li.push(*col);
      default_col_li.push(DefaultColumn {
        col_id: *col,
        expr: expr.to_string(),
      });
    }
  }
  let pk_col_li = target_pk_col_li(&table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  // The binder already casts every source column to the target type, so a
  // plain `INSERT ... SELECT` whose columns are all supplied can feed the
  // compiled source pipeline straight into the insert executor.
  let stream_input =
    insert.source_plan.is_some() && default_col_li.is_empty() && !pk_col_li.is_empty();
  let source_row_li = if stream_input {
    Vec::new()
  } else if let Some(source) = insert.source_plan {
    pinned(|| {
      execute_query_plan_with_cte(
        bridge,
        ctx.plan,
        ctx.param_li.to_vec(),
        Some(source),
        None,
        Some(ctx.cte_state),
      )
    })
    .await?
  } else {
    super::util_bridge::value_row_li(&ctx, (insert.source_li.clone(), insert.row_len)).await?
  };
  let row_id_cnt = if pk_col_li.is_empty() {
    source_row_li.len()
  } else {
    0
  };
  let row_id_li = reserve_row_id_li(bridge, &table, row_id_cnt).await?;
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Insert,
      target_col_li: target_col_li.clone(),
      conflict_update_col_li: conflict_update_col_li(&ctx, insert),
      row_id_li,
      defer_autoid,
    },
  );
  let mut default_host = if default_col_li.is_empty() {
    None
  } else {
    bridge.routine_host()
  };
  let default_col_id_li: Vec<ColId> = default_col_li.iter().map(|entry| entry.col_id).collect();
  let mapper = InsertRowMapper::new(&cfg_col_li, &target_col_li, &default_col_id_li);
  let mut input_row_li = Vec::with_capacity(source_row_li.len());
  for source_row in source_row_li {
    let mut row = Vec::with_capacity(cfg_col_li.len());
    for (idx, col) in cfg_col_li.iter().enumerate() {
      if let Some(pos) = mapper.source_pos_li[idx] {
        let value = &source_row[pos];
        let value = match table.column(*col) {
          Some(column) => coerce_for_column(column, value.clone())?,
          None => value.clone(),
        };
        row.push(value);
        continue;
      }
      let Some(pos) = mapper.default_pos_li[idx] else {
        row.push(OwnedDatum::Null);
        continue;
      };
      let default = &default_col_li[pos];
      let value = match default_host.as_mut() {
        Some(default_host) => {
          prefetch_default_nextval_li(bridge, &default.expr).await?;
          let raw = default_host
            .eval_row_expr(&table, default.expr.as_str(), None, None)
            .map_err(pl_diag_err)?;
          coerce_for_column(
            table
              .column(*col)
              .ok_or_else(|| internal("default column is missing"))?,
            raw,
          )?
        }
        None => OwnedDatum::Null,
      };
      row.push(value);
    }
    input_row_li.push(row);
  }
  let out_ty = if insert.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, insert.returning_li.clone())?
  };
  let conflict_parts = insert
    .on_conflict
    .as_ref()
    .map(|conflict| conflict_spec(&ctx, &plan_rc, &full, conflict, ctx.slot))
    .transpose()?;
  let returning = if insert.returning_li.is_empty() {
    None
  } else {
    Some(returning_spec(
      &ctx,
      &plan_rc,
      insert.returning_li.clone(),
      insert.returning_old_new.as_ref(),
      &insert.sys_col_li,
      ctx.slot,
    )?)
  };
  let input = if stream_input {
    let source = insert
      .source_plan
      .ok_or_else(|| internal("INSERT source plan is missing"))?;
    compile_dml_input(
      bridge,
      ctx.plan,
      source,
      ctx.param_li,
      ctx.cte_state,
      ctx.sys_host.clone(),
    )
    .await?
  } else {
    values_exec(input_type_li(&table, &cfg_col_li), input_row_li)
  };
  let cfg = InsertCfg {
    col_li: cfg_col_li,
    table_col_li: full.clone(),
    pk_col_li,
    out_ty,
    where_pred: None,
  };
  let mut exec = InsertExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  )
  .map_err(exec_diag)?;
  if let Some(corr) = corr {
    exec = exec.with_correlated(corr);
  }
  if let Some((spec, target_col_li, arbiter_index_li)) = &conflict_parts {
    exec = exec.with_conflict(spec.clone());
    if !target_col_li.is_empty() {
      exec = exec.with_conflict_target(target_col_li.clone());
    }
    if !arbiter_index_li.is_empty() {
      exec = exec.with_arbiter_index_li(arbiter_index_li.clone());
    }
  }
  if let Some(returning) = returning {
    exec = exec.with_returning(returning);
  }
  if let Some(check) = insert.check {
    exec = exec.with_check(bound_pred(&plan_rc, check, ctx.slot));
  }
  if let Some(auto_id) = deferred_identity(bridge, &table, &full, defer_autoid)? {
    exec = exec.with_auto_id(auto_id);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let mut row_li = Vec::new();
  while let Some(chunk) = pinned(|| exec.next_chunk_with_host(&mut exec_ctx, &mut host))
    .await
    .map_err(exec_diag)?
  {
    for row_idx in 0..chunk.row_len() {
      let mut row = Vec::with_capacity(chunk.col_len());
      for col_idx in 0..chunk.col_len() {
        row.push(chunk.owned(row_idx, col_idx).unwrap_or(OwnedDatum::Null));
      }
      row_li.push(row);
    }
  }
  let affected_cnt = exec
    .inserted_cnt()
    .saturating_add(exec.updated_cnt())
    .saturating_add(exec.selected_cnt())
    .max(host.affected_cnt());
  Ok(DmlOut {
    row_li,
    affected_cnt,
    tag: String::from("INSERT"),
    auto_id_fetch_cnt: exec.auto_id_fetch_cnt(),
    copy_out: None,
    copy_in: None,
  })
}

/// Columns the conflict `UPDATE` action assigns, used by row triggers.
fn conflict_update_col_li<B: KvClient>(ctx: &DmlExecCtx<'_, B>, insert: &InsertNode) -> Vec<ColId> {
  let Some(conflict) = &insert.on_conflict else {
    return Vec::new();
  };
  let ConflictAction::Update { set_li, .. } = &conflict.action else {
    return Vec::new();
  };
  assignment_li(ctx.plan_ref, set_li.clone())
    .map(|assignment_li| assignment_li.into_iter().map(|item| item.col_id).collect())
    .unwrap_or_default()
}

#[cfg(test)]
mod insert_mapper_tests {
  use anydb_base::ColId;

  use super::InsertRowMapper;

  #[test]
  fn mapper_precompiles_source_and_default_positions() {
    let mapper = InsertRowMapper::new(
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
      &[ColId::new(3), ColId::new(1)],
      &[ColId::new(2)],
    );
    assert_eq!(mapper.source_pos_li, vec![Some(1), None, Some(0)]);
    assert_eq!(mapper.default_pos_li, vec![None, Some(0), None]);
  }

  #[test]
  fn mapper_keeps_last_duplicate_source_position() {
    let mapper = InsertRowMapper::new(&[ColId::new(1)], &[ColId::new(1), ColId::new(1)], &[]);
    assert_eq!(mapper.source_pos_li, vec![Some(1)]);
  }
}
