//! `UPDATE`, `DELETE` and `MERGE` through the shared executors.

use anydb_exec::{
  DeleteCfg, DeleteExec, HashJoinExec, JoinKind, MergeActionSpec, MergeCfg, MergeExec, MergeWhen,
  PhysExec, ScalarExpr, UpdateCfg, UpdateExec,
};
use anydb_plan::MergeActionPlan;
use anydb_spi_kv::KvStore;
use ihash::HashMap;

use super::*;
use crate::sql::dml_host::{
  host::{EmbedDmlHost, HostCfg, HostKind},
  scan::{TargetFetchReq, load_dml_target_row_li, target_input_exec, target_input_row_li},
};

/// Compiles the `FROM`/`USING` relations into one streaming cross product.
async fn extra_input_exec<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  plan_id_li: &[PlanId],
) -> PgResult<Option<Box<PhysExec<B>>>> {
  let mut plan_iter = plan_id_li.iter();
  let Some(first) = plan_iter.next() else {
    return Ok(None);
  };
  let mut acc = compile_dml_input(
    ctx.bridge,
    ctx.plan,
    *first,
    ctx.param_li,
    ctx.cte_state,
    ctx.sys_host.clone(),
  )
  .await?;
  for plan_id in plan_iter {
    let next = compile_dml_input(
      ctx.bridge,
      ctx.plan,
      *plan_id,
      ctx.param_li,
      ctx.cte_state,
      ctx.sys_host.clone(),
    )
    .await?;
    let mut out_ty = acc.schema().to_vec();
    out_ty.extend_from_slice(next.schema());
    // `join_row` emits `probe || build`, so the accumulator stays on the left.
    acc = Box::new(PhysExec::HashJoin(Box::new(HashJoinExec::new(
      next,
      acc,
      Vec::new(),
      Vec::new(),
      JoinKind::Inner,
      out_ty,
    ))));
  }
  Ok(Some(acc))
}

/// Joins the scanned target rows with the `FROM`/`USING` cross product.
fn joined_input_exec<B: KvStore + Clone + 'static>(
  target: Box<PhysExec<B>>,
  extra: Option<Box<PhysExec<B>>>,
) -> Box<PhysExec<B>> {
  let Some(extra) = extra else {
    return target;
  };
  let mut out_ty = target.schema().to_vec();
  out_ty.extend_from_slice(extra.schema());
  Box::new(PhysExec::HashJoin(Box::new(HashJoinExec::new(
    extra,
    target,
    Vec::new(),
    Vec::new(),
    JoinKind::Inner,
    out_ty,
  ))))
}

/// Materializes the target rows one `MERGE` scans.
///
/// A `MERGE` pairs the whole target with its source, so the target is
/// materialized once by the shared operator itself.
async fn target_row_li<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
  filter_opt: Option<ExprId>,
) -> PgResult<Vec<scan::DmlTargetRow>> {
  let store_li = super::partition::collect_target_store_li(ctx.bridge, table, handle)?;
  let mut txn = ctx.bridge.txn.lock().await;
  load_dml_target_row_li(
    &mut txn,
    TargetFetchReq {
      table,
      plan_ref: ctx.plan_ref,
      slot: ctx.slot,
      filter_opt,
      allow_point_get: true,
      store_li,
      now_micro: ctx.bridge.stmt_now_micro,
    },
  )
  .await
}

/// Resolves the projection slot of every column once.
///
/// An assignment mapping is then `O(1)` per column instead of a fresh linear
/// scan of the full projection.
fn column_slot_map(full: &[ColId]) -> ihash::HashMap<ColId, usize> {
  let mut map = HashMap::default();
  for (slot, col) in full.iter().enumerate() {
    map.entry(*col).or_insert(slot);
  }
  map
}

/// Executes one `UPDATE ... [FROM ...]`.
pub(super) async fn run_update<B: KvStore + Clone + 'static>(
  ctx: DmlExecCtx<'_, B>,
  update: &UpdateNode,
) -> PgResult<DmlOut<B>> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(update.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let col_slot = column_slot_map(&full);
  let pk_col_li = target_pk_col_li(&table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let assign_li = assignment_li(plan_ref, update.assignment_li.clone())?;
  let target_col_li: Vec<ColId> = assign_li.iter().map(|item| item.col_id).collect();
  for assignment in &assign_li {
    super::default::reject_generated_update_col(&table, assignment.col_id)?;
  }
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Update,
      target_col_li,
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  let from_plan_id_li = plan_ref
    .plan_ref_li
    .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let extra_exec = extra_input_exec(&ctx, &from_plan_id_li).await?;
  let (target_input, row_id_cnt) = target_input_exec(&ctx, &table, handle, update.filter).await?;
  let mut expr_li: Vec<ExprId> = assign_li.iter().map(|item| item.value).collect();
  if let Some(filter) = update.filter {
    expr_li.push(filter);
  }
  if let Some(check) = update.check {
    expr_li.push(check);
  }
  expr_li.extend(expr_ref_li(plan_ref, update.returning_li.clone())?);
  let (stmt_slot, corr) = dml_statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::clone(ctx.plan_rc);
  let set_li: Vec<(usize, ScalarExpr)> = assign_li
    .iter()
    .filter_map(|assignment| {
      let position = col_slot.get(&assignment.col_id).copied()?;
      Some((position, bound_expr(&plan_rc, assignment.value, ctx.slot)))
    })
    .collect();
  let out_ty = if update.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, update.returning_li.clone())?
  };
  let cfg = UpdateCfg {
    projection: full.clone(),
    pk_col_li: pk_col_li.clone(),
    out_ty,
    where_pred: update
      .filter
      .map(|expr| bound_pred(&plan_rc, expr, ctx.slot)),
  };
  if pk_col_li.is_empty() {
    let row_id_li = reserve_row_id_li(bridge, &table, row_id_cnt).await?;
    host.set_row_id_li(row_id_li);
  }
  let input = joined_input_exec(target_input, extra_exec);
  let mut exec = UpdateExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  )
  .map_err(exec_diag)?
  .with_assignment_li(set_li);
  if let Some(corr) = corr {
    exec = exec.with_correlated(corr);
  }
  if let Some(check) = update.check {
    exec = exec.with_check(bound_pred(&plan_rc, check, ctx.slot));
  }
  if !update.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      update.returning_li.clone(),
      update.returning_old_new.as_ref(),
      &update.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = pinned(|| pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: exec.affected_cnt(),
    tag: String::from("UPDATE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

/// Executes one `DELETE ... [USING ...]`.
pub(super) async fn run_delete<B: KvStore + Clone + 'static>(
  ctx: DmlExecCtx<'_, B>,
  delete: &DeleteNode,
) -> PgResult<DmlOut<B>> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(delete.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let pk_col_li = target_pk_col_li(&table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Delete,
      target_col_li: Vec::new(),
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  let using_plan_id_li = plan_ref
    .plan_ref_li
    .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let extra_exec = extra_input_exec(&ctx, &using_plan_id_li).await?;
  let (target_input, _) = target_input_exec(&ctx, &table, handle, delete.filter).await?;
  let mut expr_li = Vec::new();
  if let Some(filter) = delete.filter {
    expr_li.push(filter);
  }
  expr_li.extend(expr_ref_li(plan_ref, delete.returning_li.clone())?);
  let (stmt_slot, corr) = dml_statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::clone(ctx.plan_rc);
  let out_ty = if delete.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, delete.returning_li.clone())?
  };
  let cfg = DeleteCfg {
    projection: full.clone(),
    pk_col_li: pk_col_li.clone(),
    out_ty,
    where_pred: delete
      .filter
      .map(|expr| bound_pred(&plan_rc, expr, ctx.slot)),
  };
  let input = joined_input_exec(target_input, extra_exec);
  let mut exec = DeleteExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  );
  if let Some(corr) = corr {
    exec = exec.with_correlated(corr);
  }
  if !delete.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      delete.returning_li.clone(),
      delete.returning_old_new.as_ref(),
      &delete.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = pinned(|| pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: exec.affected_cnt(),
    tag: String::from("DELETE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

/// Builds the ordered `WHEN` clauses of one merge plan.
fn merge_when_li<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  plan: &Rc<PlanIr>,
  range: Range<u32>,
  full: &[ColId],
  slot: &SlotValue,
  table: &TableMeta,
) -> PgResult<Vec<MergeWhen>> {
  let col_slot = column_slot_map(full);
  let when_li = ctx
    .plan_ref
    .merge_when_li
    .get(range.start as usize..range.end as usize)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))?;
  let mut out = Vec::with_capacity(when_li.len());
  for when in when_li {
    let action = match &when.action {
      MergeActionPlan::Nothing => MergeActionSpec::Nothing,
      MergeActionPlan::Delete => MergeActionSpec::Delete,
      MergeActionPlan::Update {
        assignment_li: range,
      } => {
        let assign_li = assignment_li(ctx.plan_ref, range.clone())?;
        for assignment in &assign_li {
          super::default::reject_generated_update_col(table, assignment.col_id)?;
        }
        let set_li = assign_li
          .into_iter()
          .filter_map(|assignment| {
            let position = col_slot.get(&assignment.col_id).copied()?;
            Some((position, bound_expr(plan, assignment.value, slot)))
          })
          .collect();
        MergeActionSpec::Update { set_li }
      }
      MergeActionPlan::Insert { col_li, value_li } => {
        let target_col_li = col_ref_li(ctx.plan_ref, col_li.clone())?;
        super::default::reject_generated_insert(table, &target_col_li)?;
        let value_li = expr_ref_li(ctx.plan_ref, value_li.clone())?;
        MergeActionSpec::Insert {
          col_li: target_col_li
            .iter()
            .filter_map(|col| col_slot.get(col).copied())
            .collect(),
          value_li: value_li
            .into_iter()
            .map(|expr| bound_expr(plan, expr, slot))
            .collect(),
        }
      }
    };
    out.push(MergeWhen {
      matched: when.matched,
      condition: when.condition.map(|expr| bound_pred(plan, expr, slot)),
      using_filter: when.using_filter.map(|expr| bound_pred(plan, expr, slot)),
      check: when.check.map(|expr| bound_pred(plan, expr, slot)),
      delete_where: None,
      action,
    });
  }
  Ok(out)
}

/// Executes one `MERGE`.
pub(super) async fn run_merge<B: KvStore + Clone + 'static>(
  ctx: DmlExecCtx<'_, B>,
  merge: &MergeNode,
) -> PgResult<DmlOut<B>> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(merge.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let pk_col_li = target_pk_col_li(&table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
  let source_row_li = pinned(|| {
    execute_query_plan_with_cte(
      bridge,
      ctx.plan,
      ctx.param_li.to_vec(),
      Some(merge.source),
      None,
      Some(ctx.cte_state),
    )
  })
  .await?;
  let mut expr_li = vec![merge.on];
  if let Some(expr) = merge.using_filter {
    expr_li.push(expr);
  }
  let when_plan_li = plan_ref
    .merge_when_li
    .get(merge.when_li.start as usize..merge.when_li.end as usize)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))?
    .to_vec();
  for when in &when_plan_li {
    if let Some(expr) = when.condition {
      expr_li.push(expr);
    }
    if let Some(expr) = when.using_filter {
      expr_li.push(expr);
    }
    if let Some(expr) = when.check {
      expr_li.push(expr);
    }
    match &when.action {
      MergeActionPlan::Update {
        assignment_li: range,
      } => {
        for assignment in assignment_li(plan_ref, range.clone())? {
          expr_li.push(assignment.value);
        }
      }
      MergeActionPlan::Insert { value_li, .. } => {
        expr_li.extend(expr_ref_li(plan_ref, value_li.clone())?);
      }
      MergeActionPlan::Nothing | MergeActionPlan::Delete => {}
    }
  }
  expr_li.extend(expr_ref_li(plan_ref, merge.returning_li.clone())?);
  let (stmt_slot, corr) = dml_statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::clone(ctx.plan_rc);
  // A partitioned target keeps no rows in the parent store, so the scan walks
  // every leaf and remaps each child row into the parent column order.
  let scanned_li = target_row_li(&ctx, &table, handle, None).await?;
  let target_input = target_input_row_li(&scanned_li, pk_col_li.is_empty());
  let target_cnt = scanned_li.len();
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Merge,
      target_col_li: Vec::new(),
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  if pk_col_li.is_empty() {
    // A matched `UPDATE` may move a row into a new partition and reuse a
    // synthetic handle, so the reserve covers both the inserted and the
    // rewritten rows.
    let row_id_li = reserve_row_id_li(
      bridge,
      &table,
      source_row_li.len().saturating_add(target_cnt),
    )
    .await?;
    host.set_row_id_li(row_id_li);
  }
  let target_ty = {
    let mut ty = input_type_li(&table, &full);
    if pk_col_li.is_empty() {
      ty.push(SqlType::Int8);
    }
    ty
  };
  let source_cnt = source_row_li.first().map_or(0, Vec::len);
  let source_ty = vec![SqlType::Unknown; source_cnt];
  let target = values_exec(target_ty, target_input);
  let source = values_exec(source_ty, source_row_li);
  let on = bound_pred(&plan_rc, merge.on, ctx.slot);
  let out_ty = if merge.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, merge.returning_li.clone())?
  };
  let cfg = MergeCfg {
    target_projection: full.clone(),
    pk_col_li,
    out_ty,
    where_pred: None,
  };
  let mut exec = MergeExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    target,
    source,
    on,
    cfg,
  )
  .with_when_li(merge_when_li(
    &ctx,
    &plan_rc,
    merge.when_li.clone(),
    &full,
    ctx.slot,
    &table,
  )?);
  if let Some(corr) = corr {
    exec = exec.with_correlated(corr);
  }
  if let Some(expr) = merge.using_filter {
    exec = exec.with_using_filter(bound_pred(&plan_rc, expr, ctx.slot));
  }
  if !merge.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      merge.returning_li.clone(),
      merge.returning_old_new.as_ref(),
      &merge.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = pinned(|| pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: host.affected_cnt(),
    tag: String::from("MERGE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}
