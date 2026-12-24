//! Autocommit point-update fast path overlapping snapshot setup and leader read.

use core::cell::Cell;
use std::time::Instant;

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_store::{IsolationLevel, SqlTxnCfg};
use anydb_tuple::RowKeyAad;
use hio_sync::AbortToken;

use super::{
  super::{AutocommitSelectCtx, *},
  FastFence, PointUpdateFastPlan, PointUpdateOutcome, UpdateExecCtx, build_slot, check_abort,
  execute_update_pessimistic, finish_optimistic_update, is_fast_update_kv_retryable,
  plan::{apply_assignments, mark_non_finite_numeric_if_needed},
};
use crate::{
  engine::{OrgId, PRIV_SELECT, PRIV_UPDATE},
  sql::diag::store_error_diag,
};

/// Session facts the autocommit point-update fast path needs before the bridge exists.
pub(crate) struct AutocommitUpdateCtx<'a, B: KvStore + Clone + 'static> {
  pub engine: &'a EngineCtx<B>,
  pub auth: &'a SessionIdentity,
  pub catalog: &'a EmbedCatalog,
  pub time_zone: &'a str,
  pub stmt_now_micro: i64,
  pub budget: TimeoutBudget,
  pub lock_timeout_ms: u64,
  pub abort: &'a AbortToken,
  pub backend_pid: i32,
  pub stale_schema: &'a Cell<bool>,
}

impl PointUpdateFastPlan {
  /// Executes an autocommit or standalone extended-query point update with
  /// concurrent `tso()` and `u64::MAX` leader `Get` before opening `SqlTxn`.
  pub(crate) async fn execute_autocommit<B: KvStore + Clone + 'static>(
    &self,
    ctx: AutocommitSelectCtx<'_, B>,
    target: (&SessionIdentity, &EmbedCatalog, &AbortToken, &Cell<bool>),
    timing: (i64, TimeoutBudget, u64, i32),
    stmt: (&Rc<PlanIr>, &[OwnedDatum], FastFence),
  ) -> PgResult<Option<PointUpdateOutcome>> {
    let (auth, catalog, abort, stale_schema) = target;
    let (stmt_now_micro, budget, lock_timeout_ms, backend_pid) = timing;
    let (plan, param_li, fence) = stmt;
    execute_point_update_autocommit(
      AutocommitUpdateCtx {
        engine: ctx.engine,
        auth,
        catalog,
        time_zone: ctx.time_zone,
        stmt_now_micro,
        budget,
        lock_timeout_ms,
        abort,
        backend_pid,
        stale_schema,
      },
      self,
      plan,
      param_li,
      fence,
    )
    .await
  }
}

/// Executes a standalone autocommit or implicit single-statement extended
/// `UPDATE` by overlapping PD `tso()` with a `u64::MAX` leader `Get`.
pub(crate) async fn execute_point_update_autocommit<B: KvStore + Clone + 'static>(
  ctx: AutocommitUpdateCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  check_abort(ctx.abort)?;
  super::analyze::check_one_table_priv_in(
    ctx.engine,
    ctx.auth,
    Some(ctx.catalog),
    fast.store.meta(),
    PRIV_UPDATE | PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let plan_ref = PlanIr::as_ref(plan);
  let effect_cell = fast.needs_effect.then(|| {
    let mut effect = EvalEffect::default();
    effect.set_time_zone_name(ctx.time_zone);
    Rc::new(RefCell::new(effect))
  });
  let slot = build_slot(fast.has_param, param_li, effect_cell.clone());
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &[fast.filter],
    fast.store.meta(),
    None,
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let exec_ctx = UpdateExecCtx {
    engine: ctx.engine,
    auth: ctx.auth,
    bridge: None,
    stmt_now_micro: ctx.stmt_now_micro,
    budget: ctx.budget,
    lock_timeout_ms: ctx.lock_timeout_ms,
    abort: ctx.abort,
    effect: effect_cell.as_deref(),
    stale_schema: ctx.stale_schema,
  };
  let key = fast.store.row_key(handle);
  let backend = ctx.engine.kv_backend();
  let keyspace_id = ctx.engine.store.keyspace.id();
  let deadline = ctx
    .budget
    .effective_deadline_ms(Instant::now())
    .map_err(|err| Box::new(err.to_diag()))?;
  let raw = match backend.get(&key, None, deadline).await
  {
    Ok(Some(raw)) => raw,
    Ok(None) => return Ok(Some(PointUpdateOutcome::none(true))),
    Err(err) if is_fast_update_kv_retryable(&err) => {
      return execute_update_pessimistic(
        &exec_ctx,
        fast,
        &plan_ref,
        &slot,
        handle,
        (fence.fence, None),
      )
      .await;
    }
    Err(err) => return Err(store_error_diag(err.into())),
  };
  let aad = RowKeyAad::new(keyspace_id, &key);
  let row_val_li = fast
    .store
    .decode_projected(&raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(&exec_ctx, fast, &plan_ref, &slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(true)));
  };
  mark_non_finite_numeric_if_needed(ctx.engine, fast.store.meta(), &new_value_li, ctx.budget)
    .await?;
  let cfg = SqlTxnCfg::new()
    .with_budget(ctx.budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(ctx.lock_timeout_ms)
    .with_rc_check_ts(ctx.engine.runtime.enable_rc_check_ts)
    .with_owner(Some(ctx.auth.principal_id.get()));
  let mut txn = SqlTxn::begin(ctx.engine.backend.clone(), cfg)
    .await
    .map_err(store_error_diag)?;
  ctx.engine.attach_schema_validator(&mut txn);
  ctx.engine.attach_txid_allocator(
    &mut txn,
    OrgId::new(ctx.auth.tenant_id.get()),
    DatabaseId::new(ctx.auth.db_id.get()),
  );
  txn.set_budget(ctx.budget);
  txn.set_lock_wait_ms(ctx.lock_timeout_ms);
  if fence.armed
    && let Some(schema_fence) = fence.fence
  {
    txn.set_schema_fence(schema_fence);
  }
  match finish_optimistic_update(
    &exec_ctx,
    fast,
    &mut txn,
    (handle, &new_value_li, &raw),
    fence,
  )
  .await?
  {
    Some(out) => Ok(Some(out)),
    None => {
      execute_update_pessimistic(
        &exec_ctx,
        fast,
        &plan_ref,
        &slot,
        handle,
        (fence.fence, None),
      )
      .await
    }
  }
}
