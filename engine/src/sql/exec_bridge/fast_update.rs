//! Cached primary-key point update fast path.
use core::{cell::Cell, future::poll_fn, pin::pin, task::Poll, time::Duration};

use anydb_base::{AbortableBackoff, Error as BaseError, ExpBackoff, UserId};
use anydb_catalog::{EnumTypeMeta, GeneratedKind, IndexState, SchemaFence};
use anydb_exec::predicate_holds_env;
use anydb_kv::{GetReq, KeyspaceCodec, KvClient, KvError};
use anydb_pg_err::{SQLSTATE_NOT_NULL_VIOLATION, SQLSTATE_QUERY_CANCELED};
use anydb_plan::{CatalogView, StmtKind};
use anydb_sql_dialect::NoSysView;
use anydb_store::{Error as StoreError, IsolationLevel, RowKeyAad, SqlTxnCfg};
use hio_sync::AbortToken;

use super::{
  fast_select::{expr_needs_effect, has_slot_param, plain_pred, slots_within},
  prelude::*,
  *,
};
use crate::{
  engine::{PRIV_SELECT, PRIV_UPDATE},
  sql::{
    diag::{check_deadline, store_error_diag},
    dml_host::{coerce_for_column, validate_fast_update_row},
  },
};
type RowValueLi = Vec<(ColId, OwnedDatum)>;

/// Zero-dependency stack-pinned two-future join.
async fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  let (mut a, mut b) = (Some(pin!(a)), Some(pin!(b)));
  let (mut a_out, mut b_out) = (None, None);
  poll_fn(|cx| {
    if let Some(fut) = a.as_mut()
      && let Poll::Ready(out) = fut.as_mut().poll(cx)
    {
      a = None;
      a_out = Some(out);
    }
    if let Some(fut) = b.as_mut()
      && let Poll::Ready(out) = fut.as_mut().poll(cx)
    {
      b = None;
      b_out = Some(out);
    }
    if a.is_none()
      && b.is_none()
      && let (Some(oa), Some(ob)) = (a_out.take(), b_out.take())
    {
      return Poll::Ready((oa, ob));
    }
    Poll::Pending
  })
  .await
}

/// Pre-resolved executor metadata of a single-table primary-key point update.
pub(crate) struct PointUpdateFastPlan {
  pub store: TableStore,
  pub filter: ExprId,
  pub assignment_li: Vec<Assignment>,
  pub assign_slot_li: Vec<usize>,
  pub projection: Vec<ColId>,
  pub needs_effect: bool,
  pub has_param: bool,
}

impl fmt::Debug for PointUpdateFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointUpdateFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("assignment_cnt", &self.assignment_li.len())
      .finish_non_exhaustive()
  }
}

impl PointUpdateFastPlan {
  /// Recognizes the single-table point-update shape and resolves its metadata.
  pub(crate) fn build<B: KvClient>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B>,
    auth: &SessionIdentity,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Update
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.has_materialized_cte()
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Update(update) = plan.node(plan.root())? else {
      return None;
    };
    if !update.from_plan_li.is_empty()
      || !update.returning_li.is_empty()
      || !update.fk_li.is_empty()
      || update.check.is_some()
      || update.assignment_li.is_empty()
    {
      return None;
    }
    let filter = update.filter?;
    let meta = &catalog.table_by_id(update.table_id)?.meta;
    let pk_li = pk_col_li(meta)?;
    // These shapes need extra writes or validation the fast path cannot model.
    if meta
      .column_li
      .iter()
      .any(|col| !col.dropped && col.attgenerated != GeneratedKind::None)
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::Check)
      || engine.tier2.has_trigger(update.table_id.get())
      || engine.tier2.has_gin(update.table_id.get())
      || engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
      || engine
        .tier2
        .parent_of_child(auth.org_id, auth.db_id, meta.table_id)
        .is_some()
      || engine
        .catalog
        .dir
        .borrow()
        .table_by_id(auth.org_id, auth.db_id, update.table_id)
        .is_some_and(|table| !table.fk_li.is_empty())
    {
      return None;
    }
    let projection: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect();
    let assignment_li = assignment_li(&plan_ref, update.assignment_li.clone()).ok()?;
    let mut assign_slot_li = Vec::with_capacity(assignment_li.len());
    let mut assigned_col_li = Vec::with_capacity(assignment_li.len());
    for assignment in &assignment_li {
      // A primary-key change needs the generic delete/insert path, and a
      // composite key still supports point reads and updates.
      if pk_li.contains(&assignment.col_id) {
        return None;
      }
      let slot = projection
        .iter()
        .position(|col| *col == assignment.col_id)?;
      if !plain_pred(&plan_ref, assignment.value, 0) {
        return None;
      }
      assigned_col_li.push(assignment.col_id);
      assign_slot_li.push(slot);
    }
    // Only fall back when an assignment touches a secondary index key or
    // INCLUDE column, or when the table has an expression, partial, non-B-tree,
    // or non-public index whose maintenance cannot be skipped safely.
    let touches_secondary_index = meta.index_li.iter().any(|index| {
      !index.is_btree()
        || index.state != IndexState::Public
        || index.expr_raw.is_some()
        || index.pred_raw.is_some()
        || index
          .key_col_li
          .iter()
          .any(|col_id| assigned_col_li.contains(col_id))
        || index
          .include_col_li
          .iter()
          .any(|col_id| assigned_col_li.contains(col_id))
    });
    if touches_secondary_index {
      return None;
    }
    let col_cnt = projection.len();
    if !plain_pred(&plan_ref, filter, 0)
      || !slots_within(&plan_ref.expr, filter, col_cnt, 0)
      || !assignment_li
        .iter()
        .all(|assignment| slots_within(&plan_ref.expr, assignment.value, col_cnt, 0))
    {
      return None;
    }
    let needs_effect = expr_needs_effect(&plan_ref, filter, 0)
      || assignment_li
        .iter()
        .any(|assignment| expr_needs_effect(&plan_ref, assignment.value, 0));
    let has_param = has_slot_param(&plan_ref);
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      filter,
      assignment_li,
      assign_slot_li,
      projection,
      needs_effect,
      has_param,
    }))
  }

  /// Executes an autocommit or standalone extended-query point update with
  /// concurrent `tso()` and `u64::MAX` leader `Get` before opening `SqlTxn`.
  pub(crate) async fn execute_autocommit<B: KvClient>(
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

/// Session facts the autocommit point-update fast path needs before the bridge exists.
pub(crate) struct AutocommitUpdateCtx<'a, B: KvClient = anydb_kv::TiKvClient> {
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

/// Shared execution facts used by both bridge-backed and autocommit point updates.
struct UpdateExecCtx<'a, 'b, B: KvClient> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  bridge: Option<&'a BridgeCtx<'b, B>>,
  stmt_now_micro: i64,
  budget: TimeoutBudget,
  lock_timeout_ms: u64,
  abort: &'a AbortToken,
  effect: Option<&'a RefCell<EvalEffect>>,
  stale_schema: &'a Cell<bool>,
}
/// Outcome of one fast point update.
pub(crate) struct PointUpdateOutcome {
  pub affected_cnt: usize,
  pub committed: bool,
}

impl PointUpdateOutcome {
  fn none(committed: bool) -> Self {
    Self {
      affected_cnt: 0,
      committed,
    }
  }

  fn one(committed: bool) -> Self {
    Self {
      affected_cnt: 1,
      committed,
    }
  }
}
/// Schema fence of one fast update and whether its transaction armed it.
#[derive(Clone, Copy)]
pub(crate) struct FastFence {
  pub fence: Option<SchemaFence>,
  pub armed: bool,
}
const MAX_FAST_UPDATE_RETRY: u32 = 64;
/// Whether a failed fast update may be replayed against the latest row.
///
/// `SqlTxn::get_for_update_row` converts transient `KvError::KeyLocked` into
/// `StoreError::LockUnavailable`, whereas explicit lock timeouts surface as
/// `StoreError::Timeout(TimeoutKind::Lock)` and stay non-retryable.
fn is_fast_update_kv_retryable(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Conflict
      | KvError::WriteConflict { .. }
      | KvError::KeyLocked(_)
      | KvError::Deadlock
      | KvError::CommitTsExpired
      | KvError::TxnNotFound
      | KvError::TxnLockNotFound
      | KvError::PrimaryMismatch
      | KvError::RegionError(_)
      | KvError::DataNotReady
  )
}

fn is_fast_update_retryable(err: &StoreError) -> bool {
  match err {
    StoreError::Serialization(_) | StoreError::LockUnavailable(_) => true,
    StoreError::Kv(kv_err) => is_fast_update_kv_retryable(kv_err),
    _ => false,
  }
}

async fn apply_store_update<B: KvClient>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  handle: &Handle,
  new_value_li: &[(ColId, OwnedDatum)],
  raw: &[u8],
) -> anydb_store::Result<bool> {
  if store.has_maintained_indexes() {
    store
      .update_with_old(txn, handle, new_value_li, Some(raw))
      .await
  } else {
    store
      .update_with_verified_old(txn, handle, new_value_li, raw.len())
      .await
  }
}

fn check_abort(abort: &AbortToken) -> PgResult<()> {
  if abort.is_aborted() {
    return Err(pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
  Ok(())
}

fn build_slot(
  has_param: bool,
  param_li: &[OwnedDatum],
  effect: Option<Rc<RefCell<EvalEffect>>>,
) -> SlotValue {
  let param_vec = if has_param && !param_li.is_empty() {
    param_li.to_vec()
  } else {
    Vec::new()
  };
  SlotValue {
    param_li: param_vec,
    effect,
    ..SlotValue::default()
  }
}

/// Waits one fully jittered backoff step clamped to `budget` and `abort`.
async fn wait_fast_update_retry(backoff: &mut AbortableBackoff<'_>) -> PgResult<()> {
  backoff.wait().await.map(|_| ()).map_err(|err| match err {
    BaseError::Canceled => pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ),
    BaseError::Timeout(kind) => pg_error(kind.sqlstate(), kind.message()),
    other => pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string()),
  })
}

type OptimisticRow<'a> = (&'a Handle, &'a [(ColId, OwnedDatum)], &'a [u8]);

async fn finish_optimistic_update<B: KvClient>(
  exec_ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  txn: &mut SqlTxn<B>,
  row: OptimisticRow<'_>,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  let (handle, new_value_li, raw) = row;
  let FastFence {
    fence: schema_fence,
    armed: fence_armed,
  } = fence;
  if let Err(err) = apply_store_update(&fast.store, txn, handle, new_value_li, raw).await {
    let _ = txn.rollback().await;
    return if is_fast_update_retryable(&err) {
      Ok(None)
    } else {
      Err(store_error_diag(err))
    };
  }
  if let Err(err) = check_abort(exec_ctx.abort).and_then(|()| check_deadline(exec_ctx.budget)) {
    let _ = txn.rollback().await;
    return Err(err);
  }
  match txn.commit().await {
    Ok(outcome) => {
      exec_ctx
        .engine
        .record_txn_usage(&outcome.usage, exec_ctx.auth, outcome.commit_ts);
      if fence_armed && let Some(fence) = schema_fence {
        exec_ctx
          .engine
          .record_schema_fence_verified(&fence, Instant::now());
      }
      Ok(Some(PointUpdateOutcome::one(true)))
    }
    Err(err) if is_fast_update_retryable(&err) => {
      let _ = txn.rollback().await;
      Ok(None)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      if is_schema_fence_err(&err) {
        exec_ctx.stale_schema.set(true);
      }
      Err(store_error_diag(err))
    }
  }
}

/// Executes a standalone autocommit or implicit single-statement extended
/// `UPDATE` by overlapping PD `tso()` with a `u64::MAX` leader `Get`.
pub(crate) async fn execute_point_update_autocommit<B: KvClient>(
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
  let keyspace_id = backend.keyspace().id();
  let (tso_res, get_res) = join2(
    backend.tso(),
    backend.get(GetReq {
      key_li: vec![key.clone()],
      ts: u64::MAX,
      mode: ReadMode::Leader,
      budget: ctx.budget,
      now: Instant::now(),
      request_source: Some(KeyspaceCodec::SOURCE_OLTP_HIGH.into()),
    }),
  )
  .await;
  let raw = match get_res {
    Ok(raw_li) => match raw_li.into_iter().next().flatten() {
      Some(raw) => raw,
      None => return Ok(Some(PointUpdateOutcome::none(true))),
    },
    Err(err) if is_fast_update_kv_retryable(&err) => {
      // Reuse the overlapped start_ts only for the initial read-stage KeyLocked
      // fallback; commit-stage conflicts and later retries always fetch a new ts.
      let reuse_ts = matches!(err, KvError::KeyLocked(_))
        .then(|| tso_res.ok().filter(|&ts| ts != 0))
        .flatten();
      return execute_update_pessimistic(
        &exec_ctx,
        fast,
        &plan_ref,
        &slot,
        handle,
        (fence.fence, reuse_ts),
      )
      .await;
    }
    Err(err) => return Err(store_error_diag(err.into())),
  };
  let start_ts = tso_res.map_err(|err| store_error_diag(err.into()))?;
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
    .with_owner(ctx.auth.user_id.map(UserId::get));
  let mut txn = SqlTxn::begin_with_start_ts(ctx.engine.backend.clone(), cfg, start_ts)
    .await
    .map_err(store_error_diag)?;
  ctx.engine.attach_schema_validator(&mut txn);
  ctx
    .engine
    .attach_txid_allocator(&mut txn, ctx.auth.org_id, ctx.auth.db_id);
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

/// Executes a cached point update inside the statement transaction.
pub(crate) async fn execute_point_update_fast<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  explicit: bool,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  check_abort(ctx.abort)?;
  // A staged GUC write must reach the transaction before its commit, so the
  // generic path owns that ordering.
  if !ctx.guc_update_li.borrow().is_empty() {
    return Ok(None);
  }
  super::analyze::check_one_table_priv_in(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_UPDATE | PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let plan_ref = PlanIr::as_ref(plan);
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = build_slot(fast.has_param, param_li, effect);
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
    bridge: Some(ctx),
    stmt_now_micro: ctx.stmt_now_micro,
    budget: ctx.budget,
    lock_timeout_ms: ctx.lock_timeout_ms,
    abort: ctx.abort,
    effect: fast.needs_effect.then_some(ctx.effect.as_ref()),
    stale_schema: &ctx.stale_schema,
  };
  if explicit {
    execute_update_locked(ctx, &exec_ctx, fast, &plan_ref, &slot, handle).await
  } else {
    execute_update_optimistic(&exec_ctx, fast, &plan_ref, &slot, handle, fence).await
  }
}
/// Locks the current row once and updates it inside an explicit transaction.
async fn execute_update_locked<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  exec_ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
) -> PgResult<Option<PointUpdateOutcome>> {
  let mut txn = ctx.txn.lock().await;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let keyspace_id = txn.keyspace_id();
  let Some(raw) = txn
    .get_for_update_row(&key, StoreLockStrength::Update, LockWait::Block)
    .await
    .map_err(store_error_diag)?
  else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  let aad = RowKeyAad::new(keyspace_id, &key);
  let row_val_li = fast
    .store
    .decode_projected(&raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(exec_ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  mark_non_finite_numeric_if_needed(
    exec_ctx.engine,
    fast.store.meta(),
    &new_value_li,
    exec_ctx.budget,
  )
  .await?;
  apply_store_update(&fast.store, &mut txn, handle, &new_value_li, &raw)
    .await
    .map_err(store_error_diag)?;
  Ok(Some(PointUpdateOutcome::one(false)))
}
/// Reads without a lock, writes the row and commits with one-phase commit.
async fn execute_update_optimistic<B: KvClient>(
  exec_ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  let Some(ctx) = exec_ctx.bridge else {
    return Ok(None);
  };
  let mut txn = ctx.txn.lock().await;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let keyspace_id = txn.keyspace_id();
  let raw = match txn.get(&key).await {
    Ok(raw) => raw,
    Err(err) if is_fast_update_retryable(&err) => {
      let _ = txn.rollback().await;
      drop(txn);
      return execute_update_pessimistic(
        exec_ctx,
        fast,
        plan_ref,
        slot,
        handle,
        (fence.fence, None),
      )
      .await;
    }
    Err(err) => return Err(store_error_diag(err)),
  };
  let Some(raw) = raw else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  let aad = RowKeyAad::new(keyspace_id, &key);
  let row_val_li = fast
    .store
    .decode_projected(&raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(exec_ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  mark_non_finite_numeric_if_needed(
    exec_ctx.engine,
    fast.store.meta(),
    &new_value_li,
    exec_ctx.budget,
  )
  .await?;
  match finish_optimistic_update(
    exec_ctx,
    fast,
    &mut txn,
    (handle, &new_value_li, &raw),
    fence,
  )
  .await?
  {
    Some(out) => Ok(Some(out)),
    None => {
      drop(txn);
      execute_update_pessimistic(exec_ctx, fast, plan_ref, slot, handle, (fence.fence, None)).await
    }
  }
}
/// Retries a conflicted autocommit update through a pessimistic lock.
async fn execute_update_pessimistic<B: KvClient>(
  ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  init: (Option<SchemaFence>, Option<u64>),
) -> PgResult<Option<PointUpdateOutcome>> {
  let (schema_fence, mut initial_start_ts) = init;
  let key = fast.store.row_key(handle);
  let retry_budget = if ctx.budget.lock_deadline.is_none() && ctx.lock_timeout_ms != 0 {
    ctx
      .budget
      .with_lock_deadline(Instant::now().checked_add(Duration::from_millis(ctx.lock_timeout_ms)))
  } else {
    ctx.budget
  };
  let mut backoff = AbortableBackoff::new(ExpBackoff::cas(), retry_budget, ctx.abort);
  let mut attempt = 0u32;
  loop {
    check_abort(ctx.abort)?;
    if retry_budget.effective_deadline().is_some()
      && let Some(kind) = retry_budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    let fence_armed =
      schema_fence.is_some_and(|fence| !ctx.engine.is_schema_fence_fresh(&fence, Instant::now()));
    let mut txn = begin_fast_txn(ctx, retry_budget, initial_start_ts.take()).await?;
    txn.set_budget(retry_budget);
    txn.set_lock_wait_ms(ctx.lock_timeout_ms);
    if fence_armed && let Some(fence) = schema_fence {
      txn.set_schema_fence(fence);
    }
    let raw = match txn
      .get_for_update_row(&key, StoreLockStrength::Update, LockWait::Block)
      .await
    {
      Ok(Some(raw)) => raw,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(Some(PointUpdateOutcome::none(true)));
      }
      Err(err) if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY => {
        let _ = txn.rollback().await;
        wait_fast_update_retry(&mut backoff).await?;
        attempt += 1;
        continue;
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_error_diag(err));
      }
    };
    let aad = RowKeyAad::new(txn.keyspace_id(), &key);
    let row_val_li = match fast.store.decode_projected(&raw, &fast.projection, aad) {
      Ok(row_val_li) => row_val_li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_error_diag(err));
      }
    };
    let new_value_li = match apply_assignments(ctx, fast, plan_ref, slot, row_val_li) {
      Ok(Some(new_value_li)) => new_value_li,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(Some(PointUpdateOutcome::none(true)));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if let Err(err) =
      mark_non_finite_numeric_if_needed(ctx.engine, fast.store.meta(), &new_value_li, ctx.budget)
        .await
    {
      let _ = txn.rollback().await;
      return Err(err);
    }
    if let Err(err) = apply_store_update(&fast.store, &mut txn, handle, &new_value_li, &raw).await {
      let _ = txn.rollback().await;
      if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY {
        wait_fast_update_retry(&mut backoff).await?;
        attempt += 1;
        continue;
      }
      return Err(store_error_diag(err));
    }
    if let Err(err) = check_abort(ctx.abort).and_then(|()| check_deadline(ctx.budget)) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    match txn.commit().await {
      Ok(outcome) => {
        ctx
          .engine
          .record_txn_usage(&outcome.usage, ctx.auth, outcome.commit_ts);
        if fence_armed && let Some(fence) = schema_fence {
          ctx
            .engine
            .record_schema_fence_verified(&fence, Instant::now());
        }
        return Ok(Some(PointUpdateOutcome::one(true)));
      }
      Err(err) if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY => {
        let _ = txn.rollback().await;
        wait_fast_update_retry(&mut backoff).await?;
        attempt += 1;
        continue;
      }
      Err(err) => {
        let _ = txn.rollback().await;
        if is_schema_fence_err(&err) {
          ctx.stale_schema.set(true);
        }
        return Err(store_error_diag(err));
      }
    }
  }
}
/// Starts a pessimistic transaction, optionally reusing a read-stage `start_ts`.
async fn begin_fast_txn<B: KvClient>(
  ctx: &UpdateExecCtx<'_, '_, B>,
  budget: TimeoutBudget,
  start_ts: Option<u64>,
) -> PgResult<SqlTxn<B>> {
  let cfg = SqlTxnCfg::new()
    .with_budget(budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(ctx.lock_timeout_ms)
    .with_rc_check_ts(ctx.engine.runtime.enable_rc_check_ts)
    .with_owner(ctx.auth.user_id.map(UserId::get))
    .pessimistic();
  let mut txn = match start_ts {
    Some(ts) => SqlTxn::begin_with_start_ts(ctx.engine.backend.clone(), cfg, ts).await,
    None => SqlTxn::begin(ctx.engine.backend.clone(), cfg).await,
  }
  .map_err(store_error_diag)?;
  ctx.engine.attach_schema_validator(&mut txn);
  ctx
    .engine
    .attach_txid_allocator(&mut txn, ctx.auth.org_id, ctx.auth.db_id);
  txn.pin_autocommit_snapshot().map_err(store_error_diag)?;
  Ok(txn)
}
/// Evaluates the predicate and assignments against one decoded row.
fn apply_assignments<B: KvClient>(
  ctx: &UpdateExecCtx<'_, '_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  mut row_val_li: Vec<OwnedDatum>,
) -> PgResult<Option<RowValueLi>> {
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: ctx.effect,
  };
  if !predicate_holds_env(plan_ref, fast.filter, &row_val_li, slot, env).map_err(exec_diag)? {
    return Ok(None);
  }
  let meta = fast.store.meta();
  let mut assign_li: Vec<(usize, OwnedDatum)> = Vec::with_capacity(fast.assignment_li.len());
  for (assignment, &slot_idx) in fast.assignment_li.iter().zip(&fast.assign_slot_li) {
    let value =
      eval_expr_env(plan_ref, assignment.value, &row_val_li, slot, env).map_err(exec_diag)?;
    let col_meta = meta
      .column(assignment.col_id)
      .ok_or_else(|| internal("assignment column is missing"))?;
    assign_li.push((slot_idx, coerce_for_column(col_meta, value)?));
  }
  for (slot_idx, value) in assign_li {
    if let Some(cell) = row_val_li.get_mut(slot_idx) {
      *cell = value;
    }
  }
  let new_value_li: RowValueLi = fast.projection.iter().copied().zip(row_val_li).collect();
  match ctx.bridge {
    Some(bridge) => validate_fast_update_row(bridge, meta, &new_value_li)?,
    None => validate_fast_update_row_direct(ctx.engine, ctx.auth, meta, &new_value_li)?,
  }
  Ok(Some(new_value_li))
}

fn check_enum_label(item: &EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Text(text) if !item.has_label(text.as_str()) => Err(pg_error(
      "22P02",
      format!(
        "invalid input value for enum {}: \"{}\"",
        item.name.as_str(),
        text.as_str()
      ),
    )),
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        check_enum_label(item, &raw.get_owned(index).unwrap_or(OwnedDatum::Null))?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

fn validate_fast_update_row_direct<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let has_enum = table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some());
  let dir = has_enum.then(|| engine.catalog.dir.borrow());
  for (col_id, value) in row {
    let Some(column) = table.column(*col_id) else {
      continue;
    };
    if column.dropped {
      continue;
    }
    if let Some(dir) = dir.as_deref()
      && let Some(oid) = column.enum_type_oid
      && let Some(item) = dir.enum_by_oid(auth.org_id, auth.db_id, oid)
    {
      check_enum_label(item, value)?;
    }
    if column.not_null && value.is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            column.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(column.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      let Some((_, value)) = row.iter().find(|(col, _)| col == cid) else {
        continue;
      };
      let Some(column) = table.column(*cid) else {
        continue;
      };
      if !column.dropped && value.is_null() {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(table.name.as_str())
          .with_column(column.name.as_str())
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

async fn mark_non_finite_numeric_if_needed<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
  new_value_li: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let dirty_col_li: Vec<ColId> = new_value_li
    .iter()
    .filter_map(|(col_id, datum)| {
      let col = meta.column(*col_id)?;
      (col.pg_type == SqlType::Numeric
        && !col.has_non_finite_numeric
        && matches!(datum, OwnedDatum::Numeric(dec) if !dec.is_finite()))
      .then_some(*col_id)
    })
    .collect();
  if dirty_col_li.is_empty() {
    return Ok(());
  }
  engine
    .mark_columns_non_finite_numeric(meta, &dirty_col_li, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}
