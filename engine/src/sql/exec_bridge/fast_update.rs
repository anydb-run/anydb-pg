//! Cached primary-key point update fast path.
use core::time::Duration;

use anydb_base::{AbortableBackoff, Error as BaseError, ExpBackoff, UserId, cpu};
use anydb_catalog::{GeneratedKind, IndexState, SchemaFence};
use anydb_exec::predicate_holds_env;
use anydb_kv::{KvClient, KvError};
use anydb_pg_err::SQLSTATE_QUERY_CANCELED;
use anydb_plan::{CatalogView, StmtKind};
use anydb_sql_dialect::NoSysView;
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxnCfg};

use super::{
  fast_select::{plain_pred, slots_within},
  prelude::*,
  *,
};
use crate::{
  engine::{PRIV_SELECT, PRIV_UPDATE},
  sql::{
    diag::{cpu_diag, store_error_diag},
    dml_host::{coerce_for_column, validate_fast_update_row},
  },
};
type RowValueLi = Vec<(ColId, OwnedDatum)>;
/// Pre-resolved executor metadata of a single-table primary-key point update.
pub(crate) struct PointUpdateFastPlan {
  pub store: TableStore,
  pub filter: ExprId,
  pub assignment_li: Vec<Assignment>,
  pub assign_slot_li: Vec<usize>,
  pub projection: Vec<ColId>,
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
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      filter,
      assignment_li,
      assign_slot_li,
      projection,
    }))
  }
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
fn is_fast_update_retryable(err: &StoreError) -> bool {
  matches!(
    err,
    StoreError::Serialization(_)
      | StoreError::LockUnavailable(_)
      | StoreError::Kv(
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
  )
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
/// Executes a cached point update inside the statement transaction.
pub(crate) async fn execute_point_update_fast<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  explicit: bool,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  if ctx.abort.is_aborted() {
    return Err(pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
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
  // The key predicate may cast a calendar value, so constant folding needs the
  // session effect that carries the statement time zone.
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  };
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
  if explicit {
    execute_update_locked(ctx, fast, &plan_ref, &slot, handle).await
  } else {
    execute_update_optimistic(ctx, fast, &plan_ref, &slot, handle, fence).await
  }
}
/// Locks the current row once and updates it inside an explicit transaction.
async fn execute_update_locked<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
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
  let aad = anydb_store::RowKeyAad::new(keyspace_id, &key);
  let row_val_li = match fast.store.decode_projected(&raw, &fast.projection, aad) {
    Ok(row_val_li) => row_val_li,
    Err(err) => return Err(store_error_diag(err)),
  };
  let Some(new_value_li) = apply_assignments(ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  mark_non_finite_numeric_if_needed(ctx, fast.store.meta(), &new_value_li).await?;
  fast
    .store
    .update_with_old(&mut txn, handle, &new_value_li, Some(&raw))
    .await
    .map_err(store_error_diag)?;
  Ok(Some(PointUpdateOutcome::one(false)))
}
/// Reads without a lock, writes the row and commits with one-phase commit.
///
/// A retryable conflict replays through a pessimistic lock that re-evaluates
/// the predicate against the latest committed row.
async fn execute_update_optimistic<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  let FastFence {
    fence: schema_fence,
    armed: fence_armed,
  } = fence;
  let mut txn = ctx.txn.lock().await;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let keyspace_id = txn.keyspace_id();
  let raw = match txn.get(&key).await {
    Ok(raw) => raw,
    Err(err) if is_fast_update_retryable(&err) => {
      // A read conflict leaves no write behind; discard the snapshot and
      // replay against a fresh pessimistic transaction.
      let _ = txn.rollback().await;
      drop(txn);
      return execute_update_pessimistic(ctx, fast, plan_ref, slot, handle, schema_fence).await;
    }
    Err(err) => return Err(store_error_diag(err)),
  };
  let Some(raw) = raw else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  let aad = anydb_store::RowKeyAad::new(keyspace_id, &key);
  let row_val_li = fast
    .store
    .decode_projected(&raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  mark_non_finite_numeric_if_needed(ctx, fast.store.meta(), &new_value_li).await?;
  // Pass the raw payload already read above to skip a redundant point read.
  if let Err(err) = fast
    .store
    .update_with_old(&mut txn, handle, &new_value_li, Some(&raw))
    .await
  {
    if is_fast_update_retryable(&err) {
      let _ = txn.rollback().await;
      drop(txn);
      return execute_update_pessimistic(ctx, fast, plan_ref, slot, handle, schema_fence).await;
    }
    return Err(store_error_diag(err));
  }
  if let Err(err) = cpu::checkpoint() {
    let _ = txn.rollback().await;
    return Err(cpu_diag(err));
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
      Ok(Some(PointUpdateOutcome::one(true)))
    }
    // A retryable conflict aborted this optimistic attempt without committing,
    // so the statement is safe to replay through a pessimistic lock.
    Err(err) if is_fast_update_retryable(&err) => {
      let _ = txn.rollback().await;
      drop(txn);
      execute_update_pessimistic(ctx, fast, plan_ref, slot, handle, schema_fence).await
    }
    Err(err) => {
      if is_schema_fence_err(&err) {
        ctx.stale_schema.set(true);
      }
      Err(store_error_diag(err))
    }
  }
}
/// Retries a conflicted autocommit update through a pessimistic lock.
///
/// Every attempt starts from a fresh Read Committed transaction and rolls back
/// before the bounded backoff, so a hot-key conflict leaves no lock behind.
async fn execute_update_pessimistic<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  schema_fence: Option<SchemaFence>,
) -> PgResult<Option<PointUpdateOutcome>> {
  let key = fast.store.row_key(handle);
  // Share one lock deadline across all conflict retries so an explicit
  // `lock_timeout` is never multiplied by `MAX_FAST_UPDATE_RETRY`.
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
    if ctx.abort.is_aborted() {
      return Err(pg_error(
        SQLSTATE_QUERY_CANCELED,
        "canceling statement due to user request",
      ));
    }
    if retry_budget.effective_deadline().is_some()
      && let Some(kind) = retry_budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    // A fence verified within the lease is still authoritative; otherwise the
    // new transaction must verify the descriptor version at commit time.
    let fence_armed =
      schema_fence.is_some_and(|fence| !ctx.engine.is_schema_fence_fresh(&fence, Instant::now()));
    let mut txn = begin_fast_txn(ctx, retry_budget).await?;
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
      Err(err) if is_fast_update_retryable(&err) => {
        let _ = txn.rollback().await;
        if attempt < MAX_FAST_UPDATE_RETRY {
          wait_fast_update_retry(&mut backoff).await?;
          attempt += 1;
          continue;
        }
        return Err(store_error_diag(err));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_error_diag(err));
      }
    };
    let aad = anydb_store::RowKeyAad::new(txn.keyspace_id(), &key);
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
      mark_non_finite_numeric_if_needed(ctx, fast.store.meta(), &new_value_li).await
    {
      let _ = txn.rollback().await;
      return Err(err);
    }
    if let Err(err) = fast
      .store
      .update_with_old(&mut txn, handle, &new_value_li, Some(&raw))
      .await
    {
      let _ = txn.rollback().await;
      if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY {
        wait_fast_update_retry(&mut backoff).await?;
        attempt += 1;
        continue;
      }
      return Err(store_error_diag(err));
    }
    if let Err(err) = cpu::checkpoint() {
      let _ = txn.rollback().await;
      return Err(cpu_diag(err));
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
      Err(err) if is_fast_update_retryable(&err) => {
        let _ = txn.rollback().await;
        if attempt < MAX_FAST_UPDATE_RETRY {
          wait_fast_update_retry(&mut backoff).await?;
          attempt += 1;
          continue;
        }
        return Err(store_error_diag(err));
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
/// Starts a fresh pessimistic transaction for a conflict retry.
async fn begin_fast_txn<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  budget: TimeoutBudget,
) -> PgResult<SqlTxn<B>> {
  let cfg = SqlTxnCfg::new()
    .with_budget(budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(ctx.lock_timeout_ms)
    .with_rc_check_ts(ctx.engine.runtime.enable_rc_check_ts)
    .with_owner(ctx.auth.user_id.map(UserId::get))
    .pessimistic();
  let mut txn = SqlTxn::begin(ctx.engine.backend.clone(), cfg)
    .await
    .map_err(store_error_diag)?;
  ctx.engine.attach_schema_validator(&mut txn);
  ctx
    .engine
    .attach_txid_allocator(&mut txn, ctx.auth.org_id, ctx.auth.db_id);
  Ok(txn)
}
/// Evaluates the predicate and assignments against one decoded row.
///
/// Assignments observe the original row, matching `SET a = b, b = a`; untouched
/// columns move into the re-encoded row without cloning.
fn apply_assignments<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  mut row_val_li: Vec<OwnedDatum>,
) -> PgResult<Option<RowValueLi>> {
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: Some(ctx.effect.as_ref()),
  };
  if !predicate_holds_env(plan_ref, fast.filter, &row_val_li, slot, env).map_err(exec_diag)? {
    return Ok(None);
  }
  let meta = fast.store.meta();
  // Evaluate every assignment against the original row before overwriting any
  // slot, so a value reading one of the swapped columns sees the old value.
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
  validate_fast_update_row(ctx, meta, &new_value_li)?;
  Ok(Some(new_value_li))
}

async fn mark_non_finite_numeric_if_needed<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  meta: &TableMeta,
  new_value_li: &[(ColId, OwnedDatum)],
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
  ctx
    .engine
    .mark_columns_non_finite_numeric(meta, &dirty_col_li, ctx.budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}
