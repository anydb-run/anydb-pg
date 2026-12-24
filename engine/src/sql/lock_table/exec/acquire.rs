//! Durable table-lock acquisition, wait wakeups and strong-lock versioning.

use std::{rc::Rc, time::Duration};

use anydb_base::{
  DatabaseId, LeaseOwnerId, OrgId, TableId, TimeoutBudget, TimeoutKind, tso_physical_ms,
};
use anydb_catalog::{
  CatalogInvalidation, LeaseOwnerKind, LockWake, MeshLockWake, TableLockAcquire, TableLockHolderId,
  TableLockScope,
};
use anydb_ddl::Error as DdlError;
use anydb_pg_err::{
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_QUERY_CANCELED, SQLSTATE_T_R_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_parser::TableLockMode;
use anydb_spi_kv::KvStore;
use hio::{Either, select};
use hio_exec::timeout;
use hio_sync::AbortToken;

use super::super::{
  super::*,
  state::{ReleaseModeReq, local_add_mode, local_has_mode, mode_rank, release_acquired_mode},
};
use crate::instance::{engine_key_of, has_core_client};

/// Builds the `55P03` diagnostic of an unavailable relation lock.
fn lock_not_available(rel_name: &str) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_LOCK_NOT_AVAILABLE,
    format!("could not obtain lock on relation \"{rel_name}\""),
  )
}

/// Builds the timeout diagnostic of a table-lock wait.
pub(super) fn lock_timeout_diag(kind: TimeoutKind, rel_name: &str) -> Box<PgDiag> {
  if kind == TimeoutKind::Lock {
    pg_error(
      SQLSTATE_LOCK_NOT_AVAILABLE,
      format!("canceling statement due to lock timeout on relation \"{rel_name}\""),
    )
  } else {
    pg_error(kind.sqlstate(), kind.message())
  }
}

/// Builds the cancel diagnostic of a table-lock wait.
pub(super) fn lock_cancel_diag() -> Box<PgDiag> {
  pg_error(
    SQLSTATE_QUERY_CANCELED,
    "canceling statement due to user request",
  )
}

/// Arms the per-statement lock deadline when the transaction has none.
pub(super) fn arm_lock_budget(budget: TimeoutBudget, lock_ms: u64) -> TimeoutBudget {
  if budget.lock_deadline.is_some() || lock_ms == 0 {
    return budget;
  }
  let deadline = Instant::now().checked_add(Duration::from_millis(lock_ms));
  budget.with_lock_deadline(deadline)
}

/// Maximum time one table-lock waiter parks before re-probing storage.
///
/// Re-probing bounds recovery from a missed wake or an expired holder node
/// lease even when `lock_timeout` is unlimited, while a real release still
/// wakes the waiter immediately through the generation-guarded edge.
const TABLE_LOCK_WAIT_SLICE: Duration = Duration::from_millis(250);
/// Fallback bound for a strong-lock schema barrier when the caller has no
/// deadline. It matches the node lease TTL so a crashed lagging node can
/// expire before the guard fails instead of spinning forever on a frozen clock.
const STRONG_LOCK_BARRIER_MAX_WAIT: Duration = Duration::from_secs(30);

/// Waits for a table-lock change, one bounded re-probe slice, or the statement
/// deadline / cancel signal.
async fn wait_for_wake(
  wake: &MeshLockWake,
  epoch: u64,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
  rel_name: &str,
) -> PgResult<()> {
  let slice = budget
    .remaining_dur(Instant::now())
    .map_or(TABLE_LOCK_WAIT_SLICE, |remain| {
      remain.min(TABLE_LOCK_WAIT_SLICE)
    });
  let wait = wake.wait_for_change_since(epoch);
  let timed_out = match (budget.remaining_dur(Instant::now()), cancel) {
    (_, Some(token)) => match select(timeout(slice, wait), token.aborted()).await {
      Either::Left(Ok(_)) => false,
      Either::Left(Err(_)) => true,
      Either::Right(()) => return Err(lock_cancel_diag()),
    },
    (Some(remain), None) => timeout(remain.min(slice), wait).await.is_err(),
    (None, None) => timeout(slice, wait).await.is_err(),
  };
  if !timed_out {
    return Ok(());
  }
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(lock_timeout_diag(kind, rel_name));
  }
  // A bounded slice lets the loop re-probe an expired holder or a missed wake
  // without turning an unlimited lock timeout into a timeout error.
  Ok(())
}

/// Resolves the table-lock owner kind and ensures a live node lease when managed.
///
/// Instance-managed cores and nodes that already published a lease use
/// node-scoped ownership so expired nodes can be reclaimed. Unmanaged
/// standalone cores without a CDC heartbeat use opaque holders so they do not
/// publish frozen control watermarks that block strong-lock convergence barriers.
async fn ensure_table_lock_lease<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  budget: TimeoutBudget,
) -> PgResult<LeaseOwnerKind> {
  if engine.is_node_lease_live() {
    return Ok(LeaseOwnerKind::Node);
  }
  engine.sync_worker_lease_from_summary();
  if engine.is_node_lease_live() {
    return Ok(LeaseOwnerKind::Node);
  }
  if !has_core_client(engine_key_of(engine)) {
    return Ok(LeaseOwnerKind::Opaque);
  }
  engine
    .publish_worker_snapshot(budget)
    .await
    .map_err(engine_diag)?;
  if !engine.is_node_lease_live() {
    return Err(pg_error(
      SQLSTATE_LOCK_NOT_AVAILABLE,
      "node lease unavailable for table lock acquisition",
    ));
  }
  Ok(LeaseOwnerKind::Node)
}

/// Parameters of one table lock acquisition.
pub(super) struct LockAcquireReq<'a> {
  /// Engine address used to isolate per-core local bookkeeping.
  pub(super) engine_key: usize,
  /// Org owning the relation.
  pub(super) org_id: u64,
  /// Database owning the relation.
  pub(super) db_id: u64,
  /// Session identifier owning the lock row.
  pub(super) session: u64,
  /// Table identifier.
  pub(super) table_id: u64,
  /// Requested lock mode rank.
  pub(super) mode: u8,
  /// Whether to fail instead of waiting.
  pub(super) nowait: bool,
  /// Relation name for diagnostics.
  pub(super) rel_name: &'a str,
  /// Whether acquiring `Share` or stronger advances `table_version`.
  ///
  /// Standalone strong locks (`LOCK TABLE`) bump `table_version` to fence weak
  /// readers before returning; DDL statements advance `table_version` when
  /// they publish descriptor changes so no-op or multi-action DDL never double-bumps.
  pub(super) bump_strong_version: bool,
}

/// Acquires one durable table lock, waiting for a release unless `nowait`.
pub(super) async fn acquire_lock<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  req: LockAcquireReq<'_>,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
) -> PgResult<()> {
  let LockAcquireReq {
    engine_key,
    org_id,
    db_id,
    session,
    table_id,
    mode,
    nowait,
    rel_name,
    bump_strong_version,
  } = req;
  let key = (org_id, db_id, table_id);
  let owner = engine.cluster.advisory.owner_id();
  let wake = Rc::clone(&engine.cluster.lock_wake);
  let holder = TableLockHolderId {
    holder_id: session,
    owner_id: owner,
  };
  let scope = TableLockScope {
    org_id,
    db_id,
    table_id,
  };
  let mut attempt = 0_u32;
  loop {
    if cancel.is_some_and(AbortToken::is_aborted) {
      return Err(lock_cancel_diag());
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(lock_timeout_diag(kind, rel_name));
    }
    let refresh_fence = if mode >= mode_rank(TableLockMode::Share) {
      let dir = engine.catalog.dir.borrow();
      dir
        .view_li(OrgId::new(org_id), DatabaseId::new(db_id))
        .find(|entry| entry.materialized && entry.backing_table == Some(TableId::new(table_id)))
        .map(|entry| entry.refresh_fence)
    } else {
      None
    };
    let matview_backing = refresh_fence.is_some();
    if let Some(Some(fence)) = refresh_fence {
      let own_owner = LeaseOwnerId::new(engine.node_owner_raw());
      if fence.owner_id != own_owner {
        let ts = engine.store.tso.tso().await.map_err(store_diag)?;
        if fence.expire_ms > tso_physical_ms(ts) {
          return Err(pg_error(
            SQLSTATE_T_R_SERIALIZATION_FAILURE,
            "materialized view refresh epoch changed",
          ));
        }
      }
    }
    let owner_kind = ensure_table_lock_lease(engine, budget).await?;
    let lock_epoch = wake.epoch();
    let (outcome, epoch) = match engine
      .catalog
      .kv
      .acquire_table_lock_grant_with_owner_kind(scope, holder, owner_kind, mode, budget)
      .await
    {
      Ok(grant) => grant,
      Err(err) if err.is_retryable() && attempt < 16 => {
        attempt = attempt.saturating_add(1);
        hio::maybe_yield().await;
        continue;
      }
      Err(err) => return Err(catalog_diag(err)),
    };
    match outcome {
      TableLockAcquire::Acquired => {
        let already_held = local_has_mode(engine_key, session, key, mode);
        let acquired_ts = engine.store.tso.tso().await.map_err(kv_diag)?;
        local_add_mode(engine_key, session, key, mode, epoch, acquired_ts);
        if bump_strong_version
          && mode >= mode_rank(TableLockMode::Share)
          && !matview_backing
          && let Err(diag) =
            bump_strong_lock_version(engine, org_id, db_id, table_id, budget, cancel).await
        {
          if !already_held
            && let Err(release_err) = release_acquired_mode(ReleaseModeReq {
              catalog: engine.catalog.kv.as_ref(),
              engine_key,
              session,
              owner,
              key,
              mode,
              budget,
            })
            .await
          {
            log::warn!("strong table lock rollback failed: {}", release_err.message);
          }
          wake.signal();
          return Err(diag);
        }
        return Ok(());
      }
      TableLockAcquire::Conflict => {
        if nowait {
          return Err(lock_not_available(rel_name));
        }
        wait_for_wake(&wake, lock_epoch, budget, cancel, rel_name).await?;
      }
    }
  }
}

/// Advances the target table descriptor version and waits for cluster
/// convergence before a strong table lock is granted.
async fn bump_strong_lock_version<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: u64,
  db_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
) -> PgResult<()> {
  if cancel.is_some_and(AbortToken::is_aborted) {
    return Err(lock_cancel_diag());
  }
  let budget = if budget.effective_deadline().is_some() {
    budget
  } else {
    let deadline = Instant::now().checked_add(STRONG_LOCK_BARRIER_MAX_WAIT);
    budget.with_lock_deadline(deadline)
  };
  let Some(mut meta) = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(org_id),
      DatabaseId::new(db_id),
      TableId::new(table_id),
    )
    .map(|entry| entry.meta.clone())
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      "table descriptor disappeared while advancing the strong lock version",
    ));
  };
  if meta.temporary {
    return Ok(());
  }
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let mut retried = false;
  let outcome = loop {
    match executor.alter_table_with_abort(&meta, budget, cancel).await {
      Ok(outcome) => break outcome,
      Err(_) if cancel.is_some_and(AbortToken::is_aborted) => {
        return Err(lock_cancel_diag());
      }
      Err(DdlError::InvalidTable(_)) if !retried => {
        retried = true;
        let Some(fresh) = anydb_ddl::load_table(
          &engine.backend,
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          table_id,
          budget,
        )
        .await
        .map_err(|err| {
          if cancel.is_some_and(AbortToken::is_aborted) {
            lock_cancel_diag()
          } else {
            pg_error(err.sqlstate(), err.to_string())
          }
        })?
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            "table descriptor disappeared while advancing the strong lock version",
          ));
        };
        if fresh.phys_table_id != meta.phys_table_id {
          return Err(pg_error(
            "40001",
            "strong table lock raced a physical table identity change",
          ));
        }
        meta = fresh;
      }
      Err(err) => return Err(pg_error(err.sqlstate(), err.to_string())),
    }
  };
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    meta.org_id,
    meta.db_id,
    meta.schema_id,
    meta.name.as_str(),
  ) {
    slot.meta = meta.clone();
    slot.meta.table_version = outcome.table_version;
  }
  engine.evict_table_store(&meta);
  engine
    .catalog
    .catalog_snap_cache
    .evict_db(meta.org_id, meta.db_id);
  engine
    .catalog
    .sysview_snap_cache
    .evict_db(meta.org_id, meta.db_id);
  engine.prune_plan_cache(meta.org_id, meta.db_id);
  engine.advance_db_epoch(meta.org_id, meta.db_id, outcome.commit_ts);
  engine
    .lease
    .schema_validator
    .apply_invalidation(CatalogInvalidation::Table {
      org_id,
      db_id,
      schema_id: meta.schema_id.get(),
      table_id,
      new_epoch: outcome.commit_ts,
    });
  Ok(())
}

/// Checks one autocommit read-only `ACCESS SHARE` request without writing a
/// durable holder row, waiting for conflicting locks unless cancelled or timed out.
pub(super) async fn check_read_lock_conflict<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  req: LockAcquireReq<'_>,
  budget: TimeoutBudget,
  cancel: Option<&AbortToken>,
) -> PgResult<()> {
  let LockAcquireReq {
    org_id,
    db_id,
    session,
    table_id,
    mode,
    rel_name,
    ..
  } = req;
  let owner = engine.cluster.advisory.owner_id();
  let wake = Rc::clone(&engine.cluster.lock_wake);
  let holder = TableLockHolderId {
    holder_id: session,
    owner_id: owner,
  };
  let scope = TableLockScope {
    org_id,
    db_id,
    table_id,
  };
  let mut attempt = 0_u32;
  loop {
    if cancel.is_some_and(AbortToken::is_aborted) {
      return Err(lock_cancel_diag());
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(lock_timeout_diag(kind, rel_name));
    }
    let lock_epoch = wake.epoch();
    engine.sync_worker_lease_from_summary();
    let outcome = match engine
      .catalog
      .kv
      .check_table_lock_conflict(scope, holder, mode, budget)
      .await
    {
      Ok(outcome) => outcome,
      Err(err) if err.is_retryable() && attempt < 16 => {
        attempt = attempt.saturating_add(1);
        hio::maybe_yield().await;
        continue;
      }
      Err(err) => return Err(catalog_diag(err)),
    };
    match outcome {
      TableLockAcquire::Acquired => return Ok(()),
      TableLockAcquire::Conflict => {
        wait_for_wake(&wake, lock_epoch, budget, cancel, rel_name).await?;
      }
    }
  }
}
