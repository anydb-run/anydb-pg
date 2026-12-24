//! Session-local table-lock state, savepoint snapshots and durable transitions.

use std::{cell::RefCell, mem, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, LeaseOwnerId, LockStrength, LockWait, OrgId, TableId};
use anydb_catalog::{
  Catalog, Error as CatalogError, SchemaFence, TableLockHolderId, TableLockScope,
  check_schema_fence, table_lock_holder_key,
};
use anydb_spi_kv::KvStore;
use anydb_pg_parser::TableLockMode;
use anydb_pg_proto::pg_error;
use ihash::HashMap;

use super::super::{diag::store_error_diag, *};

/// Relation identity of one held table lock.
pub(super) type TableLockKey = (u64, u64, u64);

/// Session identity inside one engine core.
type SessionKey = (usize, u64);

/// Bitmask of table-lock mode ranks held on one relation.
type TableLockMask = u8;

/// Held table-lock mode masks of one session keyed by relation identity.
type TableLockMap = HashMap<TableLockKey, TableLockMask>;

/// One savepoint snapshot of a session's held table locks.
type SavepointSnapshot = (String, TableLockMap);

/// Acquisition generation of one held mode rank.
type TableLockEpochMap = HashMap<(TableLockKey, u8), u64>;

/// Upper-bound TSO recorded when one held mode rank was committed durably.
type TableLockTsMap = HashMap<(TableLockKey, u8), u64>;

/// One durable table-lock transition from the persisted mode set to the
/// session's desired mode set.
#[derive(Debug, Clone, Copy)]
enum TableLockOp {
  /// Delete one holder row.
  Release {
    /// Relation identity.
    key: TableLockKey,
    /// Session owning the row.
    holder: u64,
    /// Mode rank stored in the row.
    mode: u8,
  },
}

/// Held modes, durable modes and savepoint snapshots of one session on this core.
#[derive(Default)]
struct SessionTableLock {
  /// Mode bitmask currently desired per relation.
  held: TableLockMap,
  /// Mode bitmask last confirmed in the durable holder rows.
  durable: TableLockMap,
  /// Snapshots pushed by `SAVEPOINT`, oldest first.
  savepoints: Vec<SavepointSnapshot>,
  /// Acquisition generation of each held mode rank.
  epoch: TableLockEpochMap,
  /// Upper-bound TSO observed right after each durable holder row committed.
  acquired_ts: TableLockTsMap,
  /// The owning session is gone; only durable cleanup remains.
  orphan: bool,
  /// Tables whose autocommit statement used the weak fast path and still need
  /// a descriptor-version fence before that statement commits.
  weak_guard_li: Vec<TableLockKey>,
}

/// Records one table whose autocommit weak-lock fast path skipped holder rows.
pub(super) fn local_record_weak_lock(engine_key: usize, session: u64, key: TableLockKey) {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let state = map.entry((engine_key, session)).or_default();
    if !state.weak_guard_li.contains(&key) {
      state.weak_guard_li.push(key);
    }
  });
}

/// Drains the weak fast-path tables of one session that need a commit fence.
fn take_weak_guard_li(engine_key: usize, session: u64) -> Vec<TableLockKey> {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let Some(state) = map.get_mut(&(engine_key, session)) else {
      return Vec::new();
    };
    mem::take(&mut state.weak_guard_li)
  })
}

thread_local! {
  /// Table locks held by the sessions of this reactor thread.
  static TABLE_LOCKS: RefCell<HashMap<SessionKey, SessionTableLock>> =
    RefCell::new(HashMap::default());
}

/// Rank of one lock mode from weakest to strongest.
pub(super) const fn mode_rank(mode: TableLockMode) -> u8 {
  match mode {
    TableLockMode::AccessShare => 0,
    TableLockMode::RowShare => 1,
    TableLockMode::RowExclusive => 2,
    TableLockMode::ShareUpdateExclusive => 3,
    TableLockMode::Share => 4,
    TableLockMode::ShareRowExclusive => 5,
    TableLockMode::Exclusive => 6,
    TableLockMode::AccessExclusive => 7,
  }
}

/// Whether this session already holds `mode` on `key`.
pub(super) fn local_has_mode(engine_key: usize, session: u64, key: TableLockKey, mode: u8) -> bool {
  TABLE_LOCKS.with(|cell| {
    cell
      .borrow()
      .get(&(engine_key, session))
      .and_then(|state| state.held.get(&key))
      .is_some_and(|held| held & (1_u8 << mode) != 0)
  })
}

/// Whether this session tracks any durable table locks or deferred weak guards.
pub(super) fn local_has_durable_guards(engine_key: usize, session: u64) -> bool {
  TABLE_LOCKS.with(|cell| {
    cell
      .borrow()
      .get(&(engine_key, session))
      .is_some_and(|state| !state.held.is_empty() || !state.weak_guard_li.is_empty())
  })
}

/// Records one acquired mode rank, its generation, and commit upper-bound TSO.
pub(super) fn local_add_mode(
  engine_key: usize,
  session: u64,
  key: TableLockKey,
  mode: u8,
  epoch: u64,
  acquired_ts: u64,
) {
  let bit = 1_u8 << mode;
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let state = map.entry((engine_key, session)).or_default();
    *state.held.entry(key).or_insert(0) |= bit;
    *state.durable.entry(key).or_insert(0) |= bit;
    state.epoch.insert((key, mode), epoch);
    state
      .acquired_ts
      .entry((key, mode))
      .and_modify(|prev| *prev = (*prev).max(acquired_ts))
      .or_insert(acquired_ts);
  });
}

/// Drops one session entry once no lock state remains.
fn prune_session(engine_key: usize, session: u64) {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let key = (engine_key, session);
    let empty = map.get(&key).is_some_and(|state| {
      state.held.is_empty()
        && state.durable.is_empty()
        && state.savepoints.is_empty()
        && state.epoch.is_empty()
    });
    if empty {
      map.remove(&key);
    }
  });
}

/// Builds the durable transitions needed to match the desired session modes.
fn build_durable_op_li(engine_key: usize, session: u64) -> Vec<TableLockOp> {
  TABLE_LOCKS.with(|cell| {
    let map = cell.borrow();
    let Some(state) = map.get(&(engine_key, session)) else {
      return Vec::new();
    };
    let mut op_li = Vec::new();
    for (&key, &durable) in &state.durable {
      let held = state.held.get(&key).copied().unwrap_or(0);
      let mut drop_mask = durable & !held;
      while drop_mask != 0 {
        let mode = drop_mask.trailing_zeros() as u8;
        drop_mask &= drop_mask - 1;
        op_li.push(TableLockOp::Release {
          key,
          holder: session,
          mode,
        });
      }
    }
    op_li
  })
}

/// Runs one durable table-lock transition against the registry.
async fn apply_durable_op<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  op: TableLockOp,
  owner: LeaseOwnerId,
  budget: TimeoutBudget,
) -> Result<(), CatalogError> {
  match op {
    TableLockOp::Release {
      key: (org_id, db_id, table_id),
      holder,
      mode,
    } => {
      let _ = catalog
        .release_table_lock(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id: holder,
            owner_id: owner,
          },
          mode,
          budget,
        )
        .await?;
    }
  }
  Ok(())
}

/// Records a successfully applied durable transition.
fn record_durable_op(engine_key: usize, session: u64, op: TableLockOp) {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let Some(state) = map.get_mut(&(engine_key, session)) else {
      return;
    };
    match op {
      TableLockOp::Release { key, mode, .. } => {
        let empty = match state.durable.get_mut(&key) {
          Some(mask) => {
            *mask &= !(1_u8 << mode);
            *mask == 0
          }
          None => false,
        };
        if empty {
          state.durable.remove(&key);
        }
        state.epoch.remove(&(key, mode));
        state.acquired_ts.remove(&(key, mode));
      }
    }
  });
}

/// Durable holder-row assertions paired with their acquisition upper-bound TSO.
fn local_guard_li(engine_key: usize, session: u64, owner: LeaseOwnerId) -> Vec<(Vec<u8>, u64)> {
  TABLE_LOCKS.with(|cell| {
    let map = cell.borrow();
    let Some(state) = map.get(&(engine_key, session)) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for (&(org_id, db_id, table_id), &mask) in &state.held {
      let mut bits = mask;
      while bits != 0 {
        let mode = bits.trailing_zeros() as u8;
        bits &= bits - 1;
        let Some(&epoch) = state.epoch.get(&((org_id, db_id, table_id), mode)) else {
          continue;
        };
        let acquired_ts = state
          .acquired_ts
          .get(&((org_id, db_id, table_id), mode))
          .copied()
          .unwrap_or(0);
        let key = table_lock_holder_key(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id: session,
            owner_id: owner,
          },
          mode,
          epoch,
        );
        out.push((key, acquired_ts));
      }
    }
    out
  })
}

/// Reconciles one session's durable rows with its desired modes, keeping any
/// failed transitions as the remaining difference for a later retry.
async fn reconcile_session<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  engine_key: usize,
  session: u64,
  owner: LeaseOwnerId,
  budget: TimeoutBudget,
) -> (bool, Option<Box<PgDiag>>) {
  let op_li = build_durable_op_li(engine_key, session);
  if op_li.is_empty() {
    prune_session(engine_key, session);
    return (false, None);
  }
  let mut first_err = None;
  for op in op_li {
    if let Err(err) = apply_durable_op(catalog, op, owner, budget).await {
      first_err.get_or_insert_with(|| catalog_diag(err));
    } else {
      record_durable_op(engine_key, session, op);
    }
  }
  prune_session(engine_key, session);
  (true, first_err)
}

/// Drops one newly acquired local mode and releases its durable holder row.
pub(super) struct ReleaseModeReq<'a, B: KvStore + Clone + 'static> {
  pub(super) catalog: &'a Catalog<B>,
  pub(super) engine_key: usize,
  pub(super) session: u64,
  pub(super) owner: LeaseOwnerId,
  pub(super) key: TableLockKey,
  pub(super) mode: u8,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn release_acquired_mode<B: KvStore + Clone + 'static>(req: ReleaseModeReq<'_, B>) -> PgResult<()> {
  let ReleaseModeReq {
    catalog,
    engine_key,
    session,
    owner,
    key,
    mode,
    budget,
  } = req;
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let Some(state) = map.get_mut(&(engine_key, session)) else {
      return;
    };
    if let Some(mask) = state.held.get_mut(&key) {
      *mask &= !(1_u8 << mode);
      if *mask == 0 {
        state.held.remove(&key);
      }
    }
    state.epoch.remove(&(key, mode));
  });
  let (_, err) = reconcile_session(catalog, engine_key, session, owner, budget).await;
  match err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Releases every remaining table lock of one engine key and flushes pending cleanup.
pub(crate) async fn flush_engine_table_locks<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let engine_key = Rc::as_ptr(engine) as usize;
  let session_li: Vec<u64> = TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let key_li: Vec<(usize, u64)> = map
      .keys()
      .filter(|(key_engine, _)| *key_engine == engine_key)
      .copied()
      .collect();
    for &key in &key_li {
      if let Some(state) = map.get_mut(&key) {
        state.held.clear();
        state.savepoints.clear();
        state.epoch.clear();
        state.weak_guard_li.clear();
        if !state.durable.is_empty() {
          state.orphan = true;
        } else {
          map.remove(&key);
        }
      }
    }
    key_li.into_iter().map(|(_, session)| session).collect()
  });
  let catalog = engine.catalog.kv.as_ref();
  let owner = engine.cluster.advisory.owner_id();
  let mut first_err = None;
  for session in session_li {
    let (_, err) = reconcile_session(catalog, engine_key, session, owner, budget).await;
    if let Some(err) = err {
      first_err.get_or_insert(err);
    }
  }
  if let Err(err) = catalog.flush_table_lock_pending(budget).await {
    log::warn!("table lock pending cleanup failed: {err}");
  }
  engine.cluster.lock_wake.signal();
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Releases every transaction-scoped table lock locally and starts the
  /// durable cleanup when the session disconnects.
  pub(in crate::sql) fn release_table_locks(&self) {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let (present, has_durable) = TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      let Some(state) = map.get_mut(&(engine_key, session)) else {
        return (false, false);
      };
      state.held.clear();
      state.savepoints.clear();
      state.epoch.clear();
      state.weak_guard_li.clear();
      let has_durable = !state.durable.is_empty();
      if has_durable {
        state.orphan = true;
      } else {
        map.remove(&(engine_key, session));
      }
      (true, has_durable)
    });
    if !present || !has_durable {
      return;
    }
    let wake = Rc::clone(&self.engine.cluster.lock_wake);
    if try_current_driver().is_some() {
      // A live reactor drains durable rows and unconfirmed applications
      // immediately so waiters wake without waiting for the next statement on
      // this core.
      let catalog = Rc::clone(&self.engine.catalog.kv);
      let owner = self.engine.cluster.advisory.owner_id();
      spawn_local(async move {
        let (_, err) = reconcile_session(
          catalog.as_ref(),
          engine_key,
          session,
          owner,
          TimeoutBudget::empty(),
        )
        .await;
        if let Some(err) = err {
          log::warn!("table lock disconnect release failed: {}", err.message);
        }
        if let Err(err) = catalog
          .flush_table_lock_pending(TimeoutBudget::empty())
          .await
        {
          log::warn!("table lock pending cleanup failed: {}", err);
        }
        wake.signal();
      });
      return;
    }
    // Without a reactor the orphan entry is retried best-effort by the next
    // statement on this core and reclaimed by the node lease if none runs.
    wake.signal();
  }

  /// Releases every held table lock durably at a transaction boundary.
  pub(in crate::sql) async fn release_table_locks_durable(
    &self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      if let Some(state) = map.get_mut(&(engine_key, session)) {
        state.held.clear();
        state.savepoints.clear();
        state.weak_guard_li.clear();
        state.orphan = false;
      }
    });
    let owner = self.engine.cluster.advisory.owner_id();
    let (mut touched, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
    match self
      .engine
      .catalog
      .kv
      .flush_table_lock_pending(budget)
      .await
    {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {}", err),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Flushes durable table-lock transitions of this session before a
  /// statement, retrying detached sessions best-effort without blocking it.
  pub(in crate::sql) async fn flush_table_lock_releases(
    &self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let owner = self.engine.cluster.advisory.owner_id();
    let (mut touched, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
    match self
      .engine
      .catalog
      .kv
      .flush_table_lock_pending(budget)
      .await
    {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {}", err),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    let orphan_li: Vec<u64> = TABLE_LOCKS.with(|cell| {
      cell
        .borrow()
        .iter()
        .filter_map(|(key, state)| {
          (key.0 == engine_key && key.1 != session && state.orphan && !state.durable.is_empty())
            .then_some(key.1)
        })
        .collect()
    });
    for orphan in orphan_li {
      let (orphan_touched, orphan_err) = reconcile_session(
        self.engine.catalog.kv.as_ref(),
        engine_key,
        orphan,
        owner,
        budget,
      )
      .await;
      if let Some(err) = orphan_err {
        log::warn!("orphan table lock release failed: {}", err.message);
      }
      if orphan_touched {
        self.engine.cluster.lock_wake.signal();
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Validates every held table-lock holder row live before executing a
  /// statement, without taking pre-commit KV locks that would block stale-lease
  /// reclamation while a long statement runs.
  pub(in crate::sql) async fn guard_statement_table_locks(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let owner = self.engine.cluster.advisory.owner_id();
    let guard_li = local_guard_li(engine_key, session, owner);
    let weak_key_li = take_weak_guard_li(engine_key, session);
    let now = Instant::now();
    for (org_id, db_id, table_id) in weak_key_li {
      let Some(meta) = self
        .engine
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
        continue;
      };
      let fence = SchemaFence::from_meta(&meta);
      if self.engine.is_schema_fence_fresh(&fence, now) {
        continue;
      }
      // Re-verify against authoritative storage only when the node lease proof
      // is missing or stale, then refresh the local proof instead of wiping it.
      check_schema_fence(&self.engine.backend, &fence, budget)
        .await
        .map_err(|err| pg_error("40001", err.to_string()))?;
      self.engine.record_schema_fence_verified(&fence, now);
    }
    if guard_li.is_empty() {
      return Ok(());
    }
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    let backend = self.engine.catalog.kv.backend();
    let guard_refs: Vec<&[u8]> = guard_li.iter().map(|(key, _)| key.as_slice()).collect();
    let deadline = budget
      .effective_deadline_ms(Instant::now())
      .map_err(|err| Box::new(err.to_diag()))?;
    let raw_li = backend
      .batch_get(&guard_refs, None, deadline)
      .await
      .map_err(kv_diag)?;
    if raw_li.iter().any(Option::is_none) {
      return Err(pg_error("40001", "table lock holder was lost before commit"));
    }
    Ok(())
  }

  /// Verifies and locks every held table-lock holder row immediately before
  /// transaction commit so an expired/reclaimed holder aborts write publication.
  pub(in crate::sql) async fn guard_commit_table_locks(
    &self,
    txn: &mut SqlTxn<B>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let owner = self.engine.cluster.advisory.owner_id();
    let guard_li = local_guard_li(engine_key, session, owner);
    if guard_li.is_empty() {
      return Ok(());
    }
    let has_writes = txn.is_flushed() || txn.overlay().is_some_and(|overlay| !overlay.is_empty());
    let mut late_li = Vec::new();
    if has_writes {
      let txn_start_ts = txn.start_ts();
      for (key, acquired_ts) in guard_li {
        if acquired_ts <= txn_start_ts {
          let held = txn
            .get_for_update(&key, LockStrength::Update, LockWait::Block)
            .await
            .map_err(store_error_diag)?;
          if held.is_none() {
            return Err(pg_error("40001", "table lock holder was lost before commit"));
          }
        } else {
          // Holder row committed after this explicit transaction's `start_ts`, so
          // verify it live rather than reading invisibly at `start_ts`.
          late_li.push(key);
        }
      }
    } else {
      late_li.extend(guard_li.into_iter().map(|(key, _)| key));
    }
    if !late_li.is_empty() {
      let backend = self.engine.catalog.kv.backend();
      let late_refs: Vec<&[u8]> = late_li.iter().map(Vec::as_slice).collect();
      let deadline = budget
        .effective_deadline_ms(Instant::now())
        .map_err(|err| Box::new(err.to_diag()))?;
      let raw_li = backend
        .batch_get(&late_refs, None, deadline)
        .await
        .map_err(kv_diag)?;
      if raw_li.iter().any(Option::is_none) {
        return Err(pg_error("40001", "table lock holder was lost before commit"));
      }
    }
    Ok(())
  }

  /// Records the current table-lock set at a savepoint.
  pub(in crate::sql) fn table_lock_savepoint(&self, name: &str) {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      let state = map.entry((engine_key, session)).or_default();
      let snapshot = state.held.clone();
      state.savepoints.push((name.to_owned(), snapshot));
    });
  }

  /// Discards the target savepoint and every savepoint established after it.
  pub(in crate::sql) fn table_lock_release_savepoint(&self, name: &str) {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      if let Some(state) = map.get_mut(&(engine_key, session))
        && let Some(pos) = state
          .savepoints
          .iter()
          .rposition(|(saved, _)| saved == name)
      {
        state.savepoints.truncate(pos);
      }
    });
  }

  /// Restores the table-lock set of one savepoint, releasing and downgrading
  /// the durable rows acquired after it.
  pub(in crate::sql) async fn table_lock_rollback_to(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let info = TABLE_LOCKS.with(|cell| {
      let map = cell.borrow();
      let state = map.get(&(engine_key, session))?;
      let pos = state
        .savepoints
        .iter()
        .rposition(|(saved, _)| saved == name)?;
      Some((pos, state.savepoints[pos].1.clone()))
    });
    let Some((pos, snapshot)) = info else {
      return Ok(());
    };
    TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      if let Some(state) = map.get_mut(&(engine_key, session)) {
        state.held = snapshot;
        state.epoch.retain(|(key, mode), _| {
          state
            .held
            .get(key)
            .is_some_and(|mask| mask & (1_u8 << mode) != 0)
        });
        state.savepoints.truncate(pos + 1);
      }
    });
    let owner = self.engine.cluster.advisory.owner_id();
    let (mut touched, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
    match self
      .engine
      .catalog
      .kv
      .flush_table_lock_pending(budget)
      .await
    {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {}", err),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}
