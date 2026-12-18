//! Session-local table-lock state, savepoint snapshots and durable transitions.

use std::{cell::RefCell, mem, rc::Rc};

use anydb_base::LeaseOwnerId;
use anydb_catalog::{Catalog, Error as CatalogError, TableLockHolderId, TableLockScope};
use anydb_kv::KvClient;
use anydb_pg_parser::TableLockMode;
use ihash::HashMap;

use super::super::*;

/// Relation identity of one held table lock.
pub(super) type TableLockKey = (u64, u64, u64);

/// Session identity inside one engine core.
type SessionKey = (usize, u64);

/// Held table-lock modes of one session keyed by relation identity.
type TableLockMap = HashMap<TableLockKey, TableLockMode>;

/// One savepoint snapshot of a session's held table locks.
type SavepointSnapshot = (String, TableLockMap);

/// One ephemeral active-statement table lock held until the statement ends.
#[derive(Debug, Clone, Copy)]
pub(super) struct ActiveTableLock {
  /// Relation identity.
  pub(super) scope: TableLockScope,
  /// Mode rank whose shared active lock is held.
  pub(super) mode: u8,
  /// Pessimistic lock owner timestamp used to release it.
  pub(super) start_ts: u64,
}

/// One durable table-lock transition from the last persisted mode to the
/// session's current desired mode.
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
  /// Rewrite one holder row after a savepoint rollback.
  SetMode {
    /// Relation identity.
    key: TableLockKey,
    /// Session owning the row.
    holder: u64,
    /// Mode rank persisted in the row.
    from: u8,
    /// Mode rank restored by the savepoint.
    to: u8,
    /// Restored mode recorded after a successful transition.
    to_mode: TableLockMode,
  },
}

/// Held modes, durable modes and savepoint snapshots of one session on this core.
#[derive(Default)]
struct SessionTableLock {
  /// Strongest mode currently desired per relation.
  held: TableLockMap,
  /// Modes last confirmed in the durable holder rows.
  durable: TableLockMap,
  /// Snapshots pushed by `SAVEPOINT`, oldest first.
  savepoints: Vec<SavepointSnapshot>,
  /// Ephemeral active-statement locks of the current autocommit statement.
  active_li: Vec<ActiveTableLock>,
  /// The owning session is gone; only durable cleanup remains.
  orphan: bool,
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

/// Highest of two modes, used to merge implicit and explicit requests.
pub(super) fn stronger_mode(left: TableLockMode, right: TableLockMode) -> TableLockMode {
  if mode_rank(left) >= mode_rank(right) {
    left
  } else {
    right
  }
}

/// Whether this session already holds at least `mode` on `key`.
pub(super) fn local_has_mode(
  engine_key: usize,
  session: u64,
  key: TableLockKey,
  mode: TableLockMode,
) -> bool {
  TABLE_LOCKS.with(|cell| {
    cell
      .borrow()
      .get(&(engine_key, session))
      .and_then(|state| state.held.get(&key))
      .is_some_and(|held| mode_rank(*held) >= mode_rank(mode))
  })
}

/// Records one ephemeral active-statement lock of the current statement.
pub(super) fn local_push_active(engine_key: usize, session: u64, lock: ActiveTableLock) {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let state = map.entry((engine_key, session)).or_default();
    state.active_li.push(lock);
  });
}

/// Takes every ephemeral active-statement lock of this session.
fn local_take_active(engine_key: usize, session: u64) -> Vec<ActiveTableLock> {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    map
      .get_mut(&(engine_key, session))
      .map(|state| mem::take(&mut state.active_li))
      .unwrap_or_default()
  })
}

/// Records one acquired mode in the local session and durable-target state.
pub(super) fn local_set_mode(
  engine_key: usize,
  session: u64,
  key: TableLockKey,
  mode: TableLockMode,
) {
  TABLE_LOCKS.with(|cell| {
    let mut map = cell.borrow_mut();
    let state = map.entry((engine_key, session)).or_default();
    state
      .held
      .entry(key)
      .and_modify(|held| *held = stronger_mode(*held, mode))
      .or_insert(mode);
    state
      .durable
      .entry(key)
      .and_modify(|durable| *durable = stronger_mode(*durable, mode))
      .or_insert(mode);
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
        && state.active_li.is_empty()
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
      match state.held.get(&key).copied() {
        None => op_li.push(TableLockOp::Release {
          key,
          holder: session,
          mode: mode_rank(durable),
        }),
        Some(want) if want != durable => op_li.push(TableLockOp::SetMode {
          key,
          holder: session,
          from: mode_rank(durable),
          to: mode_rank(want),
          to_mode: want,
        }),
        Some(_) => {}
      }
    }
    op_li
  })
}

/// Runs one durable table-lock transition against the registry.
async fn apply_durable_op<B: KvClient>(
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
    TableLockOp::SetMode {
      key: (org_id, db_id, table_id),
      holder,
      from,
      to,
      ..
    } => {
      let _ = catalog
        .set_table_lock_mode(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id: holder,
            owner_id: owner,
          },
          (from, to),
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
      TableLockOp::Release { key, .. } => {
        state.durable.remove(&key);
      }
      TableLockOp::SetMode { key, to_mode, .. } => {
        state.durable.insert(key, to_mode);
      }
    }
  });
}

/// Reconciles one session's durable rows with its desired modes, keeping any
/// failed transitions as the remaining difference for a later retry.
async fn reconcile_session<B: KvClient>(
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
      first_err.get_or_insert_with(|| store_diag(err));
    } else {
      record_durable_op(engine_key, session, op);
    }
  }
  prune_session(engine_key, session);
  (true, first_err)
}

impl<B: KvClient> EmbedSqlSession<B> {
  /// Releases every transaction-scoped table lock locally and starts the
  /// durable cleanup when the session disconnects.
  pub(in crate::sql) fn release_table_locks(&self) {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let (has_durable, active_li) = TABLE_LOCKS.with(|cell| {
      let mut map = cell.borrow_mut();
      let Some(state) = map.get_mut(&(engine_key, session)) else {
        return (false, Vec::new());
      };
      state.held.clear();
      state.savepoints.clear();
      let active_li = mem::take(&mut state.active_li);
      let has_durable = !state.durable.is_empty();
      state.orphan = has_durable;
      (has_durable, active_li)
    });
    if !active_li.is_empty() && try_current_driver().is_some() {
      let catalog = Rc::clone(&self.engine.catalog.kv);
      let wake = Rc::clone(&self.engine.cluster.lock_wake);
      spawn_local(async move {
        for lock in active_li {
          if let Err(err) = catalog
            .release_table_active_lock(lock.scope, lock.mode, lock.start_ts, TimeoutBudget::empty())
            .await
          {
            log::warn!("table active lock disconnect release failed: {}", err);
          }
        }
        wake.signal();
      });
    }
    if !has_durable {
      prune_session(engine_key, session);
      return;
    }
    let wake = Rc::clone(&self.engine.cluster.lock_wake);
    if try_current_driver().is_some() {
      // A live reactor drains the durable rows immediately so waiters wake
      // without waiting for the next statement on this core.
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
        state.orphan = false;
      }
    });
    let owner = self.engine.cluster.advisory.owner_id();
    let (touched, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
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
    let (touched, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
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

  /// Releases the ephemeral active locks of the just-finished autocommit
  /// statement and wakes any cross-core waiter blocked on them.
  pub(in crate::sql) async fn release_table_active_locks(&self, budget: TimeoutBudget) {
    let engine_key = Rc::as_ptr(&self.engine) as usize;
    let session = self.advisory_session();
    let active_li = local_take_active(engine_key, session);
    if active_li.is_empty() {
      prune_session(engine_key, session);
      return;
    }
    for lock in active_li {
      if let Err(err) = self
        .engine
        .catalog
        .kv
        .release_table_active_lock(lock.scope, lock.mode, lock.start_ts, budget)
        .await
      {
        log::warn!(
          "table active lock release failed: {}",
          store_diag(err).message
        );
      }
    }
    self.engine.cluster.lock_wake.signal();
    prune_session(engine_key, session);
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
        state.savepoints.truncate(pos + 1);
      }
    });
    let owner = self.engine.cluster.advisory.owner_id();
    let (_, first_err) = reconcile_session(
      self.engine.catalog.kv.as_ref(),
      engine_key,
      session,
      owner,
      budget,
    )
    .await;
    self.engine.cluster.lock_wake.signal();
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}
