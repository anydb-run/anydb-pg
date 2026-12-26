//! PostgreSQL advisory lock coordination.
//!
//! Advisory locks are keyed by `(org, database, key)` so unrelated orgs
//! and databases never share a lock namespace. Sessions are identified by a
//! host-provided globally unique id instead of a per-core backend pid.
//!
//! The production host persists session locks as lease rows in
//! `SYS_ADVISORY_LOCK` and transaction locks as TiKV pessimistic locks inside
//! the active transaction, which gives cluster-wide exclusivity and automatic
//! release on commit/abort. This type is the synchronous per-core facade the
//! executor's builtin SPI can call; the host backs it with that lease store.

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use hio_exec::cold_pin;
use hio_sync::Notify;
use ihash::{HashMap, HashSet};

use crate::error::{Error, Result};

/// PostgreSQL advisory lock key, either one `bigint` or two `int4` halves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdvisoryKey {
  /// Single 64-bit key.
  Big(i64),
  /// Pair of 32-bit keys.
  Pair(i32, i32),
}

/// `(org, database)` namespace of one advisory lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AdvisoryScope {
  /// Org owning the lock.
  pub org_id: OrgId,
  /// Database owning the lock.
  pub db_id: DatabaseId,
}

impl AdvisoryScope {
  /// Builds one lock namespace.
  pub const fn new(org_id: OrgId, db_id: DatabaseId) -> Self {
    Self { org_id, db_id }
  }
}

/// One fully-qualified advisory lock key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct LockKey {
  scope: AdvisoryScope,
  key: AdvisoryKey,
}

/// One asynchronous advisory-lock request delegated to the host.
///
/// The synchronous builtin evaluator cannot await the cluster lease store, so
/// an operation is parked in [`AdvisoryRemote::request`] and the executor
/// retries the expression after [`AdvisoryRemote::resolve_pending`] resolves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvisoryOp {
  /// Acquires one key for the calling session.
  Acquire {
    /// Fully-qualified lock key.
    key: AdvisoryKey,
    /// Whether the acquisition is transaction-scoped.
    xact: bool,
    /// Whether the request blocks until the key is free.
    blocking: bool,
    /// Whether the acquisition is shared.
    shared: bool,
  },
  /// Releases one session-level acquisition of a key.
  Unlock {
    /// Fully-qualified lock key.
    key: AdvisoryKey,
    /// Whether the release targets a shared acquisition.
    shared: bool,
  },
  /// Releases every session-level lock of the calling session.
  UnlockAll,
}

/// Result of one host-delegated advisory-lock request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvisoryReply {
  /// The key is now held by the calling session.
  Granted,
  /// The key is held by another session.
  Denied,
  /// A session-level release reported whether the key was held.
  Unlocked(bool),
}

/// Host callback executing one advisory-lock request against the lease store.
///
/// The callback is a static generic trait, so the engine's lease-store host is
/// monomorphized into the provider without a `dyn` table or a boxed future.
pub trait AdvisoryCall {
  /// Executes one request and returns the reply to replay.
  fn call(&self, op: AdvisoryOp) -> impl Future<Output = Result<AdvisoryReply>>;
}

/// One parked operation waiting for the executor retry hook.
type PendingSlot = RefCell<Option<AdvisoryOp>>;
/// Ordered log of resolved operations and their replayable replies.
type ReplyLog = RefCell<Vec<(AdvisoryOp, AdvisoryReply)>>;

/// Cluster-backed advisory operations of one session.
///
/// A parked operation is consumed by [`Self::resolve_pending`] from the
/// executor's [`AdvisoryLockWait`](crate::Error::LockNotAvailable) retry hook.
/// Every resolved operation is appended to an ordered replay log, and the next
/// synchronous evaluation of the same expression replays the log from the
/// cursor. A single slot would drop the earlier replies of a multi-call
/// expression such as `SELECT pg_advisory_lock(1), pg_advisory_lock(2)`.
#[derive(Debug, Clone)]
pub struct AdvisoryRemote {
  pending: Rc<PendingSlot>,
  reply_li: Rc<ReplyLog>,
  cursor: Rc<Cell<usize>>,
}

impl Default for AdvisoryRemote {
  fn default() -> Self {
    Self::new()
  }
}

impl AdvisoryRemote {
  /// Builds one empty replay facade.
  pub fn new() -> Self {
    Self {
      pending: Rc::new(RefCell::new(None)),
      reply_li: Rc::new(RefCell::new(Vec::new())),
      cursor: Rc::new(Cell::new(0)),
    }
  }

  /// Consumes the reply at the replay cursor when it was produced for `op`.
  ///
  /// Calls are replayed in expression order, so a mismatch means the current
  /// attempt reached a call that has not been resolved yet.
  pub fn take_reply(&self, op: AdvisoryOp) -> Option<AdvisoryReply> {
    let cursor = self.cursor.get();
    let log = self.reply_li.borrow();
    let (done, reply) = *log.get(cursor)?;
    if done != op {
      return None;
    }
    drop(log);
    self.cursor.set(cursor.saturating_add(1));
    Some(reply)
  }

  /// Rewinds the replay cursor before re-evaluating an expression.
  pub fn reset_cursor(&self) {
    self.cursor.set(0);
  }

  /// Clears the replay log and any parked request after one expression ends.
  pub fn reset_eval(&self) {
    self.reply_li.borrow_mut().clear();
    *self.pending.borrow_mut() = None;
    self.cursor.set(0);
  }

  /// Parks `op` for the executor retry hook.
  ///
  /// Always returns [`Error::LockNotAvailable`] so the caller reports the same
  /// cooperative retry signal the local lock table uses for contended waits.
  pub fn request(&self, op: AdvisoryOp) -> Result<()> {
    *self.pending.borrow_mut() = Some(op);
    Err(Error::LockNotAvailable(String::from(
      "advisory lock request pending",
    )))
  }

  /// Resolves the parked operation through `call` and records its reply.
  ///
  /// # Errors
  ///
  /// Forwards the host lease-store failure.
  pub async fn resolve_pending<C: AdvisoryCall>(&self, call: &C) -> Result<()> {
    let Some(op) = self.pending.borrow_mut().take() else {
      return Ok(());
    };
    let reply = cold_pin(|| call.call(op)).await?;
    self.reply_li.borrow_mut().push((op, reply));
    Ok(())
  }

  /// Whether one request is waiting for the executor retry hook.
  pub fn has_pending(&self) -> bool {
    self.pending.borrow().is_some()
  }
}

/// Acquisition mode of one advisory-lock request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdvisoryMode {
  /// Transaction-scoped instead of session-scoped.
  pub(crate) xact: bool,
  /// Block until the key is free instead of returning immediately.
  pub(crate) blocking: bool,
  /// Shared acquisition, compatible with other shared holders.
  pub(crate) shared: bool,
}

/// One session holding a key, with its acquisition count and mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdvisoryHolder {
  session: u64,
  xact: bool,
  count: u32,
  /// Whether the acquisition is shared, so other sessions may hold it too.
  shared: bool,
}

/// Advisory lock table exposed to the executor's builtin evaluator.
#[derive(Debug, Default)]
pub struct AdvisoryLockState {
  holder_map: HashMap<LockKey, Vec<AdvisoryHolder>>,
  waiter_map: HashMap<LockKey, Rc<Notify>>,
  /// Locks held by each session, so transaction end is O(locks held), not O(keys).
  session_map: HashMap<u64, HashSet<LockKey>>,
}

impl AdvisoryLockState {
  /// Creates an empty lock table.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns or allocates the per-key waiter notifier.
  pub fn notify_for(&mut self, scope: AdvisoryScope, key: AdvisoryKey) -> Rc<Notify> {
    Rc::clone(
      self
        .waiter_map
        .entry(LockKey { scope, key })
        .or_insert_with(|| Rc::new(Notify::new())),
    )
  }

  /// Wakes every waiter queued for `key` and removes the stale entry.
  fn wake_key(&mut self, key: LockKey) {
    if let Some(notify) = self.waiter_map.remove(&key) {
      notify.notify_waiter_li();
    }
  }

  /// Acquires `key` for `session`.
  ///
  /// A free key is granted immediately. A key held by another session yields
  /// `Ok(false)` for the `try` variants and [`Error::LockNotAvailable`] for
  /// blocking variants so the async executor can yield on [`Self::notify_for`].
  pub(crate) fn acquire(
    &mut self,
    scope: AdvisoryScope,
    session: u64,
    key: AdvisoryKey,
    mode: AdvisoryMode,
  ) -> Result<bool> {
    let lock_key = LockKey { scope, key };
    let holder_li = self.holder_map.entry(lock_key).or_default();
    if let Some(holder) = holder_li.iter_mut().find(|holder| {
      holder.session == session && holder.xact == mode.xact && holder.shared == mode.shared
    }) {
      holder.count = holder.count.saturating_add(1);
      return Ok(true);
    }
    // Shared acquisitions coexist; an exclusive holder excludes every other
    // session, and an exclusive request excludes any existing holder.
    if let Some(holder) = holder_li
      .iter()
      .find(|holder| holder.session != session && (!mode.shared || !holder.shared))
    {
      return if mode.blocking {
        Err(Error::LockNotAvailable(format!(
          "advisory lock held by session {}",
          holder.session
        )))
      } else {
        Ok(false)
      };
    }
    holder_li.push(AdvisoryHolder {
      session,
      xact: mode.xact,
      count: 1,
      shared: mode.shared,
    });
    self
      .session_map
      .entry(session)
      .or_default()
      .insert(lock_key);
    Ok(true)
  }

  /// Releases one session-level acquisition of `key` held by `session`.
  ///
  /// The mode selects between `pg_advisory_unlock` and
  /// `pg_advisory_unlock_shared`. Transaction-level acquisitions are not
  /// affected and are released only at transaction end.
  pub fn release(
    &mut self,
    scope: AdvisoryScope,
    session: u64,
    key: AdvisoryKey,
    shared: bool,
  ) -> bool {
    let lock_key = LockKey { scope, key };
    let Some(holder_li) = self.holder_map.get_mut(&lock_key) else {
      return false;
    };
    let Some(index) = holder_li
      .iter()
      .position(|holder| holder.session == session && !holder.xact && holder.shared == shared)
    else {
      return false;
    };
    if let Some(holder) = holder_li.get_mut(index) {
      holder.count = holder.count.saturating_sub(1);
      if holder.count == 0 {
        holder_li.remove(index);
      }
    }
    if holder_li.is_empty() {
      self.holder_map.remove(&lock_key);
      self.wake_key(lock_key);
    }
    if self
      .holder_map
      .get(&lock_key)
      .is_none_or(|holder_li| !holder_li.iter().any(|holder| holder.session == session))
      && let Some(key_li) = self.session_map.get_mut(&session)
    {
      key_li.remove(&lock_key);
      if key_li.is_empty() {
        self.session_map.remove(&session);
      }
    }
    true
  }

  /// Releases only the session-level locks of `session` in one database.
  pub fn release_session(&mut self, scope: AdvisoryScope, session: u64) {
    self.release_matching(Some(scope), session, true, false);
  }

  /// Releases every session-level and transaction-level lock of `session`.
  ///
  /// Called when a backend disconnects.
  pub fn release_all(&mut self, session: u64) {
    self.release_matching(None, session, true, true);
  }

  /// Releases only the transaction-scoped locks of `session`.
  pub fn release_xact(&mut self, session: u64) {
    self.release_matching(None, session, false, true);
  }

  fn release_matching(
    &mut self,
    scope: Option<AdvisoryScope>,
    session: u64,
    drop_session: bool,
    drop_xact: bool,
  ) {
    let Some(key_li) = self.session_map.get(&session) else {
      return;
    };
    let mut drop_key_li = Vec::new();
    for &lock_key in key_li.iter() {
      if scope.is_some_and(|wanted| wanted != lock_key.scope) {
        continue;
      }
      let Some(holder_li) = self.holder_map.get_mut(&lock_key) else {
        continue;
      };
      let before = holder_li.len();
      holder_li.retain(|holder| {
        !(holder.session == session && if holder.xact { drop_xact } else { drop_session })
      });
      if holder_li.len() != before && holder_li.is_empty() {
        self.holder_map.remove(&lock_key);
        drop_key_li.push(lock_key);
      }
    }
    if let Some(current) = self.session_map.get_mut(&session) {
      for lock_key in &drop_key_li {
        current.remove(lock_key);
      }
      if current.is_empty() {
        self.session_map.remove(&session);
      }
    }
    for lock_key in drop_key_li {
      self.wake_key(lock_key);
    }
  }

  /// Whether `session` currently holds `key`.
  pub fn held_by(&self, scope: AdvisoryScope, session: u64, key: AdvisoryKey) -> bool {
    self
      .holder_map
      .get(&LockKey { scope, key })
      .is_some_and(|holder_li| holder_li.iter().any(|holder| holder.session == session))
  }

  /// Whether `session` holds at least one advisory lock.
  pub fn session_holds(&self, session: u64) -> bool {
    self.session_map.contains_key(&session)
  }

  /// Total number of live holders across every key.
  pub fn holder_cnt(&self) -> usize {
    self
      .holder_map
      .values()
      .map(|holder_li| holder_li.len())
      .sum()
  }
}
