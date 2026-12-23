//! Local and sibling-core database session counting and forced termination.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso};
use anydb_catalog::CancelReason;
use anydb_net::CancelRegistry;
use anydb_pg_server::IdlePoolGroup;
use anydb_spi_kv::KvStore;
use anydb_spi_type::Tso as AnydbSpiTypeTso;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::timeout;

use crate::engine::EngineCtx;

/// Reply channel returned when broadcasting a database-session query or kill to sibling cores.
pub type PeerDbReplyRx = MAsyncRx<mpmc::Ring<usize>>;

/// One cross-core database-session request addressed to a sibling worker core.
pub struct PeerDbReq {
  /// Org whose database sessions are counted or terminated.
  pub org_id: OrgId,
  /// Database whose sessions are counted or terminated.
  pub db_id: DatabaseId,
  /// Count or terminate request.
  pub action: IdleDbAction,
  /// Reply channel the sibling core answers on.
  pub reply: MAsyncTx<mpmc::Ring<usize>>,
}

/// Action requested against active and parked connections of one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleDbAction {
  /// Count active and parked idle sessions attached to `(org_id, db_id)`.
  Count,
  /// Abort and wake active and parked idle sessions attached to `(org_id, db_id)`.
  Terminate,
}

/// A database operation targets all sessions. A suspension targets older admissions.
#[derive(Clone, Copy)]
enum SessionTarget {
  Database(DatabaseId),
  Before(Tso),
}

impl SessionTarget {
  fn matches(self, db: DatabaseId, admitted: Tso) -> bool {
    match self {
      Self::Database(id) => db == id,
      Self::Before(ts) => admitted < ts,
    }
  }
}

/// Wire cancel state of one worker core, shared by every listener it binds.
///
/// The hook is a concrete value instead of a boxed closure: the engine holds it
/// behind a plain map, so a cancel signal reaches the registry and the parked
/// slots with no virtual dispatch on the delivery path.
#[derive(Clone)]
pub struct LocalAbortHook {
  /// Active session registrations of the worker core.
  registry: CancelRegistry,
  /// Parked-slot tables of the worker core's listeners.
  idle: IdlePoolGroup,
}

impl LocalAbortHook {
  /// Builds the hook over the wire listener state of one worker core.
  #[must_use]
  pub fn new(registry: CancelRegistry, idle: IdlePoolGroup) -> Self {
    Self { registry, idle }
  }

  /// Aborts one local wire session or parked connection.
  ///
  /// A plain cancel never closes a parked connection: the parked session sits at
  /// `ReadyForQuery('I')` with no running statement, so PostgreSQL only clears
  /// it. A terminate marks the parked slot aborted and wakes the owning core so
  /// the sweep rehydrates and closes it immediately.
  fn abort(&self, pid: u32, reason: CancelReason) -> bool {
    let mut hit = self.registry.abort(pid);
    if reason == CancelReason::Terminate {
      hit |= self.idle.abort_pid(pid);
    } else {
      hit |= self.idle.contains_pid(pid);
    }
    hit
  }

  /// Aborts every active session of the worker core.
  ///
  /// A node-wide terminate also aborts every parked connection; a node-wide
  /// cancel only interrupts the statements that are actually running.
  fn abort_all(&self, reason: CancelReason) {
    self.registry.abort_all();
    if reason != CancelReason::Terminate {
      return;
    }
    self.idle.abort_all();
  }

  /// Appends the `(pid, org, database)` of every parked session.
  fn parked_session_li(&self, out: &mut Vec<(u32, OrgId, DatabaseId)>) {
    let mut meta_li = Vec::new();
    self.idle.meta_li(&mut meta_li);
    out.extend(meta_li.into_iter().map(|meta| {
      (
        meta.pid,
        OrgId::new(meta.org_id.get()),
        DatabaseId::new(meta.db_id.get()),
      )
    }));
  }

  /// Counts or terminates the parked sessions attached to one database.
  fn idle_db_session(&self, org_id: OrgId, target: SessionTarget, action: IdleDbAction) -> usize {
    let (db_id, before) = match target {
      SessionTarget::Database(db_id) => (Some(db_id), None),
      SessionTarget::Before(ts) => (None, Some(ts)),
    };
    if action == IdleDbAction::Terminate {
      self.idle.abort_scope(org_id, db_id, before)
    } else {
      self.idle.count_scope(org_id, db_id, before)
    }
  }

  /// Counts parked sessions of one org admitted before `before`.
  pub(crate) fn idle_stale_cnt(&self, org_id: OrgId, before: Tso) -> usize {
    self.idle_db_session(org_id, SessionTarget::Before(before), IdleDbAction::Count)
  }

  /// Terminates parked sessions of one org admitted before `before`.
  pub(crate) fn idle_stale_abort(&self, org_id: OrgId, before: Tso) -> usize {
    self.idle_db_session(
      org_id,
      SessionTarget::Before(before),
      IdleDbAction::Terminate,
    )
  }

  /// Distinct organizations holding a parked session older than `before`.
  fn stale_idle_org_li(&self, before: Tso) -> Vec<OrgId> {
    let before_spi = AnydbSpiTypeTso::from_part(
      before.physical_ms(),
      u32::try_from(before.get() & 0x3_ffff).unwrap_or(u32::MAX),
    );
    let mut meta_li = Vec::new();
    self.idle.meta_li(&mut meta_li);
    let mut org_li: Vec<OrgId> = meta_li
      .into_iter()
      .filter(|meta| meta.admitted < before_spi)
      .map(|meta| OrgId::new(meta.org_id.get()))
      .collect();
    org_li.sort_unstable_by_key(|org| org.get());
    org_li.dedup();
    org_li
  }

  /// Terminates every parked session admitted before `before` across all orgs.
  pub(crate) fn idle_abort_before(&self, before: Tso) -> usize {
    self
      .stale_idle_org_li(before)
      .into_iter()
      .map(|org_id| self.idle_stale_abort(org_id, before))
      .sum()
  }
}

/// Cross-core database-session bus of one worker core.
///
/// The registered transmitters are concrete channel handles, so the engine
/// broadcasts a count or terminate request without a boxed callback and a later
/// worker registration never overwrites an earlier one.
#[derive(Clone)]
pub struct PeerDbHook {
  /// Transmitters of the sibling worker cores.
  tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>,
}

impl PeerDbHook {
  /// Builds the bus over the sibling worker transmitters.
  #[must_use]
  pub fn new(tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>) -> Self {
    Self { tx_li }
  }

  /// Broadcasts one request, returning the expected reply count and receiver.
  fn request(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    action: IdleDbAction,
  ) -> Option<(usize, PeerDbReplyRx)> {
    if self.tx_li.is_empty() {
      return None;
    }
    let (reply_tx, reply_rx) = mpmc::bounded_async::<usize>(self.tx_li.len());
    let mut sent = 0_usize;
    for tx in &self.tx_li {
      let req = PeerDbReq {
        org_id,
        db_id,
        action,
        reply: reply_tx.clone(),
      };
      if tx.try_send(req).is_ok() {
        sent += 1;
      }
    }
    (sent > 0).then_some((sent, reply_rx))
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Registers the wire listener state of one worker core.
  ///
  /// Entries are keyed by worker, so a second worker sharing this engine adds
  /// its own hook instead of replacing the first one.
  pub fn register_local_abort_hook(&self, worker: usize, hook: LocalAbortHook) {
    self
      .cluster
      .local_abort_hook
      .borrow_mut()
      .insert(worker, hook);
  }

  /// Registers the multi-core peer-worker broadcast bus on this core.
  pub fn set_peer_db_hook(&self, hook: PeerDbHook) {
    *self.cluster.peer_db_hook.borrow_mut() = Some(hook);
  }

  /// Aborts one local wire session or parked connection of every worker core.
  pub(crate) fn abort_local_pid(&self, pid: u32, reason: CancelReason) -> bool {
    let mut hit = false;
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hit |= hook.abort(pid, reason);
    }
    hit
  }

  /// Aborts every local wire session of every worker core.
  pub(crate) fn abort_local_all(&self, reason: CancelReason) {
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hook.abort_all(reason);
    }
  }

  /// Collects the `(pid, org, database)` of every parked session.
  ///
  /// A dehydrated wire backend still owns a connection slot and an org
  /// quota, so it must stay visible to `pg_stat_activity` and to the
  /// superuser-only cancel/terminate path that validates the target there.
  pub(crate) fn parked_session_li(&self) -> Vec<(u32, OrgId, DatabaseId)> {
    let mut out = Vec::new();
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hook.parked_session_li(&mut out);
    }
    out
  }

  /// Counts parked idle sessions attached to `(org_id, db_id)` on this core.
  pub(crate) fn local_idle_db_session_cnt(&self, org_id: OrgId, db_id: DatabaseId) -> usize {
    self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_db_session(org_id, SessionTarget::Database(db_id), IdleDbAction::Count))
      .sum()
  }

  /// Terminate parked sessions of one database or the entire organization.
  fn terminate_local_idle_db_sessions(&self, org_id: OrgId, target: SessionTarget) -> usize {
    self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_db_session(org_id, target, IdleDbAction::Terminate))
      .sum()
  }

  /// Counts both active and parked local sessions attached to `(org_id, db_id)`.
  pub fn local_db_session_cnt(&self, org_id: OrgId, db_id: DatabaseId) -> usize {
    let active = self
      .cluster
      .activity_map
      .borrow()
      .values()
      .filter(|activity| activity.org_id == org_id && activity.db_id == db_id)
      .count();
    active + self.local_idle_db_session_cnt(org_id, db_id)
  }

  /// Terminates every active and parked local session attached to `(org_id, db_id)`.
  pub fn terminate_local_db_sessions(&self, org_id: OrgId, db_id: DatabaseId) -> usize {
    self.terminate_local_sessions(org_id, SessionTarget::Database(db_id))
  }

  pub(crate) fn revoke_org_sessions(&self, org_id: OrgId, ts: Tso) {
    self.stop_org_subscription(org_id);
    self.terminate_local_sessions(org_id, SessionTarget::Before(ts));
  }

  /// Terminates every local active and parked session admitted before `ts`.
  ///
  /// A feed reconnect gap may have skipped a revocation for any organization,
  /// so only sessions that predate the gap are fenced while newer admissions
  /// re-confirmed the control plane after the gap.
  pub(crate) fn revoke_all_sessions_before(&self, ts: Tso) -> usize {
    let local_pid_li: Vec<u32> = self
      .cluster
      .activity_map
      .borrow()
      .iter()
      .filter(|(_, activity)| activity.admitted < ts)
      .map(|(pid, _)| *pid)
      .collect();
    let mut signaled = 0_usize;
    for pid in local_pid_li {
      if self.cancel_backend_with(pid, CancelReason::Terminate) {
        signaled += 1;
      }
    }
    let idle = self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_abort_before(ts))
      .sum::<usize>();
    signaled + idle
  }

  /// Number of local active and parked sessions of `org_id` admitted before `ts`.
  pub(crate) fn local_stale_session_cnt(&self, org_id: OrgId, ts: Tso) -> usize {
    let active = self
      .cluster
      .activity_map
      .borrow()
      .values()
      .filter(|activity| activity.org_id == org_id && activity.admitted < ts)
      .count();
    let idle = self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_stale_cnt(org_id, ts))
      .sum::<usize>();
    active + idle
  }

  fn terminate_local_sessions(&self, org_id: OrgId, target: SessionTarget) -> usize {
    let local_pid_li: Vec<u32> = self
      .cluster
      .activity_map
      .borrow()
      .iter()
      .filter(|(_, activity)| {
        activity.org_id == org_id && target.matches(activity.db_id, activity.admitted)
      })
      .map(|(pid, _)| *pid)
      .collect();
    let mut signaled = 0_usize;
    for pid in local_pid_li {
      if self.cancel_backend_with(pid, CancelReason::Terminate) {
        signaled += 1;
      }
    }
    signaled + self.terminate_local_idle_db_sessions(org_id, target)
  }

  /// Sums active and parked sessions on sibling worker cores of this node.
  pub(crate) async fn peer_db_session_cnt(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> usize {
    let Some((expected, rx)) = self.invoke_peer_db(org_id, db_id, IdleDbAction::Count) else {
      return 0;
    };
    let mut total = 0_usize;
    let deadline = peer_wait_deadline(budget, Duration::from_millis(50));
    for _ in 0..expected {
      let Some(remain) = deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      match timeout(remain, rx.recv()).await {
        Ok(Ok(cnt)) => total = total.saturating_add(cnt),
        Ok(Err(_)) | Err(_) => break,
      }
    }
    total
  }

  /// Terminates and briefly drains database sessions across sibling worker cores of this node.
  pub(crate) async fn terminate_peer_db_sessions(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) {
    let Some((expected, rx)) = self.invoke_peer_db(org_id, db_id, IdleDbAction::Terminate) else {
      return;
    };
    let deadline = peer_wait_deadline(budget, Duration::from_millis(150));
    for _ in 0..expected {
      let Some(remain) = deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      match timeout(remain, rx.recv()).await {
        Ok(Ok(_)) => {}
        Ok(Err(_)) | Err(_) => break,
      }
    }
  }

  fn invoke_peer_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    action: IdleDbAction,
  ) -> Option<(usize, PeerDbReplyRx)> {
    let hook = self.cluster.peer_db_hook.borrow();
    hook
      .as_ref()
      .and_then(|hook| hook.request(org_id, db_id, action))
  }
}

fn peer_wait_deadline(budget: TimeoutBudget, cap: Duration) -> Instant {
  let now = Instant::now();
  let dur = match budget.remaining_dur(now) {
    Some(rem) => rem.min(cap),
    None => cap,
  };
  now + dur
}
