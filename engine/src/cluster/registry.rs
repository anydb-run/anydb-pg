//! Local backend registry, cancel routing and staged cancel signals.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Registers one local backend for the activity view and cancel routing.
  pub(crate) fn register_session(
    &self,
    pid: u32,
    activity: SessionActivity,
    abort: Rc<AbortSource>,
  ) {
    self.cluster.activity_map.borrow_mut().insert(pid, activity);
    self
      .cluster
      .cancel_map
      .borrow_mut()
      .insert(pid, CancelReg { source: abort });
  }

  /// Removes one local backend from the activity view and cancel routing.
  pub(crate) fn unregister_session(&self, pid: u32) {
    self.cluster.activity_map.borrow_mut().remove(&pid);
    self.cluster.cancel_map.borrow_mut().remove(&pid);
    self.cluster.cancel_reason_map.borrow_mut().remove(&pid);
    // A database drop may be waiting for the last session of the target to go.
    self.cluster.session_drop_wake.notify_one();
  }

  /// Updates the query text and state rendered for one local backend.
  pub(crate) fn mark_session(&self, pid: u32, state: &str, query: &str) {
    if let Some(activity) = self.cluster.activity_map.borrow_mut().get_mut(&pid) {
      activity.state.clear();
      activity.state.push_str(state);
      activity.query.clear();
      // Truncate on a UTF-8 boundary without allocating a temporary string.
      let end = query
        .char_indices()
        .nth(ACTIVITY_QUERY_MAX)
        .map_or(query.len(), |(idx, _)| idx);
      activity.query.push_str(&query[..end]);
    }
  }

  /// Updates the client application name rendered for one local backend.
  pub(crate) fn set_session_application(&self, pid: u32, application_name: &str) {
    if let Some(activity) = self.cluster.activity_map.borrow_mut().get_mut(&pid) {
      activity.application_name.clear();
      activity.application_name.push_str(application_name);
    }
  }

  /// Aborts one local backend, or every local backend for this node's pid.
  pub fn cancel_backend(&self, pid: u32) -> bool {
    self.cancel_backend_with(pid, CancelReason::Cancel)
  }

  /// Aborts every local backend of this node and returns the affected pids.
  ///
  /// The wire listeners of every worker core are aborted through their
  /// registered hook even when this engine has no embedded backend registered:
  /// a node-wide signal must reach parked network connections too, not only the
  /// embedded sessions held in `cancel_map`.
  pub(crate) fn cancel_node_backend_li(&self, reason: CancelReason) -> Vec<u32> {
    let pid_li: Vec<u32> = self.cluster.cancel_map.borrow().keys().copied().collect();
    if !pid_li.is_empty() {
      let mut reason_map = self.cluster.cancel_reason_map.borrow_mut();
      for &local_pid in &pid_li {
        reason_map.insert(local_pid, reason);
      }
      drop(reason_map);
      for reg in self.cluster.cancel_map.borrow().values() {
        reg.source.abort();
      }
    }
    self.abort_local_all(reason);
    pid_li
  }

  /// Aborts one local backend and records why the signal was delivered.
  ///
  /// A pid missing from `cancel_map` may still belong to a network session that
  /// is parked in the wire listener, so the registered local hook is consulted
  /// for every signal instead of returning early.
  pub(crate) fn cancel_backend_with(&self, pid: u32, reason: CancelReason) -> bool {
    if pid == self.node_pid_u32() {
      self.cancel_node_backend_li(reason);
      return true;
    }
    let mut hit = false;
    let source = self
      .cluster
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|reg| Rc::clone(&reg.source));
    if let Some(source) = source {
      self
        .cluster
        .cancel_reason_map
        .borrow_mut()
        .insert(pid, reason);
      source.abort();
      hit = true;
    }
    self.abort_local_pid(pid, reason) || hit
  }

  /// Whether an administrator terminated the local backend `pid`.
  pub(crate) fn session_terminated(&self, pid: u32) -> bool {
    self.cluster.cancel_reason_map.borrow().get(&pid) == Some(&CancelReason::Terminate)
  }

  /// Terminates every local active or idle session bound to one org user.
  ///
  /// Matching uses the authenticated directory user recorded on each session,
  /// so another user of the same org keeps its connection. Parked wire slots
  /// are revalidated when they resume and reject the disabled user there.
  pub(crate) fn revoke_user_sessions(&self, org_id: OrgId, user_id: UserId) -> usize {
    let pid_li: Vec<u32> = self
      .cluster
      .activity_map
      .borrow()
      .iter()
      .filter(|(_, activity)| activity.org_id == org_id && activity.user_id == Some(user_id))
      .map(|(pid, _)| *pid)
      .collect();
    let mut signaled = 0_usize;
    for pid in pid_li {
      if self.cancel_backend_with(pid, CancelReason::Terminate) {
        signaled += 1;
      }
    }
    signaled
  }

  /// Owner nonce stamped on cancel signals emitted by this core.
  pub(super) fn advisory_origin(&self) -> LeaseOwnerId {
    LeaseOwnerId::new(self.node_owner_raw())
  }

  /// Fixed owner bytes of this compute node.
  pub(crate) fn node_owner_raw(&self) -> [u8; 16] {
    let mut raw = [0_u8; 16];
    raw[..4].copy_from_slice(&self.node_id_wire().to_be_bytes());
    raw
  }
}
