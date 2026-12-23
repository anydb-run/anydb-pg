//! Organization revocation admission floors and status.

use super::*;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Refreshes the disconnected watermark when no stale session remains.
  fn mark_revoke_disconnected_if_done(&self, org_id: OrgId, ts: Tso) {
    if ts.get() == 0 || self.local_stale_session_cnt(org_id, ts) != 0 {
      return;
    }
    let mut map = self.cluster.revoke_disconnected_tso.borrow_mut();
    let slot = map.entry(org_id).or_insert(Tso::ZERO);
    *slot = (*slot).max(ts);
  }

  /// Applies one committed organization revocation with monotonic progress.
  ///
  /// A delayed older batch or redelivered row never re-terminates a session
  /// admitted after the newer revocation already took effect.
  pub(crate) fn record_org_revocation(&self, org_id: OrgId, ts: Tso) {
    let changed = {
      let mut map = self.cluster.revoke_committed_tso.borrow_mut();
      let slot = map.entry(org_id).or_insert(Tso::ZERO);
      let changed = ts > *slot;
      if changed {
        *slot = ts;
      }
      changed
    };
    if !changed {
      return;
    }
    self.revoke_org_sessions(org_id, ts);
    self.mark_revoke_disconnected_if_done(org_id, ts);
  }

  /// Marks a feed reconnect gap and fences every session admitted before it.
  ///
  /// The gap stays unconfirmed until the next successful feed batch proves the
  /// stream resumed, so no status query claims delivery while it is open.
  pub(crate) fn begin_cdc_gap(&self, ts: Tso) {
    self
      .cluster
      .revoke_gap_floor
      .set(self.cluster.revoke_gap_floor.get().max(ts.get()));
    self.cluster.revoke_gap_open.set(true);
    self.revoke_all_sessions_before(ts);
  }

  /// Clears the reconnect gap after the feed consumed a committed batch.
  pub(crate) fn end_cdc_gap(&self) {
    self.cluster.revoke_gap_open.set(false);
  }

  /// Whether a feed reconnect gap is currently open.
  #[inline]
  pub(crate) fn cdc_gap_open(&self) -> bool {
    self.cluster.revoke_gap_open.get()
  }

  /// Whether a continuous background CDC loop drives this core.
  #[inline]
  pub(crate) fn continuous_cdc_loop(&self) -> bool {
    self.cluster.continuous_cdc_loop.get()
  }

  /// Monotonic admission floor of one organization on this core.
  ///
  /// An admission snapshot below this floor was read before a revocation or a
  /// feed gap, so a login admitted from it must be rejected even when the
  /// revocation event raced the session registration.
  #[must_use]
  pub fn revocation_floor(&self, org_id: OrgId) -> Tso {
    let committed = self
      .cluster
      .revoke_committed_tso
      .borrow()
      .get(&org_id)
      .copied()
      .unwrap_or(Tso::ZERO);
    committed.max(Tso::new(self.cluster.revoke_gap_floor.get()))
  }

  /// Whether an admission snapshot still satisfies this core's revocation floor.
  #[must_use]
  pub fn admission_allowed(&self, org_id: OrgId, admitted: Tso) -> bool {
    admitted >= self.revocation_floor(org_id)
  }

  /// Snapshots the committed and disconnected revocation progress of one org.
  ///
  /// The snapshot is served from worker-core memory and never reads TiKV.
  #[must_use]
  pub fn revoke_status(&self, org_id: OrgId) -> RevokeStatus {
    let committed = self
      .cluster
      .revoke_committed_tso
      .borrow()
      .get(&org_id)
      .copied()
      .unwrap_or(Tso::ZERO);
    self.mark_revoke_disconnected_if_done(org_id, committed);
    let disconnected = self
      .cluster
      .revoke_disconnected_tso
      .borrow()
      .get(&org_id)
      .copied()
      .unwrap_or(Tso::ZERO);
    let pending_sessions = self.local_stale_session_cnt(org_id, committed);
    let complete =
      !self.cluster.revoke_gap_open.get() && disconnected >= committed && pending_sessions == 0;
    RevokeStatus {
      org_id,
      committed_ts: committed,
      disconnected_ts: disconnected,
      pending_sessions,
      complete,
    }
  }
}
