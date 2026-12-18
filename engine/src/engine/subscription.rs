//! Inbound subscription abort registration and teardown.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Stops and removes any active inbound subscription task matching `name`.
  pub(crate) fn stop_subscription(&self, org_id: OrgId, db_id: DatabaseId, name: &str) {
    if let Some((_, source)) =
      self
        .cluster
        .sub_abort
        .borrow_mut()
        .remove(&(org_id, db_id, LocalHipStr::from(name)))
    {
      source.abort();
    }
  }

  /// Registers a fresh abort handle for a subscription, aborting any previous run.
  pub(crate) fn register_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> (u64, AbortToken) {
    let key = (org_id, db_id, LocalHipStr::from(name));
    let mut map = self.cluster.sub_abort.borrow_mut();
    if let Some((_, prev)) = map.remove(&key) {
      prev.abort();
    }
    let run_id = self.inval.next_sub_id.get().wrapping_add(1).max(1);
    self.inval.next_sub_id.set(run_id);
    let source = AbortSource::new();
    let token = source.token();
    map.insert(key, (run_id, source));
    (run_id, token)
  }

  /// Moves the abort registration when a subscription is renamed.
  pub(crate) fn rename_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.cluster.sub_abort.borrow_mut();
    if let Some(entry) = map.remove(&(org_id, db_id, LocalHipStr::from(old_name))) {
      map.insert((org_id, db_id, LocalHipStr::from(new_name)), entry);
    }
  }
  /// Aborts every running background inbound subscription of one org.
  pub(crate) fn stop_org_subscription(&self, org_id: OrgId) {
    let mut map = self.cluster.sub_abort.borrow_mut();
    let key_li: Vec<_> = map
      .keys()
      .filter(|(org, ..)| *org == org_id)
      .cloned()
      .collect();
    for key in key_li {
      if let Some((_, source)) = map.remove(&key) {
        source.abort();
      }
    }
  }

  /// Aborts every running background inbound subscription on this engine.
  pub fn stop_all_subscription(&self) {
    for (_, (_, source)) in self.cluster.sub_abort.borrow_mut().drain() {
      source.abort();
    }
  }
}

impl<B: KvClient> Drop for EngineCtx<B> {
  fn drop(&mut self) {
    self.stop_all_subscription();
  }
}
