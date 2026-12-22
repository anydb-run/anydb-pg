//! Row-security policy registry.

use anydb_spi_kv::KvStore;

use super::*;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Stores one row-security policy, replacing any previous entry with the same `id`.
  pub fn store_policy(&self, table_id: u64, policy: RlsPolicy) {
    let mut map = self.policy_map.borrow_mut();
    let entry = map.entry(table_id).or_default();
    entry.retain(|existing| existing.id != policy.id);
    entry.push(policy);
  }

  /// Looks up the persisted policy id for `(table_id, name)`.
  pub(crate) fn policy_id_of(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow()
      .get(&(table_id, name.to_ascii_lowercase()))
      .copied()
  }

  /// Records the persisted policy id for `(table_id, name)`.
  pub(crate) fn record_policy_id(&self, table_id: u64, name: &str, policy_id: u64) {
    self
      .policy_id_map
      .borrow_mut()
      .insert((table_id, name.to_ascii_lowercase()), policy_id);
  }

  /// Removes and returns the persisted policy id for `(table_id, name)`.
  pub(crate) fn take_policy_id(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow_mut()
      .remove(&(table_id, name.to_ascii_lowercase()))
  }

  /// Lists every persisted policy id owned by `table_id` without mutating state.
  pub(crate) fn policy_id_li_for_table(&self, table_id: u64) -> Vec<u64> {
    self
      .policy_id_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == table_id)
      .map(|(_, pid)| *pid)
      .collect()
  }

  /// Removes and returns every persisted policy id owned by `table_id`.
  pub(crate) fn take_table_policy_id_li(&self, table_id: u64) -> Vec<u64> {
    let mut id_li = Vec::new();
    let mut map = self.policy_id_map.borrow_mut();
    map.retain(|(tid, _), pid| {
      if *tid == table_id {
        id_li.push(*pid);
        false
      } else {
        true
      }
    });
    id_li
  }

  /// Returns every `(policy_id, RlsPolicy)` currently stored for `table_id`.
  pub(crate) fn policy_li_for_table(&self, table_id: u64) -> Vec<RlsPolicy> {
    self
      .policy_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default()
  }

  /// Compiles the policies of one table and returns the visible plan.
  ///
  /// # Errors
  ///
  /// Returns the policy-combination failure.
  pub fn rls_plan(&self, table_id: u64, role_id: RoleId, cmd: RlsCmd) -> Result<RlsPlan, String> {
    let map = self.policy_map.borrow();
    let policy_li = map.get(&table_id).map(Vec::as_slice).unwrap_or(&[]);
    let req = RlsRequest::new(table_id, role_id, cmd, policy_li);
    RlsPlanner::compile(&req).map_err(|err| err.to_string())
  }

  /// Evaluates the policies of one table against a predicate assignment.
  ///
  /// # Errors
  ///
  /// Returns the compile or evaluation failure.
  pub fn rls_visible(
    &self,
    table_id: u64,
    role_id: RoleId,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Result<bool, String> {
    let plan = self.rls_plan(table_id, role_id, cmd)?;
    let mut row = RlsRow::new();
    for (name, value) in pred_li {
      row.set(*name, *value);
    }
    plan.visible(&row).map_err(|err| err.to_string())
  }

  /// Removes all RLS policies on `table_id` (or one matching policy identifier).
  pub fn drop_policy(&self, table_id: u64, id: Option<u64>) {
    let mut map = self.policy_map.borrow_mut();
    match id {
      None => {
        map.remove(&table_id);
      }
      Some(policy_id) => {
        if let Some(entry) = map.get_mut(&table_id) {
          entry.retain(|p| p.id != policy_id);
        }
      }
    }
  }
}
