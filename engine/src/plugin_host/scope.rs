//! Database scope generation tracking, GUC sync and scope teardown.

use anydb_base::{DatabaseId, OrgId, SchemaId};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::AbiScope;
#[cfg(feature = "pg_abi")]
use anydb_pg_err::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;
use anydb_pg_proto::PgResult;
#[cfg(feature = "pg_abi")]
use anydb_pg_proto::pg_error;
#[cfg(feature = "uuid_ossp")]
use anydb_plugin::{clear_uuid_v1_db, clear_uuid_v1_scope};
use anydb_plugin_core::{PluginRegistry, PluginScope, PluginUndoOp, normalize_ext_name};
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, TenantId};

use super::{EmbedPluginHost, PersistedCFunc, PersistedExtension};
use crate::static_rel::base_to_spi_sql_type;

impl EmbedPluginHost {
  /// Active database generation currently recorded for `(org_id, db_id)`.
  #[inline]
  pub(crate) fn db_gen(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .db_gen_map
      .borrow()
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Updates the active database generation tracked for `(org_id, db_id)`.
  pub(crate) fn set_db_gen(&self, org_id: OrgId, db_id: DatabaseId, db_gen: u64) {
    let mut map = self.db_gen_map.borrow_mut();
    if db_gen == 0 {
      map.remove(&(org_id, db_id));
    } else {
      map.insert((org_id, db_id), db_gen);
    }
  }

  /// Removes a trimmed database generation entry.
  pub(crate) fn clear_db_gen(&self, org_id: OrgId, db_id: DatabaseId) {
    self.db_gen_map.borrow_mut().remove(&(org_id, db_id));
  }

  /// Builds the [`PluginScope`] carrying the current generation of `(org_id, db_id)`.
  #[inline]
  pub(crate) fn scope_of(&self, org_id: OrgId, db_id: DatabaseId) -> PluginScope {
    let tenant_id = TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT);
    let spi_db_id = AnydbSpiTypeDatabaseId::new(db_id.get());
    PluginScope::with_gen(tenant_id, spi_db_id, self.db_gen(org_id, db_id))
  }

  /// Records the caller's active [`PluginScope`] for scope-less ABI GUC syncs.
  #[inline]
  pub(crate) fn set_active_scope(&self, scope: PluginScope) {
    self.active_scope.set(scope);
  }

  /// Synchronizes a GUC mutation into registered C extension variables for `scope`.
  ///
  /// Scoped registry state is owned by the caller; this only updates the
  /// extension's own C storage for `scope`.
  pub fn sync_guc_to_abi_in(&self, scope: PluginScope, name: &str, value: &str) -> PgResult<()> {
    #[cfg(feature = "pg_abi")]
    if self.native_abi_enabled() {
      // `update_guc_in` reports whether a native variable matched; a missing
      // one is not an error because the GUC may belong to a Rust-only plugin.
      let _matched = self
        .abi
        .borrow()
        .update_guc_in(scope, name, value)
        .map_err(|err| pg_error(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, err.to_string()))?;
    }
    #[cfg(not(feature = "pg_abi"))]
    let _ = (scope, name, value);
    Ok(())
  }

  /// Synchronizes a GUC mutation into registered C extension variables for the active scope.
  pub fn sync_guc_to_abi(&self, name: &str, value: &str) -> PgResult<()> {
    #[cfg(feature = "pg_abi")]
    let scope = AbiScope::current().map_or_else(|| self.active_scope.get(), |active| active.plugin);
    #[cfg(not(feature = "pg_abi"))]
    let scope = self.active_scope.get();
    self.sync_guc_to_abi_in(scope, name, value)
  }

  /// Drops every extension and C-function state owned by one database.
  ///
  /// Every database view is an independent installation owner, so dropping one
  /// database always releases its own runtime entries even when another
  /// database still has the same extension installed.
  pub(crate) fn drop_db_state(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    registry: &mut PluginRegistry,
  ) {
    self.clear_db_scope_all(org_id, db_id, registry);
  }

  /// Clears every extension and C-function record cached for one database.
  ///
  /// Eviction cannot await catalog cleanup, so the registry work here is
  /// expressed as infallible undo operations.
  pub(crate) fn clear_db_ext_scope(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    registry: &mut PluginRegistry,
  ) {
    self.clear_db_scope_all(org_id, db_id, registry);
  }

  /// Releases registry, C-ABI and built-in runtime state for `scope` when no
  /// installed extension or registered function remains in that scope.
  pub(crate) fn unload_scope_if_idle(&self, scope: PluginScope, registry: &mut PluginRegistry) {
    if !registry.installed_li_in(scope).is_empty()
      || !registry.explicit_func_li_in(scope).is_empty()
    {
      return;
    }
    if self
      .state_map
      .borrow()
      .get(&scope)
      .is_some_and(|state| !state.ext_meta_map.is_empty())
    {
      return;
    }
    if self
      .state_map
      .borrow()
      .get(&scope)
      .is_some_and(super::EmbedDbState::is_empty)
    {
      self.state_map.borrow_mut().remove(&scope);
    }
    let _ = registry.remove_scope(scope);
    #[cfg(feature = "pg_abi")]
    {
      self.abi.borrow_mut().unload_scope(scope);
    }
    #[cfg(feature = "uuid_ossp")]
    clear_uuid_v1_scope(scope);
  }

  /// Releases all generations of `(org_id, db_id)` across `state_map`,
  /// `PluginRegistry`, `PgAbiHost` and built-in per-scope state.
  fn clear_db_scope_all(&self, org_id: OrgId, db_id: DatabaseId, registry: &mut PluginRegistry) {
    let tenant_id = TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT);
    let target = PluginScope::new(tenant_id, AnydbSpiTypeDatabaseId::new(db_id.get()));
    let removed_li: Vec<(PluginScope, super::EmbedDbState)> = {
      let mut state_map = self.state_map.borrow_mut();
      let drop_key_li: Vec<PluginScope> = state_map
        .keys()
        .copied()
        .filter(|scope| scope.same_db(target))
        .collect();
      drop_key_li
        .into_iter()
        .filter_map(|scope| state_map.remove(&scope).map(|state| (scope, state)))
        .collect()
    };
    for (scope, previous) in removed_li {
      for cf in &previous.c_func_li {
        let arg_li: Vec<_> = cf
          .arg_ty_li
          .iter()
          .copied()
          .map(base_to_spi_sql_type)
          .collect();
        registry.remove_func_in(scope, &cf.name, &arg_li, false);
      }
      let undo_li: Vec<_> = previous
        .ext_meta_map
        .into_keys()
        .map(PluginUndoOp::RemoveInstalled)
        .collect();
      registry.apply_undo_li_in(scope, undo_li);
      let _ = registry.remove_scope(scope);
    }
    // Remove registry scopes before unloading C-ABI libraries so dropped
    // `PluginFuncDef` closures release their `Rc<PgSharedLib>` handles first.
    let spi_db_id = AnydbSpiTypeDatabaseId::new(db_id.get());
    let _ = registry.remove_db_scope_li(tenant_id, spi_db_id);
    #[cfg(feature = "pg_abi")]
    {
      self.abi.borrow_mut().unload_db(tenant_id, spi_db_id);
    }
    #[cfg(feature = "uuid_ossp")]
    clear_uuid_v1_db(tenant_id, spi_db_id);
  }

  /// Clears every runtime record a failed restore could have created for a scope.
  pub(super) fn reset_db_ext_scope(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ext_li: &[(SchemaId, u64, PersistedExtension)],
    c_li: &[(SchemaId, u64, PersistedCFunc)],
    registry: &mut PluginRegistry,
  ) {
    let scope = self.scope_of(org_id, db_id);
    self.state_map.borrow_mut().remove(&scope);
    for (_, _, cf) in c_li {
      let arg_li: Vec<_> = cf
        .arg_ty_li
        .iter()
        .copied()
        .map(base_to_spi_sql_type)
        .collect();
      registry.remove_func_in(scope, &cf.name, &arg_li, false);
    }
    let undo_li: Vec<_> = ext_li
      .iter()
      .map(|(_, _, ext)| PluginUndoOp::RemoveInstalled(normalize_ext_name(&ext.name)))
      .collect();
    registry.apply_undo_li_in(scope, undo_li);
    let _ = registry.remove_scope(scope);
    #[cfg(feature = "pg_abi")]
    {
      self.abi.borrow_mut().unload_scope(scope);
    }
    #[cfg(feature = "uuid_ossp")]
    clear_uuid_v1_scope(scope);
  }
}
