//! Database scope generation tracking, GUC sync and scope teardown.

use anydb_base::{DatabaseId, OrgId, SchemaId};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::AbiScope;
#[cfg(feature = "pg_abi")]
use anydb_pg_err::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_proto::{PgResult, pg_error};
#[cfg(feature = "uuid_ossp")]
use anydb_plugin::{clear_uuid_v1_db, clear_uuid_v1_scope};
use anydb_plugin_core::{
  InstallExtOpt, InstalledExtension, PluginRegistry, PluginUndoOp, normalize_ext_name,
};
use anydb_spi_plugin::PluginScope;
use anydb_spi_type::TenantId;

use super::{EmbedDbState, EmbedPluginHost, PersistedCFunc, PersistedExtension};
use crate::plugin_txn::CFuncLoadReq;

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

  /// Validates that `org_id` maps to a non-zero tenant identifier.
  #[inline]
  pub(crate) fn checked_tenant_id(org_id: OrgId) -> PgResult<TenantId> {
    TenantId::new(org_id.get()).ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "tenant_id must be non-zero for plugin scope",
      )
    })
  }

  /// Builds the [`PluginScope`] carrying the current generation of `(org_id, db_id)`,
  /// returning `None` when `org_id` is invalid zero.
  #[inline]
  pub(crate) fn try_scope_of(&self, org_id: OrgId, db_id: DatabaseId) -> Option<PluginScope> {
    let tenant_id = TenantId::new(org_id.get())?;
    Some(PluginScope::with_gen(
      tenant_id,
      db_id,
      self.db_gen(org_id, db_id),
    ))
  }

  /// Builds the [`PluginScope`] carrying the current generation of `(org_id, db_id)`.
  #[inline]
  pub(crate) fn checked_scope_of(&self, org_id: OrgId, db_id: DatabaseId) -> PgResult<PluginScope> {
    let tenant_id = Self::checked_tenant_id(org_id)?;
    Ok(PluginScope::with_gen(
      tenant_id,
      db_id,
      self.db_gen(org_id, db_id),
    ))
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
    self.bump_epoch();
  }

  /// Releases all generations of `(org_id, db_id)` across `state_map`,
  /// `PluginRegistry`, `PgAbiHost` and built-in per-scope state.
  fn clear_db_scope_all(&self, org_id: OrgId, db_id: DatabaseId, registry: &mut PluginRegistry) {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return;
    };
    let target = PluginScope::new(tenant_id, db_id);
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
        registry.remove_func_in(scope, &cf.name, &cf.arg_ty_li, false);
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
    let _ = registry.remove_db_scope_li(tenant_id, db_id);
    #[cfg(feature = "pg_abi")]
    {
      self.abi.borrow_mut().unload_db(tenant_id, db_id);
    }
    #[cfg(feature = "uuid_ossp")]
    clear_uuid_v1_db(tenant_id, db_id);
    self.bump_epoch();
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
    let Some(scope) = self.try_scope_of(org_id, db_id) else {
      return;
    };
    self.state_map.borrow_mut().remove(&scope);
    for (_, _, cf) in c_li {
      registry.remove_func_in(scope, &cf.name, &cf.arg_ty_li, false);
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

  /// Reconciles persisted extensions and C functions of one database.
  ///
  /// Only the named scope is replaced, so a reload of one database never drops
  /// an extension installed under a sibling database or org. A failure
  /// clears every runtime record and registration of the scope so the caller
  /// can reload instead of observing a half-registered database.
  pub fn restore_db_ext_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ext_li: &[(SchemaId, u64, PersistedExtension)],
    c_li: &[(SchemaId, u64, PersistedCFunc)],
    registry: &mut PluginRegistry,
  ) -> PgResult<()> {
    let result = self.restore_db_ext_li_inner(org_id, db_id, ext_li, c_li, registry);
    if result.is_err() {
      self.reset_db_ext_scope(org_id, db_id, ext_li, c_li, registry);
    }
    self.bump_epoch();
    result
  }

  /// Applies the persisted extension and C-function snapshot of one scope.
  fn restore_db_ext_li_inner(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ext_li: &[(SchemaId, u64, PersistedExtension)],
    c_li: &[(SchemaId, u64, PersistedCFunc)],
    registry: &mut PluginRegistry,
  ) -> PgResult<()> {
    let scope = self.checked_scope_of(org_id, db_id)?;
    let mut fresh = EmbedDbState::default();
    for (schema_id, object_id, ext) in ext_li {
      let key = normalize_ext_name(&ext.name);
      fresh
        .ext_meta_map
        .insert(key.clone(), (*schema_id, *object_id));
      fresh.ext_map.insert(key, ext.clone());
    }
    if let Some(previous) = self.state_map.borrow_mut().remove(&scope) {
      // A reload is the only path that observes a remote `DROP FUNCTION`; a
      // still-live row keeps its handler until the scope re-applies it.
      for cf in &previous.c_func_li {
        let live = c_li.iter().any(|(_, _, new)| {
          new.name.eq_ignore_ascii_case(cf.name.as_str()) && new.arg_ty_li == cf.arg_ty_li
        });
        if !live {
          registry.remove_func_in(scope, &cf.name, &cf.arg_ty_li, false);
        }
      }
      let undo_li: Vec<_> = previous
        .ext_meta_map
        .into_keys()
        .filter(|name| !fresh.ext_meta_map.contains_key(name))
        .map(PluginUndoOp::RemoveInstalled)
        .collect();
      registry.apply_undo_li_in(scope, undo_li);
    }
    for (_, _, ext) in ext_li {
      let key = normalize_ext_name(&ext.name);
      if ext.from_native_abi {
        if let Some(existing) = registry.installed_in(scope, &key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          registry.apply_undo_li_in(scope, vec![PluginUndoOp::RemoveInstalled(key.clone())]);
        }
        if !registry.is_installed_in(scope, &key) {
          registry
            .record_installed_in(
              scope,
              InstalledExtension {
                oid: 0,
                name: key,
                schema: ext.schema.clone(),
                version: ext.version.clone(),
                relocatable: ext.relocatable,
                comment: ext.comment.clone(),
                from_native_abi: true,
                func_name_li: Vec::new(),
                func_sig_li: Vec::new(),
                type_name_li: Vec::new(),
                op_def_li: Vec::new(),
                guc_name_li: Vec::new(),
                index_am_li: Vec::new(),
                require_li: Vec::new(),
              },
            )
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      } else if registry.has_builtin(&ext.name) {
        if let Some(existing) = registry.installed_in(scope, &key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          registry.apply_undo_li_in(scope, vec![PluginUndoOp::RemoveInstalled(key.clone())]);
        }
        if !registry.is_installed_in(scope, &key) {
          registry
            .install_builtin_in(
              scope,
              &ext.name,
              InstallExtOpt {
                schema: Some(&ext.schema),
                version: Some(&ext.version),
                if_not_exists: true,
                cascade: true,
              },
              None,
            )
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
    }
    for (schema_id, object_id, cf) in c_li {
      fresh
        .c_func_meta_map
        .insert(cf.name.to_ascii_lowercase(), (*schema_id, *object_id));
    }
    if !fresh.is_empty() {
      self.state_map.borrow_mut().insert(scope, fresh);
    }
    for (_, _, cf) in c_li {
      self.load_c_func(
        CFuncLoadReq {
          sql_name: cf.name.clone(),
          module_path: cf.module_path.clone(),
          link_symbol: cf.symbol.clone(),
          arg_ty_li: cf.arg_ty_li.clone(),
          ret_ty: cf.ret_ty,
          strict: cf.strict,
          returns_set: cf.returns_set,
          volatility: cf.volatility,
          db_scope: scope,
          #[cfg(feature = "pg_abi")]
          scope: AbiScope::with_gen(scope.tenant_id, db_id, scope.db_gen),
        },
        registry,
        true,
      )?;
    }
    Ok(())
  }
}
