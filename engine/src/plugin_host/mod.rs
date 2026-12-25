//! Per-core embedded plugin and native PG 19 C-ABI extension coordinator.

use core::cell::{Cell, RefCell};
use std::path::PathBuf;

use anydb_base::{DatabaseId, OrgId, SchemaId};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{
  AbiScope, CFuncSpec, ControlInstallReq, ControlUpdateReq, PgAbiHost, PreparedControlInstall,
};
use anydb_pg_err::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plugin_core::{
  AvailableExtension, InstallExtOpt, InstalledExtension, PluginRegistry, PluginSet, PluginUndoOp,
  normalize_ext_name,
};
use anydb_spi_plugin::PluginScope;
#[cfg(feature = "pg_abi")]
use anydb_spi_plugin::PluginVolatility;
use anydb_spi_type::TenantId;
use ihash::HashMap;

use crate::plugin_txn::CFuncLoadReq;

mod scope;
mod state;

pub(crate) use state::EmbedDbState;
pub use state::{PersistedCFunc, PersistedExtension};

/// Per-database active plugin generation tracked alongside `EngineCtx::inval.db_state`.
type DbGenMap = HashMap<(OrgId, DatabaseId), u64>;

/// Thread-local coordinator bridging [`PluginRegistry`] and optional `pg_abi` C-ABI loading.
pub struct EmbedPluginHost {
  #[cfg(feature = "pg_abi")]
  abi: RefCell<PgAbiHost>,
  native_abi_enabled: Cell<bool>,
  active_scope: Cell<PluginScope>,
  db_gen_map: RefCell<DbGenMap>,
  /// Per-`(org, database, generation)` runtime extension state.
  state_map: RefCell<HashMap<PluginScope, EmbedDbState>>,
  /// Monotonic per-core generation bumped on any extension or C-function change.
  epoch: Cell<u64>,
}

impl Default for EmbedPluginHost {
  fn default() -> Self {
    Self::new()
  }
}

impl EmbedPluginHost {
  /// Initializes the per-core plugin host, pinning exported C-ABI shims when `pg_abi` is enabled.
  #[must_use]
  pub fn new() -> Self {
    #[cfg(feature = "pg_abi")]
    let abi = RefCell::new(PgAbiHost::new());
    Self {
      #[cfg(feature = "pg_abi")]
      abi,
      native_abi_enabled: Cell::new(cfg!(feature = "pg_abi")),
      active_scope: Cell::new(PluginScope::default()),
      db_gen_map: RefCell::new(HashMap::default()),
      state_map: RefCell::new(HashMap::default()),
      epoch: Cell::new(0),
    }
  }

  /// Monotonic per-core generation bumped on any plugin or C-function mutation.
  #[inline]
  pub(crate) fn epoch(&self) -> u64 {
    self.epoch.get()
  }

  /// Advances the plugin generation so derived sysview snapshots invalidate.
  #[inline]
  pub(crate) fn bump_epoch(&self) {
    self.epoch.set(self.epoch.get().wrapping_add(1));
  }

  /// Applies native directory search paths and ABI toggle from `set`.
  pub fn configure_from_set(&self, set: &PluginSet) {
    self.native_abi_enabled.set(
      set.native_abi_enabled() || (cfg!(feature = "pg_abi") && !set.native_dir_li().is_empty()),
    );
    for dir in set.native_dir_li() {
      self.add_native_dir(dir.clone());
    }
  }

  /// Appends a search directory containing `.control`, `--ver.sql`, and `.so` files.
  pub fn add_native_dir(&self, dir: PathBuf) {
    #[cfg(feature = "pg_abi")]
    self.abi.borrow_mut().add_search_dir(dir);
    #[cfg(not(feature = "pg_abi"))]
    let _ = dir;
  }

  /// Whether native PG 19 C `.so` loading is active for this engine core.
  #[inline]
  pub fn native_abi_enabled(&self) -> bool {
    cfg!(feature = "pg_abi") && self.native_abi_enabled.get()
  }

  /// Resolves, loads, and registers a `LANGUAGE C` V1 function into `registry`.
  pub(crate) fn load_c_func(
    &self,
    req: CFuncLoadReq,
    registry: &mut PluginRegistry,
    record: bool,
  ) -> PgResult<()> {
    if !self.native_abi_enabled() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "native PostgreSQL C extensions require the `pg_abi` feature",
      ));
    }
    #[cfg(feature = "pg_abi")]
    {
      let volatility = match req.volatility {
        1 => PluginVolatility::Stable,
        2 => PluginVolatility::Volatile,
        _ => PluginVolatility::Immutable,
      };
      let prev_scope = registry.active_scope();
      registry.set_scope(req.db_scope);
      let loaded = self
        .abi
        .borrow_mut()
        .load_c_func(
          CFuncSpec {
            sql_name: &req.sql_name,
            mod_spec: &req.module_path,
            link_symbol: &req.link_symbol,
            arg_ty_li: req.arg_ty_li.clone(),
            ret_ty: req.ret_ty,
            strict: req.strict,
            returns_set: req.returns_set,
            volatility,
            scope: req.scope,
          },
          registry,
        )
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
      registry.set_scope(prev_scope);
      let func_def = loaded?;
      registry.register_func_in(req.db_scope, func_def);
      self.bump_epoch();

      if record {
        let persisted = PersistedCFunc {
          name: req.sql_name.to_ascii_lowercase(),
          module_path: req.module_path,
          symbol: req.link_symbol,
          arg_ty_li: req.arg_ty_li,
          ret_ty: req.ret_ty,
          returns_set: req.returns_set,
          strict: req.strict,
          volatility: req.volatility,
        };
        self
          .state_map
          .borrow_mut()
          .entry(req.db_scope)
          .or_default()
          .record_c_func(persisted);
      }
      Ok(())
    }
    #[cfg(not(feature = "pg_abi"))]
    {
      let _ = (
        req.sql_name,
        req.module_path,
        req.link_symbol,
        req.arg_ty_li,
        req.ret_ty,
        req.strict,
        req.returns_set,
        req.volatility,
        req.db_scope,
        registry,
        record,
      );
      Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "native PostgreSQL C extensions require the `pg_abi` feature",
      ))
    }
  }

  /// Projects the active scope's installed extension schemas for dependency resolution.
  #[cfg(feature = "pg_abi")]
  fn active_dep_registry(&self) -> PluginRegistry {
    let mut reg = PluginRegistry::new();
    let scope = self.active_scope.get();
    reg.set_scope(scope);
    if let Some(state) = self.state_map.borrow().get(&scope) {
      for ext in state.ext_map.values() {
        let _ = reg.record_installed(InstalledExtension {
          oid: 0,
          name: ext.name.clone(),
          schema: ext.schema.clone(),
          version: ext.version.clone(),
          relocatable: ext.relocatable,
          comment: ext.comment.clone(),
          from_native_abi: ext.from_native_abi,
          func_name_li: Vec::new(),
          func_sig_li: Vec::new(),
          type_name_li: Vec::new(),
          op_def_li: Vec::new(),
          guc_name_li: Vec::new(),
          index_am_li: Vec::new(),
          require_li: Vec::new(),
        });
      }
    }
    reg
  }

  /// Prepares installation metadata and SQL statements from a `.control` + `--ver.sql` bundle.
  #[cfg(feature = "pg_abi")]
  pub fn prepare_control_install(
    &self,
    name: &str,
    schema: Option<&str>,
    version: Option<&str>,
    cascade: bool,
  ) -> PgResult<PreparedControlInstall> {
    if !self.native_abi_enabled() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{name}\" is not available"),
      ));
    }
    let dep_reg = self.active_dep_registry();
    self
      .abi
      .borrow()
      .prepare_control_install(
        ControlInstallReq {
          name,
          schema,
          version,
          cascade,
        },
        &dep_reg,
      )
      .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))
  }

  /// Prepares upgrade script statements from a `.control` upgrade chain.
  #[cfg(feature = "pg_abi")]
  pub fn prepare_control_update(
    &self,
    name: &str,
    from_ver: &str,
    to_ver: Option<&str>,
    target_schema: &str,
  ) -> PgResult<(String, Vec<String>)> {
    if !self.native_abi_enabled() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{name}\" upgrade is not available"),
      ));
    }
    let dep_reg = self.active_dep_registry();
    self
      .abi
      .borrow()
      .prepare_control_update(
        ControlUpdateReq {
          name,
          from_ver,
          to_ver,
          schema: target_schema,
        },
        &dep_reg,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
  }

  /// Installed extensions visible inside one `(org, database)` pair.
  ///
  /// The shared registry holds one runtime entry per extension name, while
  /// `SYS_META_EXT` records which databases installed it. Filtering here keeps
  /// `pg_extension` from leaking another database's installation.
  pub fn installed_extension_li(
    &self,
    registry: &PluginRegistry,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Vec<InstalledExtension> {
    let scope = self.scope_of(org_id, db_id);
    let state_map = self.state_map.borrow();
    registry
      .installed_li_in(scope)
      .into_iter()
      .filter(|ext| {
        let key = normalize_ext_name(&ext.name);
        if state_map
          .get(&scope)
          .is_some_and(|state| state.ext_meta_map.contains_key(&key))
        {
          return true;
        }
        // Auto-installed plugins never write a catalog row, so they have no
        // owning database and stay visible everywhere.
        !state_map
          .values()
          .any(|state| state.ext_meta_map.contains_key(&key))
      })
      .map(|mut ext| {
        let key = normalize_ext_name(&ext.name);
        if let Some(record) = state_map
          .get(&scope)
          .and_then(|state| state.ext_map.get(&key))
        {
          ext.schema.clone_from(&record.schema);
          ext.version.clone_from(&record.version);
          ext.relocatable = record.relocatable;
          ext.comment.clone_from(&record.comment);
        }
        ext
      })
      .collect()
  }

  /// Records the full local installation record of one extension.
  pub(crate) fn record_ext_record(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ext: &PersistedExtension,
  ) {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .ext_map
      .insert(normalize_ext_name(&ext.name), ext.clone());
    self.bump_epoch();
  }

  /// Removes one local installation record.
  pub(crate) fn take_ext_record(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    let scope = self.scope_of(org_id, db_id);
    let mut state_map = self.state_map.borrow_mut();
    let removed = state_map
      .get_mut(&scope)
      .and_then(|state| state.ext_map.remove(&normalize_ext_name(name)));
    if state_map.get(&scope).is_some_and(EmbedDbState::is_empty) {
      state_map.remove(&scope);
    }
    if removed.is_some() {
      self.bump_epoch();
    }
    removed
  }

  /// Returns the local installation record of one extension.
  pub(crate) fn ext_record_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.ext_map.get(&normalize_ext_name(name)))
      .cloned()
  }

  /// Whether one database installed `name`.
  pub(crate) fn is_ext_installed(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    let scope = self.scope_of(org_id, db_id);
    let key = normalize_ext_name(name);
    self
      .state_map
      .borrow()
      .get(&scope)
      .is_some_and(|state| state.ext_meta_map.contains_key(&key))
  }

  /// Whether any other database still references the C function `name`.
  pub(crate) fn other_db_c_func_reference(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    let tenant_id = TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT);
    let target = PluginScope::new(tenant_id, db_id);
    let key = name.to_ascii_lowercase();
    self.state_map.borrow().iter().any(|(other, state)| {
      !other.same_db(target)
        && (state.c_func_meta_map.contains_key(&key)
          || state.c_func_li.iter().any(|cf| cf.name == key))
    })
  }

  /// Available extensions merged across built-in Rust plugins and discovered `.control` manifests.
  pub fn available_extension_li(&self, registry: &PluginRegistry) -> Vec<AvailableExtension> {
    #[cfg(feature = "pg_abi")]
    let mut out = registry.available_li();
    #[cfg(not(feature = "pg_abi"))]
    let out = registry.available_li();
    #[cfg(feature = "pg_abi")]
    if self.native_abi_enabled() {
      for ctrl in self.abi.borrow().available_control_li() {
        let cname = normalize_ext_name(&ctrl.name);
        if !out.iter().any(|existing| existing.name == cname) {
          let installed_version = registry.installed(&cname).map(|ext| ext.version.clone());
          out.push(AvailableExtension {
            name: cname,
            default_version: ctrl.default_version,
            installed_version,
            comment: ctrl.comment,
          });
        }
      }
      out.sort_by(|a, b| a.name.cmp(&b.name));
    }
    out
  }

  /// Records `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn record_ext_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .ext_meta_map
      .insert(normalize_ext_name(name), (schema_id, object_id));
    self.bump_epoch();
  }

  /// Returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn ext_meta_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.ext_meta_map.get(&normalize_ext_name(name)))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn take_ext_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = self.scope_of(org_id, db_id);
    let mut state_map = self.state_map.borrow_mut();
    let removed = state_map
      .get_mut(&scope)
      .and_then(|state| state.ext_meta_map.remove(&normalize_ext_name(name)));
    if state_map.get(&scope).is_some_and(EmbedDbState::is_empty) {
      state_map.remove(&scope);
    }
    if removed.is_some() {
      self.bump_epoch();
    }
    removed
  }

  /// Lists `(name, object_id)` of every extension installed in one schema.
  pub(crate) fn ext_li_in_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    let scope = self.scope_of(org_id, db_id);
    let state_map = self.state_map.borrow();
    state_map
      .get(&scope)
      .map(|state| {
        state
          .ext_meta_map
          .iter()
          .filter(|(_, (sid, _))| *sid == schema_id)
          .map(|(name, (_, oid))| (name.clone(), *oid))
          .collect()
      })
      .unwrap_or_default()
  }

  /// Records `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn record_c_func_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .c_func_meta_map
      .insert(name.to_ascii_lowercase(), (schema_id, object_id));
    self.bump_epoch();
  }

  /// Returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn c_func_meta_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.c_func_meta_map.get(&name.to_ascii_lowercase()))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn take_c_func_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = self.scope_of(org_id, db_id);
    let mut state_map = self.state_map.borrow_mut();
    let removed = state_map
      .get_mut(&scope)
      .and_then(|state| state.c_func_meta_map.remove(&name.to_ascii_lowercase()));
    if state_map.get(&scope).is_some_and(EmbedDbState::is_empty) {
      state_map.remove(&scope);
    }
    if removed.is_some() {
      self.bump_epoch();
    }
    removed
  }

  /// Lists `(name, object_id)` of every C function registered in one schema.
  pub(crate) fn c_func_li_in_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    let scope = self.scope_of(org_id, db_id);
    let state_map = self.state_map.borrow();
    state_map
      .get(&scope)
      .map(|state| {
        state
          .c_func_meta_map
          .iter()
          .filter(|(_, (sid, _))| *sid == schema_id)
          .map(|(name, (_, oid))| (name.clone(), *oid))
          .collect()
      })
      .unwrap_or_default()
  }

  /// Removes one loaded C function from the host records of `scope`.
  pub(crate) fn remove_c_func(&self, scope: PluginScope, name: &str) {
    let mut state_map = self.state_map.borrow_mut();
    if let Some(state) = state_map.get_mut(&scope) {
      state.remove_c_func(name);
      if state.is_empty() {
        state_map.remove(&scope);
      }
      self.bump_epoch();
    }
  }

  /// Returns one loaded C-function record of `scope`.
  pub(crate) fn c_func_record_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedCFunc> {
    let scope = self.scope_of(org_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.c_func_record(name))
  }

  /// Restores one loaded C-function record (or removes it when `prev` is `None`).
  pub(crate) fn restore_c_func_record(
    &self,
    scope: PluginScope,
    name: &str,
    prev: Option<PersistedCFunc>,
  ) {
    let mut state_map = self.state_map.borrow_mut();
    match prev {
      Some(record) => {
        state_map.entry(scope).or_default().record_c_func(record);
        self.bump_epoch();
      }
      None => {
        if let Some(state) = state_map.get_mut(&scope) {
          state.remove_c_func(name);
          if state.is_empty() {
            state_map.remove(&scope);
          }
          self.bump_epoch();
        }
      }
    }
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
    let scope = self.scope_of(org_id, db_id);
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
          scope: AbiScope::with_gen(
            TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT),
            db_id,
            scope.db_gen,
          ),
        },
        registry,
        true,
      )?;
    }
    Ok(())
  }
}
