//! CREATE EXTENSION orchestration.

use anydb_base::DatabaseId;
use anydb_catalog::CatalogNameKind;
use anydb_plugin_core::LocalPluginCallCtx;
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginErr;

#[cfg(feature = "pg_abi")]
use super::extension_install::{
  ExtNameReq, install_named_extension, register_script_type_li, run_extension_script_li,
};
#[cfg(feature = "pg_abi")]
use super::routine::rollback_statement_plugin_txn;
use super::{
  context::PluginDdl,
  parse_util::node_list_name,
  prelude::*,
  routine::{expr_unquoted_text, schema_id_for_name},
};
use crate::plugin_txn::revert_plugin_undo;

/// Installs one built-in extension and commits its catalog row atomically.
///
/// The in-memory install is recorded in the transaction delta (or a local
/// delta for implicit statements). If writing `SYS_META_EXT` fails, the
/// recorded install is rolled back so no extension object or row leaks.
pub(super) fn plugin_err_diag(err: anydb_spi_plugin::PluginErr) -> Box<PgDiag> {
  match err {
    PluginErr::Diag(diag) => pg_error(diag.sqlstate, diag.msg.as_ref()),
    PluginErr::Aborted => pg_error("57014", err.to_string()),
    other => pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string()),
  }
}

pub(super) async fn install_builtin_scope<B: KvStore + Clone + 'static>(
  plugin: PluginDdl<'_, B>,
  name: &str,
  opt: InstallExtOpt<'_>,
  pext: &PersistedExtension,
) -> PgResult<()> {
  let PluginDdl {
    engine,
    auth,
    txn: plugin_txn,
    budget,
  } = plugin;
  let org_id = OrgId::new(auth.tenant_id.get());
  let scope = engine.plugin_scope(org_id, DatabaseId::new(auth.db_id.get()));
  let mut local_delta = PluginDelta::new(scope);
  let mark = plugin_txn.map(|state| state.borrow().savepoint());
  let mut host = LocalPluginCallCtx::default().with_scope(scope);
  {
    let mut registry = engine.plugin.reg.borrow_mut();
    if !registry.is_installed_in(scope, name) {
      match plugin_txn {
        Some(state_rc) => {
          let mut delta = PluginDelta::new(scope);
          registry
            .install_builtin_recorded(name, opt, Some(&mut host), &mut delta)
            .map_err(plugin_err_diag)?;
          engine.plugin.host.bump_epoch();
          let mut state = state_rc.borrow_mut();
          for op in delta.into_op_li() {
            state.push(DbUndoOp::Registry(op));
          }
        }
        None => {
          registry
            .install_builtin_recorded(name, opt, Some(&mut host), &mut local_delta)
            .map_err(plugin_err_diag)?;
          engine.plugin.host.bump_epoch();
        }
      }
    }
  }
  if let Err(err) = persist_extension_record(engine, auth, pext, plugin_txn, budget).await {
    let local_ops = local_delta
      .take_all()
      .into_iter()
      .map(DbUndoOp::Registry)
      .collect();
    revert_failed_plugin_ddl(engine, scope, plugin_txn, mark, local_ops, budget).await;
    return Err(err);
  }
  Ok(())
}

/// Reverts in-memory registry and host delta entries when persistent catalog I/O fails.
pub(super) async fn revert_failed_plugin_ddl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  mark: Option<usize>,
  local_ops: Vec<DbUndoOp>,
  budget: TimeoutBudget,
) {
  let undo_li = match plugin_txn {
    Some(state_rc) => state_rc.borrow_mut().rollback_to(mark.unwrap_or(0)),
    None => local_ops,
  };
  if !undo_li.is_empty() {
    let _ = revert_plugin_undo(engine, scope, undo_li, budget).await;
  }
  engine.plugin.host.bump_epoch();
}

/// Validates that `requested` matches the built-in manifest's default version.
pub(super) fn validate_builtin_version<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  name: &str,
  requested: &str,
) -> PgResult<()> {
  let reg = engine.plugin.reg.borrow();
  let Some(manifest) = reg.builtin_manifest(name) else {
    return Err(pg_error(
      "22000",
      format!("extension \"{name}\" has no update script for version \"{requested}\""),
    ));
  };
  if requested != manifest.default_version.as_ref() {
    return Err(pg_error(
      "22000",
      format!("extension \"{name}\" has no installation script for version \"{requested}\""),
    ));
  }
  Ok(())
}

/// Queues the pre-ALTER extension snapshot so a rollback restores it.
pub(super) fn record_extension_snapshot<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
) {
  let Some(state_rc) = plugin_txn else {
    return;
  };
  let snapshot = engine
    .plugin
    .reg
    .borrow()
    .installed_snapshot_in(scope, name);
  if let Some(snapshot) = snapshot {
    state_rc
      .borrow_mut()
      .push(DbUndoOp::Registry(PluginUndoOp::RestoreInstalled(
        Box::new(snapshot),
      )));
  }
}

/// Records one native ABI extension and queues its unload on rollback.
#[cfg(feature = "pg_abi")]
pub(super) fn record_installed_scope<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  ext: InstalledExtension,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = anydb_base::DatabaseId::new(auth.db_id.get());
  let scope = engine.plugin_scope(org_id, db_id);
  let key = normalize_ext_name(&ext.name);
  engine
    .plugin
    .reg
    .borrow_mut()
    .record_installed_in(scope, ext)
    .map_err(plugin_err_diag)?;
  engine.plugin.host.bump_epoch();
  if let Some(state_rc) = plugin_txn {
    state_rc
      .borrow_mut()
      .push(DbUndoOp::Registry(PluginUndoOp::RemoveInstalled(key)));
  }
  Ok(())
}

/// Records one C-function locator and queues its previous value on rollback.
pub(super) fn record_c_func_meta_scope<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
  schema_id: SchemaId,
  object_id: u64,
) {
  let org_id = OrgId::new(auth.tenant_id.get());
  if let Some(state_rc) = plugin_txn {
    let scope = engine.plugin_scope(org_id, DatabaseId::new(auth.db_id.get()));
    let prev = engine
      .plugin
      .host
      .c_func_meta_of(org_id, DatabaseId::new(auth.db_id.get()), name);
    state_rc.borrow_mut().push(DbUndoOp::CFuncMeta {
      scope,
      name: name.to_ascii_lowercase(),
      prev,
      next: Some((schema_id, object_id)),
    });
  }
  engine.plugin.host.record_c_func_meta(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    name,
    schema_id,
    object_id,
  );
}

/// Commits one extension record before any in-memory registry mutation.
///
/// When the extension moved to another schema, the updated row is written in
/// the same `move_meta_object` transaction instead of a read + move pair.
pub(super) async fn persist_extension_record<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  ext: &PersistedExtension,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let schema_id = schema_id_for_name(engine, auth, &ext.schema)?;
  let existing =
    engine
      .plugin
      .host
      .ext_meta_of(org_id, DatabaseId::new(auth.db_id.get()), &ext.name);
  let object_id = match existing {
    Some((_, object_id)) => object_id,
    None => u64::from(
      engine
        .alloc_oid(org_id, DatabaseId::new(auth.db_id.get()), budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  if let Some(state_rc) = plugin_txn {
    let prev = existing.and_then(|(prev_schema, prev_object)| {
      engine
        .plugin
        .host
        .ext_record_of(org_id, DatabaseId::new(auth.db_id.get()), &ext.name)
        .map(|record| (prev_schema, prev_object, record))
    });
    state_rc.borrow_mut().push(DbUndoOp::Ext {
      scope: engine.plugin_scope(org_id, DatabaseId::new(auth.db_id.get())),
      name: normalize_ext_name(&ext.name),
      prev,
      next: Some((schema_id, object_id)),
    });
  }
  let obj = catalog_store::extension_object(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    object_id,
    ext,
  );
  match existing {
    Some((old_schema, _)) if old_schema != schema_id => {
      engine
        .catalog
        .kv
        .move_db_named_meta_object(CatalogNameKind::Extension, old_schema, &obj, budget)
        .await
        .map_err(store_diag)?;
    }
    _ => {
      catalog_store::persist_extension_row(&engine.catalog.kv, &obj, budget)
        .await
        .map_err(store_diag)?;
    }
  }
  engine.plugin.host.record_ext_meta(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    &ext.name,
    schema_id,
    object_id,
  );
  engine
    .plugin
    .host
    .record_ext_record(org_id, DatabaseId::new(auth.db_id.get()), ext);
  Ok(())
}

/// Whether one database installed `name`, consulting the live catalog when
/// the per-core cache has not observed the installation yet.
///
/// The check is always scoped to `(auth.org_id, auth.db_id)`; another
/// database's installation must never satisfy a dependency of this one.
pub(super) async fn extension_installed_in_db<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let org_id = OrgId::new(auth.tenant_id.get());
  if engine
    .plugin
    .host
    .is_ext_installed(org_id, DatabaseId::new(auth.db_id.get()), name)
  {
    return Ok(true);
  }
  Ok(
    pinned(|| {
      catalog_store::live_extension_record(
        &engine.catalog.kv,
        org_id,
        DatabaseId::new(auth.db_id.get()),
        name,
        budget,
      )
    })
    .await
    .map_err(store_diag)?
    .is_some(),
  )
}

/// Validates a built-in install before any catalog row is written.
///
/// The registry checks these conditions again while installing; checking first
/// keeps a bad `VERSION` or a missing `requires` dependency from leaving a
/// dangling `SYS_META_EXT` row.
pub(super) async fn validate_builtin_install<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  version: Option<&str>,
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let manifest = engine.plugin.reg.borrow().builtin_manifest(name);
  if let Some(requested) = version
    && manifest.is_some()
  {
    validate_builtin_version(engine, name, requested)?;
  }
  if !cascade && let Some(manifest) = manifest.as_ref() {
    for dep in manifest.require_li.iter() {
      if !extension_installed_in_db(engine, auth, dep, budget).await? {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("required extension \"{dep}\" is not installed"),
        ));
      }
    }
  }
  Ok(())
}

pub(super) struct ExtCreateReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a CreateExtensionDef,
  pub(super) sql: &'a str,
  pub(super) plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_create_extension<B: KvStore + Clone + 'static>(
  args: ExtCreateReq<'_, B>,
) -> PgResult<()> {
  let ExtCreateReq {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    arena,
    def,
    sql,
    plugin_txn,
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  let schema = def
    .schema
    .map(|list| node_list_name(arena, list))
    .transpose()?;
  let version = expr_unquoted_text(arena, def.version, sql);
  if let Some(schema_name) = &schema {
    let _ = schema_id_for_name(engine, auth, schema_name)?;
  }

  let org_id = OrgId::new(auth.tenant_id.get());
  let has_builtin = engine.plugin.reg.borrow().has_builtin(&name);
  if has_builtin {
    let local_exists =
      engine
        .plugin
        .host
        .is_ext_installed(org_id, DatabaseId::new(auth.db_id.get()), &name);
    let live_exists = !local_exists
      && pinned(|| {
        catalog_store::live_extension_record(
          &engine.catalog.kv,
          org_id,
          DatabaseId::new(auth.db_id.get()),
          &name,
          budget,
        )
      })
      .await
      .map_err(store_diag)?
      .is_some();
    if local_exists || live_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42710",
        format!("extension \"{name}\" already exists"),
      ));
    }
    // Reject an invalid version or a missing dependency before the catalog row
    // exists, so a failing `CREATE EXTENSION` leaves `SYS_META_EXT` untouched.
    validate_builtin_install(engine, auth, &name, version.as_deref(), def.cascade, budget).await?;
    let (schema_name, version_name, relocatable, comment) = {
      let reg = engine.plugin.reg.borrow();
      let manifest = reg.builtin_manifest(&name);
      (
        schema
          .clone()
          .or_else(|| {
            manifest
              .as_ref()
              .and_then(|m| m.schema.as_deref().map(str::to_owned))
          })
          .unwrap_or_else(|| String::from("public")),
        version
          .clone()
          .or_else(|| manifest.as_ref().map(|m| m.default_version.to_string()))
          .unwrap_or_default(),
        manifest.as_ref().is_none_or(|m| m.relocatable),
        manifest.map(|m| m.comment.into_owned()).unwrap_or_default(),
      )
    };
    let pext = PersistedExtension {
      name: name.clone(),
      schema: schema_name,
      version: version_name,
      relocatable,
      comment,
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth,
        txn: plugin_txn,
        budget,
      },
      &name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade: def.cascade,
      },
      &pext,
    )
    .await?;
    return Ok(());
  }

  #[cfg(feature = "pg_abi")]
  {
    // Autocommit has no session plugin log, so the whole native install runs
    // against a statement-scoped log that is rolled back as one unit.
    let org_id = OrgId::new(auth.tenant_id.get());
    let db_id = anydb_base::DatabaseId::new(auth.db_id.get());
    let own_txn = plugin_txn.is_none();
    let owned_txn;
    let plugin_txn = if let Some(txn) = plugin_txn {
      txn
    } else {
      owned_txn = Rc::new(RefCell::new(PluginTxnState::new(
        engine.plugin_scope(org_id, db_id),
      )));
      &owned_txn
    };
    let result: PgResult<()> = async {
      let local_exists = engine.plugin.host.is_ext_installed(org_id, db_id, &name);
      let live_exists = !local_exists
        && pinned(|| {
          catalog_store::live_extension_record(&engine.catalog.kv, org_id, db_id, &name, budget)
        })
        .await
        .map_err(store_diag)?
        .is_some();
      if local_exists || live_exists {
        if def.if_not_exists {
          return Ok(());
        }
        return Err(pg_error(
          "42710",
          format!("extension \"{name}\" already exists"),
        ));
      }
      let prepared = engine.plugin.host.prepare_control_install(
        &name,
        schema.as_deref(),
        version.as_deref(),
        def.cascade,
      )?;
      for dep in &prepared.require_li {
        if !extension_installed_in_db(engine, auth, dep, budget).await? {
          if !def.cascade {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("required extension \"{dep}\" is not installed"),
            ));
          }
          Box::pin(install_named_extension(ExtNameReq {
            engine,
            auth,
            txn: txn.clone(),
            catalog,
            bridge,
            name: dep,
            schema: Some(prepared.schema.as_str()),
            cascade: true,
            plugin_txn: Some(plugin_txn),
            budget,
          }))
          .await?;
        }
      }
      let pext = PersistedExtension {
        name: prepared.name.clone(),
        schema: prepared.schema.clone(),
        version: prepared.version.clone(),
        relocatable: prepared.relocatable,
        comment: prepared.comment.clone(),
        from_native_abi: true,
      };
      // Run the install script first: if it fails no `SYS_META_EXT` row exists,
      // so the extension never appears installed without its objects.
      let scope = engine.plugin_scope(org_id, db_id);
      let needs_script = !engine.plugin.reg.borrow().is_installed_in(scope, &name);
      let before_func_li = needs_script.then(|| {
        engine
          .plugin
          .reg
          .borrow()
          .all_func_li_in(scope)
          .into_iter()
          .map(|f| FuncSig {
            name: f.name.to_string(),
            arg_ty_li: f.arg_ty_li.to_vec(),
            variadic: f.variadic,
          })
          .collect::<Vec<FuncSig>>()
      });
      if needs_script
        && let Err(err) = Box::pin(run_extension_script_li(
          PluginDdl {
            engine,
            auth,
            txn: Some(plugin_txn),
            budget,
          },
          txn,
          catalog,
          bridge,
          &prepared.stmt_li,
        ))
        .await
      {
        return Err(err);
      }
      // Script-declared types are registered before the catalog row so a later
      // failure can undo them through the same delta as every other object.
      let type_name_li = if needs_script {
        register_script_type_li(engine, scope, plugin_txn, &prepared.stmt_li)
      } else {
        Vec::new()
      };
      persist_extension_record(engine, auth, &pext, Some(plugin_txn), budget).await?;
      if let Some(before_func_li) = before_func_li {
        let mut new_func_li = Vec::new();
        let mut new_func_sig_li = Vec::new();
        for f in engine.plugin.reg.borrow().all_func_li_in(scope) {
          let sig = FuncSig {
            name: f.name.to_string(),
            arg_ty_li: f.arg_ty_li.to_vec(),
            variadic: f.variadic,
          };
          if before_func_li.contains(&sig) {
            continue;
          }
          if !new_func_li.iter().any(|name| name == f.name.as_ref()) {
            new_func_li.push(f.name.to_string());
          }
          new_func_sig_li.push(sig);
        }
        let ext = InstalledExtension {
          oid: 0,
          name: prepared.name,
          schema: prepared.schema,
          version: prepared.version,
          relocatable: prepared.relocatable,
          comment: prepared.comment,
          from_native_abi: true,
          func_name_li: new_func_li,
          func_sig_li: new_func_sig_li,
          type_name_li,
          op_def_li: Vec::new(),
          guc_name_li: Vec::new(),
          index_am_li: Vec::new(),
          require_li: Vec::new(),
        };
        record_installed_scope(engine, auth, ext, Some(plugin_txn))?;
      }
      Ok(())
    }
    .await;
    if result.is_err() && own_txn {
      rollback_statement_plugin_txn(engine, plugin_txn, budget).await?;
    }
    result
  }
  #[cfg(not(feature = "pg_abi"))]
  {
    let _ = (auth, txn, catalog, bridge, budget);
    Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("extension \"{name}\" is not available"),
    ))
  }
}
