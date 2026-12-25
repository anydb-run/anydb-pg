//! Extension install, update and ALTER EXTENSION execution.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

#[cfg(feature = "pg_abi")]
use super::{
  context::PluginDdl,
  dispatch::try_exec_ddl,
  extension::{
    BuiltinExtReq, install_builtin_scope, record_installed_scope, validate_builtin_install,
  },
  routine::rollback_statement_plugin_txn,
};
use super::{
  extension::{
    persist_extension_record, record_extension_snapshot, revert_failed_plugin_ddl,
    validate_builtin_version,
  },
  extension_drop::live_extension_exists_in_txn,
  parse_util::node_list_name,
  prelude::*,
  routine::{expr_unquoted_text, schema_id_for_name},
};
use crate::engine::OrgId;

/// Registers every `CREATE TYPE` declared by a native extension script and returns its names.
///
/// Every registration is queued on the statement transaction delta, so a later
/// failure of the same native install undoes it before it can leak a
/// script-declared type.
#[cfg(feature = "pg_abi")]
pub(super) fn register_script_type_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  plugin_txn: &Rc<RefCell<PluginTxnState>>,
  stmt_li: &[String],
) -> Vec<String> {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt) else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  {
    let mut registry = engine.plugin.reg.borrow_mut();
    for ty in &type_li {
      registry.register_type_in(scope, ty.clone());
      plugin_txn
        .borrow_mut()
        .push(DbUndoOp::Registry(PluginUndoOp::RemoveType(
          ty.name.to_string(),
        )));
    }
    engine.plugin.host.bump_epoch();
  }
  type_li.into_iter().map(|ty| ty.name.to_string()).collect()
}

#[cfg(feature = "pg_abi")]
pub(super) struct ExtNameReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) name: &'a str,
  pub(super) schema: Option<&'a str>,
  pub(super) cascade: bool,
  pub(super) plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(super) budget: TimeoutBudget,
}

#[cfg(feature = "pg_abi")]
pub(super) async fn install_named_extension<B: KvStore + Clone + 'static>(
  req: ExtNameReq<'_, B>,
) -> PgResult<()> {
  let ExtNameReq {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    name,
    schema,
    cascade,
    plugin_txn,
    budget,
  } = req;
  let db_id = anydb_base::DatabaseId::new(auth.db_id.get());
  if engine
    .plugin
    .host
    .is_ext_installed(OrgId::new(auth.tenant_id.get()), db_id, name)
  {
    return Ok(());
  }
  let has_builtin = engine.plugin.reg.borrow().has_builtin(name);
  if has_builtin {
    let (schema_name, version_name, relocatable, comment) = {
      let reg = engine.plugin.reg.borrow();
      let manifest = reg.builtin_manifest(name);
      (
        schema
          .map(str::to_owned)
          .or_else(|| {
            manifest
              .as_ref()
              .and_then(|m| m.schema.as_deref().map(str::to_owned))
          })
          .unwrap_or_else(|| String::from("public")),
        manifest
          .as_ref()
          .map(|m| m.default_version.clone().into_owned())
          .unwrap_or_default(),
        manifest.as_ref().is_none_or(|m| m.relocatable),
        manifest.map(|m| m.comment.into_owned()).unwrap_or_default(),
      )
    };
    validate_builtin_install(
      engine,
      auth,
      txn.as_ref(),
      BuiltinExtReq {
        name,
        version: None,
        cascade,
      },
      budget,
    )
    .await?;
    let pext = PersistedExtension {
      name: name.to_owned(),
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
      txn.as_ref(),
      name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade,
      },
      &pext,
    )
    .await?;
    return Ok(());
  }
  // Autocommit has no session plugin log, so the whole native install runs
  // against a statement-scoped log that is rolled back as one unit.
  let own_txn = plugin_txn.is_none();
  let owned_txn;
  let plugin_txn = if let Some(txn) = plugin_txn {
    txn
  } else {
    owned_txn = Rc::new(RefCell::new(PluginTxnState::new(
      engine.plugin_scope(OrgId::new(auth.tenant_id.get()), db_id),
    )));
    &owned_txn
  };
  let result: PgResult<()> = async {
    let prepared = engine
      .plugin
      .host
      .prepare_control_install(name, schema, None, cascade)?;
    let pext = PersistedExtension {
      name: prepared.name.clone(),
      schema: prepared.schema.clone(),
      version: prepared.version.clone(),
      relocatable: prepared.relocatable,
      comment: prepared.comment.clone(),
      from_native_abi: true,
    };
    // Run the install script before writing the catalog row so a failing native
    // extension never shows up as installed in `SYS_META_EXT`.
    let scope = engine.plugin_scope(OrgId::new(auth.tenant_id.get()), db_id);
    let needs_script = !engine.plugin.reg.borrow().is_installed_in(scope, name);
    if needs_script {
      run_extension_script_li(
        PluginDdl {
          engine,
          auth,
          txn: Some(plugin_txn),
          budget,
        },
        txn.clone(),
        catalog,
        bridge,
        &prepared.stmt_li,
      )
      .await?;
    }
    // Register script types before persisting so a later failure rolls them
    // back through the statement transaction log.
    let type_name_li = if needs_script {
      register_script_type_li(engine, scope, plugin_txn, &prepared.stmt_li)
    } else {
      Vec::new()
    };
    persist_extension_record(engine, auth, &pext, txn.as_ref(), Some(plugin_txn), budget).await?;
    if needs_script {
      let ext = InstalledExtension {
        oid: 0,
        name: prepared.name,
        schema: prepared.schema,
        version: prepared.version,
        relocatable: prepared.relocatable,
        comment: prepared.comment,
        from_native_abi: true,
        func_name_li: Vec::new(),
        func_sig_li: Vec::new(),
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

#[cfg(feature = "pg_abi")]
pub(super) async fn run_extension_script_li<B: KvStore + Clone + 'static>(
  plugin: PluginDdl<'_, B>,
  txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_, B>>,
  stmt_li: &[String],
) -> PgResult<()> {
  for stmt in stmt_li {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    let upper = trimmed.to_ascii_uppercase();
    // `GRANT` reaches the shared DDL dispatcher; comments and session settings
    // still need a session-level executor and stay out of the script path.
    if upper.starts_with("COMMENT ") || upper.starts_with("SET ") {
      continue;
    }
    // Extension scripts run inside the creating statement's transaction, so
    // they keep the in-transaction index build path.
    let _ = Box::pin(try_exec_ddl(
      plugin,
      txn.clone(),
      catalog,
      (bridge, None),
      trimmed,
      true,
    ))
    .await?;
  }
  Ok(())
}

pub(super) struct ExtAlterReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a AlterExtensionDef,
  pub(super) sql: &'a str,
  pub(super) plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(super) budget: TimeoutBudget,
}

/// Resolves the installation record owned by this database.
///
/// `SYS_META_EXT` is shared by every node, so a database that never created the
/// extension locally still observes it through a live catalog scan. The found
/// row is cached in `plugin_host` so the later persist step moves the existing
/// object instead of allocating a second one.
pub(super) async fn db_extension_record<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  txn: Option<&SharedTxn<B>>,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<PersistedExtension>> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  if let Some(record) = engine.plugin.host.ext_record_of(org_id, db_id, name) {
    return Ok(Some(record));
  }
  if !live_extension_exists_in_txn(engine, txn, org_id, db_id, name, budget).await? {
    return Ok(None);
  }
  let Some((schema_id, object_id, record)) =
    catalog_store::live_extension_record(&engine.catalog.kv, org_id, db_id, name, budget)
      .await
      .map_err(store_diag)?
  else {
    return Ok(None);
  };
  engine
    .plugin
    .host
    .record_ext_meta(org_id, db_id, &record.name, schema_id, object_id)?;
  engine
    .plugin
    .host
    .record_ext_record(org_id, db_id, &record)?;
  Ok(Some(record))
}

pub(super) fn extension_missing(name: &str) -> PgDiag {
  PgDiag::new(
    SQLSTATE_UNDEFINED_OBJECT,
    format!("extension \"{name}\" does not exist"),
  )
}

pub(super) async fn exec_alter_extension<B: KvStore + Clone + 'static>(
  args: ExtAlterReq<'_, B>,
) -> PgResult<()> {
  let ExtAlterReq {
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
  match &def.action {
    AlterExtensionAction::SetSchema(schema_list) => {
      let new_schema = node_list_name(arena, *schema_list)?;
      // Validate the target schema before mutating either storage or memory.
      let _ = schema_id_for_name(engine, auth, &new_schema)?;
      let existing = db_extension_record(engine, auth, txn.as_ref(), &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      let scope = engine.plugin_scope(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      );
      let owned_txn;
      let active_txn = if let Some(state_rc) = plugin_txn {
        state_rc
      } else {
        owned_txn = Rc::new(RefCell::new(PluginTxnState::new(scope)));
        &owned_txn
      };
      let mark = active_txn.borrow().savepoint();
      let res: PgResult<()> = async {
        let pext = PersistedExtension {
          name: existing.name,
          schema: new_schema.clone(),
          version: existing.version,
          relocatable: existing.relocatable,
          comment: existing.comment,
          from_native_abi: existing.from_native_abi,
        };
        persist_extension_record(engine, auth, &pext, txn.as_ref(), Some(active_txn), budget)
          .await?;
        if engine.plugin.reg.borrow().is_installed_in(scope, &name) {
          record_extension_snapshot(engine, scope, Some(active_txn), &name);
          engine
            .plugin
            .reg
            .borrow_mut()
            .rename_extension_schema_in(scope, &name, &new_schema)
            .map_err(super::extension::plugin_err_diag)?;
        }
        Ok(())
      }
      .await;
      if res.is_err() {
        revert_failed_plugin_ddl(
          engine,
          scope,
          Some(active_txn),
          Some(mark),
          Vec::new(),
          budget,
        )
        .await;
      }
      return res;
    }
    AlterExtensionAction::Update(ver_expr) => {
      let target_ver = expr_unquoted_text(arena, *ver_expr, sql);
      let existing = db_extension_record(engine, auth, txn.as_ref(), &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      let org_id = OrgId::new(auth.tenant_id.get());
      let db_id = DatabaseId::new(auth.db_id.get());
      let scope = engine.plugin_scope(org_id, db_id);
      let owned_txn;
      let active_txn = if let Some(state_rc) = plugin_txn {
        state_rc
      } else {
        owned_txn = Rc::new(RefCell::new(PluginTxnState::new(scope)));
        &owned_txn
      };
      let mark = active_txn.borrow().savepoint();
      let res: PgResult<()> = async {
        #[cfg(feature = "pg_abi")]
        if existing.from_native_abi {
          let (dest, stmt_li) = engine.plugin.host.prepare_control_update(
            &name,
            &existing.version,
            target_ver.as_deref(),
            &existing.schema,
          )?;
          run_extension_script_li(
            PluginDdl {
              engine,
              auth,
              txn: Some(active_txn),
              budget,
            },
            txn.clone(),
            catalog,
            bridge,
            &stmt_li,
          )
          .await?;
          let pext = PersistedExtension {
            name: existing.name.clone(),
            schema: existing.schema.clone(),
            version: dest.clone(),
            relocatable: existing.relocatable,
            comment: existing.comment.clone(),
            from_native_abi: existing.from_native_abi,
          };
          persist_extension_record(engine, auth, &pext, txn.as_ref(), Some(active_txn), budget)
            .await?;
          if engine.plugin.reg.borrow().is_installed_in(scope, &name) {
            record_extension_snapshot(engine, scope, Some(active_txn), &name);
            engine
              .plugin
              .reg
              .borrow_mut()
              .update_extension_version_in(scope, &name, &dest)
              .map_err(super::extension::plugin_err_diag)?;
          }
          return Ok(());
        }
        #[cfg(not(feature = "pg_abi"))]
        let _ = (catalog, bridge);
        if let Some(dest) = target_ver {
          validate_builtin_version(engine, &name, &dest)?;
          let pext = PersistedExtension {
            name: existing.name.clone(),
            schema: existing.schema.clone(),
            version: dest.clone(),
            relocatable: existing.relocatable,
            comment: existing.comment.clone(),
            from_native_abi: existing.from_native_abi,
          };
          persist_extension_record(engine, auth, &pext, txn.as_ref(), Some(active_txn), budget)
            .await?;
          if engine.plugin.reg.borrow().is_installed_in(scope, &name) {
            record_extension_snapshot(engine, scope, Some(active_txn), &name);
            engine
              .plugin
              .reg
              .borrow_mut()
              .update_extension_version_in(scope, &name, &dest)
              .map_err(super::extension::plugin_err_diag)?;
          }
        }
        Ok(())
      }
      .await;
      if res.is_err() {
        revert_failed_plugin_ddl(
          engine,
          scope,
          Some(active_txn),
          Some(mark),
          Vec::new(),
          budget,
        )
        .await;
      }
      return res;
    }
    AlterExtensionAction::Generic => {}
  }
  Ok(())
}
