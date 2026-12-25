//! Extension drop ordering and scope teardown.

use anydb_base::DatabaseId;
use anydb_plugin_core::LocalPluginCallCtx;
use anydb_spi_kv::KvStore;

use super::prelude::*;

/// Collects the extension drop order (dependents first) for `key`.
pub(super) fn collect_extension_drop_li(
  registry: &PluginRegistry,
  scope: PluginScope,
  key: &str,
  out: &mut Vec<String>,
) {
  let dependent_li: Vec<String> = registry
    .installed_li_in(scope)
    .into_iter()
    .filter(|ext| {
      ext.name != key
        && ext
          .require_li
          .iter()
          .any(|req| normalize_ext_name(req) == key)
    })
    .map(|ext| ext.name)
    .collect();
  for dependent in dependent_li {
    collect_extension_drop_li(registry, scope, &dependent, out);
  }
  if !out.iter().any(|item| item == key) {
    out.push(key.to_owned());
  }
}

/// Returns the persisted record of `name`, falling back to the registry view.
pub(super) fn persisted_ext_record<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
) -> Option<PersistedExtension> {
  let org_id = OrgId::new(auth.tenant_id.get());
  if let Some(record) =
    engine
      .plugin
      .host
      .ext_record_of(org_id, DatabaseId::new(auth.db_id.get()), name)
  {
    return Some(record);
  }
  engine
    .plugin
    .reg
    .borrow()
    .installed_in(
      engine.plugin_scope(org_id, DatabaseId::new(auth.db_id.get())),
      name,
    )
    .map(|ext| PersistedExtension {
      name: ext.name.clone(),
      schema: ext.schema.clone(),
      version: ext.version.clone(),
      relocatable: ext.relocatable,
      comment: ext.comment.clone(),
      from_native_abi: ext.from_native_abi,
    })
}

/// Drops one extension from the in-memory views and its catalog row.
///
/// Inside an explicit transaction the registry snapshot and the previous
/// `SYS_META_EXT` record are pushed to the undo log so `ROLLBACK` restores
/// both built-in and native ABI objects.
pub(super) async fn drop_extension_scope<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  name: &str,
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let scope = engine.plugin_scope(org_id, DatabaseId::new(auth.db_id.get()));
  let mut order_li = Vec::new();
  {
    let registry = engine.plugin.reg.borrow();
    if registry.is_installed_in(scope, name) {
      collect_extension_drop_li(&registry, scope, &normalize_ext_name(name), &mut order_li);
    }
  }
  if order_li.is_empty() {
    order_li.push(normalize_ext_name(name));
  }
  type ExtPrevRecord = Option<(SchemaId, u64, PersistedExtension)>;
  let prev_li: Vec<(String, ExtPrevRecord)> = order_li
    .iter()
    .map(|key| {
      let prev = engine
        .plugin
        .host
        .ext_meta_of(org_id, DatabaseId::new(auth.db_id.get()), key)
        .and_then(|(schema_id, object_id)| {
          persisted_ext_record(engine, auth, key).map(|record| (schema_id, object_id, record))
        });
      (key.clone(), prev)
    })
    .collect();
  let mut host = LocalPluginCallCtx::default().with_scope(scope);
  let mark = plugin_txn.map(|state_rc| state_rc.borrow().savepoint());
  let mut local_ops = Vec::new();
  {
    let mut delta = PluginDelta::new(scope);
    engine
      .plugin
      .reg
      .borrow_mut()
      .drop_extension_recorded(name, true, cascade, Some(&mut host), &mut delta)
      .map_err(super::extension::plugin_err_diag)?;
    match plugin_txn {
      Some(state_rc) => {
        let mut state = state_rc.borrow_mut();
        for op in delta.into_op_li() {
          state.push(DbUndoOp::Registry(op));
        }
      }
      None => {
        for op in delta.into_op_li() {
          local_ops.push(DbUndoOp::Registry(op));
        }
      }
    }
  }
  for (key, prev) in prev_li {
    if let Some((schema_id, object_id, _)) = &prev
      && let Err(err) = catalog_store::delete_ext_row(
        &engine.catalog.kv,
        org_id,
        DatabaseId::new(auth.db_id.get()),
        *schema_id,
        *object_id,
        budget,
      )
      .await
    {
      super::extension::revert_failed_plugin_ddl(
        engine, scope, plugin_txn, mark, local_ops, budget,
      )
      .await;
      return Err(store_diag(err));
    }
    let undo_ext = DbUndoOp::Ext {
      scope,
      name: key.clone(),
      prev,
      next: None,
    };
    match plugin_txn {
      Some(state_rc) => state_rc.borrow_mut().push(undo_ext),
      None => local_ops.push(undo_ext),
    }
    let _ = engine
      .plugin
      .host
      .take_ext_meta(org_id, DatabaseId::new(auth.db_id.get()), &key);
    let _ = engine
      .plugin
      .host
      .take_ext_record(org_id, DatabaseId::new(auth.db_id.get()), &key);
  }
  if plugin_txn.is_none() {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
  }
  Ok(())
}
