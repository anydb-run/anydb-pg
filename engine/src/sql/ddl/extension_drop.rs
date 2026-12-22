//! Extension drop ordering and scope teardown.

use anydb_kv_spi::KvStore;
use anydb_plugin_spi::LocalPluginCallCtx;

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
  if let Some(record) = engine
    .plugin
    .host
    .ext_record_of(auth.org_id, auth.db_id, name)
  {
    return Some(record);
  }
  engine
    .plugin
    .reg
    .borrow()
    .installed_in(engine.plugin_scope(auth.org_id, auth.db_id), name)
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
  let scope = engine.plugin_scope(auth.org_id, auth.db_id);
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
        .ext_meta_of(auth.org_id, auth.db_id, key)
        .and_then(|(schema_id, object_id)| {
          persisted_ext_record(engine, auth, key).map(|record| (schema_id, object_id, record))
        });
      (key.clone(), prev)
    })
    .collect();
  let mut host = LocalPluginCallCtx::new(None, None).with_scope(scope);
  match plugin_txn {
    Some(state_rc) => {
      let mut delta = PluginDelta::new(scope);
      engine
        .plugin
        .reg
        .borrow_mut()
        .drop_extension_recorded(name, true, cascade, Some(&mut host), &mut delta)
        .map_err(|err| *err)?;
      let mut state = state_rc.borrow_mut();
      for op in delta.into_op_li() {
        state.push(DbUndoOp::Registry(op));
      }
    }
    None => {
      engine
        .plugin
        .reg
        .borrow_mut()
        .drop_extension_cascade_in(scope, name, true, Some(&mut host), cascade)
        .map_err(|err| *err)?;
    }
  }
  for (key, prev) in prev_li {
    if let Some((schema_id, object_id, _)) = &prev {
      catalog_store::delete_ext_row(
        &engine.catalog.kv,
        auth.org_id,
        auth.db_id,
        *schema_id,
        *object_id,
        budget,
      )
      .await
      .map_err(store_diag)?;
    }
    if let Some(state_rc) = plugin_txn {
      state_rc.borrow_mut().push(DbUndoOp::Ext {
        scope,
        name: key.clone(),
        prev,
        next: None,
      });
    }
    let _ = engine
      .plugin
      .host
      .take_ext_meta(auth.org_id, auth.db_id, &key);
    let _ = engine
      .plugin
      .host
      .take_ext_record(auth.org_id, auth.db_id, &key);
  }
  if plugin_txn.is_none() {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
  }
  Ok(())
}
