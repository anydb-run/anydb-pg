//! Extension drop ordering, scope teardown, and transactional `SYS_META_EXT` helpers.

use anydb_base::{DatabaseId, OidMap, WireWriter};
use anydb_catalog::{CatalogNameKind, MetaKind, MetaObject, meta_name_key, meta_object_key};
use anydb_plugin_core::LocalPluginCallCtx;
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_store::LocalKeyState;

use super::prelude::*;

fn encode_c_func_meta_obj(
  key: catalog_store::MetaKey,
  cf: &PersistedCFunc,
) -> PgResult<MetaObject> {
  let mut w = WireWriter::with_capacity(48);
  w.u8(1);
  w.u8(2);
  w.raw(cf.name.as_bytes())
    .map_err(|_| internal("c_func name too long"))?;
  w.raw(cf.module_path.as_bytes())
    .map_err(|_| internal("c_func module_path too long"))?;
  w.raw(cf.symbol.as_bytes())
    .map_err(|_| internal("c_func symbol too long"))?;
  let arg_len = u32::try_from(cf.arg_ty_li.len())
    .map_err(|_| internal("c_func argument list exceeds wire limit"))?;
  w.u32(arg_len);
  for ty in &cf.arg_ty_li {
    w.u32(OidMap::oid(*ty).get());
  }
  w.u32(OidMap::oid(cf.ret_ty).get());
  w.bool(cf.returns_set);
  w.bool(cf.strict);
  w.u8(cf.volatility);
  Ok(catalog_store::meta_obj(
    key,
    &cf.name,
    u32::try_from(key.object_id).unwrap_or(0),
    w.buf,
  ))
}

/// Checks whether `name` has a live `SYS_META_EXT` extension row visible to `txn`.
pub(super) async fn live_extension_exists_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  if let Some(txn_rc) = txn {
    let name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      0,
      CatalogNameKind::Extension,
      name,
    );
    let guard = txn_rc.lock().await;
    match guard.local_key_state(&name_key) {
      LocalKeyState::Deleted => return Ok(false),
      LocalKeyState::Occupied => return Ok(true),
      LocalKeyState::Unwritten => {}
    }
  }
  Ok(
    pinned(|| {
      catalog_store::live_extension_record(&engine.catalog.kv, org_id, db_id, name, budget)
    })
    .await
    .map_err(store_diag)?
    .is_some(),
  )
}

/// Checks whether C function `name` has a live `SYS_META_EXT` object id visible to `txn`.
pub(super) async fn live_c_func_id_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  scope: (OrgId, DatabaseId, SchemaId),
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<u64>> {
  let (org_id, db_id, schema_id) = scope;
  if let Some(txn_rc) = txn {
    let name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::CFunc,
      name,
    );
    let mut guard = txn_rc.lock().await;
    match guard.local_key_state(&name_key) {
      LocalKeyState::Deleted => return Ok(None),
      LocalKeyState::Occupied => {
        let Some(raw) = guard.get(&name_key).await.map_err(store_diag)? else {
          return Ok(None);
        };
        let bytes = <[u8; 8]>::try_from(raw.as_slice()).map_err(|_| {
          internal(&format!(
            "corrupt SYS_META_EXT C function name index value for `{name}`: expected 8 bytes, got {}",
            raw.len()
          ))
        })?;
        return Ok(Some(u64::from_be_bytes(bytes)));
      }
      LocalKeyState::Unwritten => {}
    }
  }
  pinned(|| {
    catalog_store::live_c_func_id(&engine.catalog.kv, org_id, db_id, schema_id, name, budget)
  })
  .await
  .map_err(store_diag)
}

/// Stages an extension `SYS_META_EXT` upsert or cross-schema move inside `txn`.
pub(super) async fn put_extension_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  old_schema: Option<SchemaId>,
  fresh_insert: bool,
  obj: &MetaObject,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(txn_rc) = txn else {
    match old_schema {
      Some(prev) if prev != obj.schema_id => {
        engine
          .catalog
          .kv
          .move_db_named_meta_object(CatalogNameKind::Extension, prev, obj, budget)
          .await
          .map_err(store_diag)?;
      }
      _ => {
        catalog_store::persist_extension_row(&engine.catalog.kv, obj, budget)
          .await
          .map_err(store_diag)?;
      }
    }
    return Ok(());
  };
  let mut guard = txn_rc.lock().await;
  let row_bytes = obj.encode().map_err(store_diag)?;
  let mut val = [0_u8; 16];
  val[..8].copy_from_slice(&obj.schema_id.get().to_be_bytes());
  val[8..].copy_from_slice(&obj.object_id.to_be_bytes());
  let name_key = meta_name_key(
    obj.org_id.get(),
    obj.db_id.get(),
    0,
    CatalogNameKind::Extension,
    obj.name.as_str(),
  );
  if let Some(prev_schema) = old_schema.filter(|&schema| schema != obj.schema_id) {
    let old_key = meta_object_key(
      MetaKind::Extension.table_id(),
      obj.org_id.get(),
      obj.db_id.get(),
      prev_schema.get(),
      obj.object_id,
    );
    let new_key = meta_object_key(
      MetaKind::Extension.table_id(),
      obj.org_id.get(),
      obj.db_id.get(),
      obj.schema_id.get(),
      obj.object_id,
    );
    if let Some(old_raw) = guard.get(&old_key).await.map_err(store_diag)? {
      let old_meta = MetaObject::decode(&old_raw).map_err(store_diag)?;
      if old_meta.name != obj.name {
        let old_name_key = meta_name_key(
          obj.org_id.get(),
          obj.db_id.get(),
          0,
          CatalogNameKind::Extension,
          old_meta.name.as_str(),
        );
        guard.delete(&old_name_key).map_err(store_diag)?;
      }
    }
    guard.delete(&old_key).map_err(store_diag)?;
    guard.put(&new_key, &row_bytes).map_err(store_diag)?;
    guard.put(&name_key, &val).map_err(store_diag)?;
    return Ok(());
  }
  let key = meta_object_key(
    MetaKind::Extension.table_id(),
    obj.org_id.get(),
    obj.db_id.get(),
    obj.schema_id.get(),
    obj.object_id,
  );
  if let Some(old_raw) = guard.get(&key).await.map_err(store_diag)? {
    let old_meta = MetaObject::decode(&old_raw).map_err(store_diag)?;
    if old_meta.name != obj.name {
      let old_name_key = meta_name_key(
        obj.org_id.get(),
        obj.db_id.get(),
        0,
        CatalogNameKind::Extension,
        old_meta.name.as_str(),
      );
      guard.delete(&old_name_key).map_err(store_diag)?;
    }
  }
  guard.put(&key, &row_bytes).map_err(store_diag)?;
  if fresh_insert && guard.local_key_state(&name_key) == LocalKeyState::Unwritten {
    guard
      .put_with_cond(&name_key, &val, WriteCond::IfAbsent)
      .map_err(store_diag)?;
  } else {
    guard.put(&name_key, &val).map_err(store_diag)?;
  }
  Ok(())
}

/// Stages deletion of one `SYS_META_EXT` extension row and its name index inside `txn`.
pub(super) async fn delete_extension_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  id: (OrgId, DatabaseId, SchemaId, u64),
  name_hint: Option<&str>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (org_id, db_id, schema_id, object_id) = id;
  let Some(txn_rc) = txn else {
    return catalog_store::delete_ext_row(
      &engine.catalog.kv,
      org_id,
      db_id,
      schema_id,
      object_id,
      budget,
    )
    .await
    .map_err(store_diag);
  };
  let mut guard = txn_rc.lock().await;
  let key = meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    object_id,
  );
  let row_name = match guard.get(&key).await.map_err(store_diag)? {
    Some(raw) => Some(
      MetaObject::decode(&raw)
        .map_err(store_diag)?
        .name
        .to_string(),
    ),
    None => None,
  };
  if let Some(old_name) = row_name.as_deref().or(name_hint) {
    let nk = meta_name_key(
      org_id.get(),
      db_id.get(),
      0,
      CatalogNameKind::Extension,
      old_name,
    );
    if let Some(val_raw) = guard.get(&nk).await.map_err(store_diag)?
      && val_raw.len() == 16
      && val_raw[..8] == schema_id.get().to_be_bytes()
      && val_raw[8..] == object_id.to_be_bytes()
    {
      guard.delete(&nk).map_err(store_diag)?;
    }
  }
  guard.delete(&key).map_err(store_diag)?;
  Ok(())
}

/// Stages a C-function `SYS_META_EXT` row upsert inside `txn`.
pub(super) async fn put_c_func_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  key: catalog_store::MetaKey,
  cf: &PersistedCFunc,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(txn_rc) = txn else {
    return catalog_store::persist_c_func_row(&engine.catalog.kv, key, cf, budget)
      .await
      .map_err(store_diag);
  };
  let obj = encode_c_func_meta_obj(key, cf)?;
  let row_bytes = obj.encode().map_err(store_diag)?;
  let row_key = meta_object_key(
    MetaKind::Extension.table_id(),
    key.org_id.get(),
    key.db_id.get(),
    key.schema_id.get(),
    key.object_id,
  );
  let name_key = meta_name_key(
    key.org_id.get(),
    key.db_id.get(),
    key.schema_id.get(),
    CatalogNameKind::CFunc,
    &cf.name,
  );
  let mut guard = txn_rc.lock().await;
  if let Some(old_raw) = guard.get(&row_key).await.map_err(store_diag)? {
    let old_meta = MetaObject::decode(&old_raw).map_err(store_diag)?;
    if old_meta.name.as_str() != cf.name.as_str() {
      let old_name_key = meta_name_key(
        key.org_id.get(),
        key.db_id.get(),
        key.schema_id.get(),
        CatalogNameKind::CFunc,
        old_meta.name.as_str(),
      );
      guard.delete(&old_name_key).map_err(store_diag)?;
    }
  }
  guard.put(&row_key, &row_bytes).map_err(store_diag)?;
  guard
    .put(&name_key, &key.object_id.to_be_bytes())
    .map_err(store_diag)?;
  Ok(())
}

/// Stages deletion of one C-function `SYS_META_EXT` row and its name index inside `txn`.
pub(super) async fn delete_c_func_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: Option<&SharedTxn<B>>,
  id: (OrgId, DatabaseId, SchemaId, u64),
  name_hint: Option<&str>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (org_id, db_id, schema_id, object_id) = id;
  let Some(txn_rc) = txn else {
    return catalog_store::delete_c_func_row(
      &engine.catalog.kv,
      org_id,
      db_id,
      schema_id,
      object_id,
      budget,
    )
    .await
    .map_err(store_diag);
  };
  let mut guard = txn_rc.lock().await;
  let row_key = meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    object_id,
  );
  let row_name = match guard.get(&row_key).await.map_err(store_diag)? {
    Some(raw) => Some(
      MetaObject::decode(&raw)
        .map_err(store_diag)?
        .name
        .to_string(),
    ),
    None => None,
  };
  if let Some(old_name) = row_name.as_deref().or(name_hint) {
    let nk = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::CFunc,
      old_name,
    );
    guard.delete(&nk).map_err(store_diag)?;
  }
  guard.delete(&row_key).map_err(store_diag)?;
  Ok(())
}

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

/// Drops one extension from the in-memory views and its catalog row inside `txn`.
///
/// Inside a SQL transaction the `SYS_META_EXT` deletion is buffered in `txn`,
/// while the registry snapshot and previous `EmbedDbState` record are pushed to
/// `plugin_txn` so explicit `ROLLBACK`, disconnect, or crash leaves no partial state.
pub(super) async fn drop_extension_scope<B: KvStore + Clone + 'static>(
  plugin: super::context::PluginDdl<'_, B>,
  txn: Option<&SharedTxn<B>>,
  name: &str,
  cascade: bool,
) -> PgResult<()> {
  let super::context::PluginDdl {
    engine,
    auth,
    txn: plugin_txn,
    budget,
  } = plugin;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let scope = engine.plugin_scope(org_id, db_id);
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
  let mut prev_li: Vec<(String, ExtPrevRecord)> = Vec::with_capacity(order_li.len());
  for key in &order_li {
    let mut prev =
      engine
        .plugin
        .host
        .ext_meta_of(org_id, db_id, key)
        .and_then(|(schema_id, object_id)| {
          persisted_ext_record(engine, auth, key).map(|record| (schema_id, object_id, record))
        });
    if prev.is_none()
      && live_extension_exists_in_txn(engine, txn, org_id, db_id, key, budget).await?
    {
      prev = pinned(|| {
        catalog_store::live_extension_record(&engine.catalog.kv, org_id, db_id, key, budget)
      })
      .await
      .map_err(store_diag)?;
    }
    prev_li.push((key.clone(), prev));
  }
  let mut host = LocalPluginCallCtx::default().with_scope(scope);
  let mark = plugin_txn.map(|state_rc| state_rc.borrow().savepoint());
  let mut delta = PluginDelta::new(scope);
  let drop_res = {
    engine
      .plugin
      .reg
      .borrow_mut()
      .drop_extension_recorded(name, true, cascade, Some(&mut host), &mut delta)
      .map_err(super::extension::plugin_err_diag)
  };
  if let Err(err) = drop_res {
    super::extension::revert_failed_plugin_ddl(engine, scope, plugin_txn, mark, Vec::new(), budget)
      .await;
    return Err(err);
  }
  let rollback_ops = match plugin_txn {
    Some(state_rc) => {
      let mut state = state_rc.borrow_mut();
      for op in delta.into_op_li().into_iter().rev() {
        state.push(DbUndoOp::Registry(op));
      }
      Vec::new()
    }
    None => delta
      .into_op_li()
      .into_iter()
      .rev()
      .map(DbUndoOp::Registry)
      .collect(),
  };
  let has_kv_rows = prev_li.iter().any(|(_, prev)| prev.is_some());
  if has_kv_rows {
    match txn {
      Some(txn_rc) => {
        for (_, prev) in &prev_li {
          if let Some((schema_id, object_id, record)) = prev
            && let Err(err) = delete_extension_in_txn(
              engine,
              Some(txn_rc),
              (org_id, db_id, *schema_id, *object_id),
              Some(record.name.as_str()),
              budget,
            )
            .await
          {
            super::extension::revert_failed_plugin_ddl(
              engine,
              scope,
              plugin_txn,
              mark,
              Vec::new(),
              budget,
            )
            .await;
            return Err(err);
          }
        }
      }
      None => {
        let local_txn = Rc::new(Mutex::new(
          SqlTxn::begin(
            engine.backend.clone(),
            anydb_store::SqlTxnCfg::new().with_budget(budget),
          )
          .await
          .map_err(store_diag)?,
        ));
        for (_, prev) in &prev_li {
          if let Some((schema_id, object_id, record)) = prev
            && let Err(err) = delete_extension_in_txn(
              engine,
              Some(&local_txn),
              (org_id, db_id, *schema_id, *object_id),
              Some(record.name.as_str()),
              budget,
            )
            .await
          {
            let _ = local_txn.lock().await.rollback().await;
            super::extension::revert_failed_plugin_ddl(
              engine,
              scope,
              None,
              None,
              rollback_ops,
              budget,
            )
            .await;
            return Err(err);
          }
        }
        if let Err(err) = local_txn.lock().await.commit().await.map_err(store_diag) {
          super::extension::revert_failed_plugin_ddl(
            engine,
            scope,
            None,
            None,
            rollback_ops,
            budget,
          )
          .await;
          return Err(err);
        }
      }
    }
  }
  for (key, prev) in prev_li {
    if let Some(state_rc) = plugin_txn {
      state_rc.borrow_mut().push(DbUndoOp::Ext {
        scope,
        name: key.clone(),
        prev,
      });
    }
    let _ = engine.plugin.host.take_ext_meta(org_id, db_id, &key);
    let _ = engine.plugin.host.take_ext_record(org_id, db_id, &key);
  }
  if plugin_txn.is_none() {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
  }
  Ok(())
}
