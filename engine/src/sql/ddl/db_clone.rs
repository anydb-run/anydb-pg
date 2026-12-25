//! Template database cloning for `CREATE DATABASE ... TEMPLATE ...`.

use std::time::Instant;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{DatabaseId, IndexId, OrgId, TableId, tso_to_hlc_u64};
use anydb_catalog::autoid_key;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, PrincipalId};
use ihash::{HashMap, HashMapExt};

use super::{
  context::PluginDdl,
  db_clone_acl::{CloneIdMap, clone_acl_state},
  extension::install_builtin_scope,
  prelude::*,
  routine::persist_routine_obj,
};
use crate::{
  engine,
  engine::{PgRoleRecord, SequenceEntry, auto_id_key_for_column, normalize_db_name},
  sql::{dml_host::scan::TablePageCursor, exec_bridge::row_handle_for_insert},
  tier2::copy_acl,
};

/// Copies schemas, enums, tables (+ rows), sequences, views, extensions and routines
/// from `src_db_id` into the newly created `dst_db_id`.
pub(super) async fn clone_database_from_template<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  dst_owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = engine::OrgId::new(auth.tenant_id.get());
  let Some(dst_principal_id) = PrincipalId::new(dst_owner_role_id.get()) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "destination database owner role id must be non-zero",
    ));
  };
  let dst_auth = SessionIdentity {
    db_id: AnydbSpiTypeDatabaseId::new(dst_db_id.get()),
    principal_id: dst_principal_id,
    ..auth.clone()
  };

  let res: PgResult<()> = async {
    // Both scopes must be resident before the clone steps read or register
    // routines and extensions. A non-drop invalidation keeps the resident view
    // readable for the rest of the clone, so no mid-step reload is needed.
    engine
      .ensure_db_loaded(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .ensure_db_loaded(org_id, src_db_id, budget)
      .await
      .map_err(engine_diag)?;

    clone_schema_li(engine, org_id, src_db_id, dst_db_id, budget).await?;
    let enum_map = clone_enum_li(engine, org_id, src_db_id, dst_db_id, budget).await?;
    let table_map = clone_table_li(
      engine,
      CloneScope {
        org_id,
        src_db_id,
        dst_db_id,
      },
      &enum_map,
      budget,
    )
    .await?;
    // Sequences are cloned after tables so their persisted ownership can be
    // remapped onto the cloned table identifiers.
    let seq_map =
      clone_sequence_li(engine, org_id, src_db_id, dst_db_id, &table_map, budget).await?;
    let view_map = clone_view_li(engine, org_id, src_db_id, dst_db_id, &table_map, budget).await?;
    clone_extension_li(engine, &dst_auth, org_id, src_db_id, budget).await?;
    clone_routine_li(engine, &dst_auth, org_id, src_db_id, dst_db_id, budget).await?;
    clone_acl_state(
      engine,
      org_id,
      src_db_id,
      dst_db_id,
      CloneIdMap {
        table: &table_map,
        enum_oid: &enum_map,
        seq_oid: &seq_map,
        view_id: &view_map,
      },
      budget,
    )
    .await?;
    Ok(())
  }
  .await;

  if let Err(err) = res {
    if let Err(clean_err) =
      super::database_role::drop_database_by_id(engine, auth, dst_db_id, budget).await
    {
      log::warn!(
        "anydb: failed to clean up partially cloned database {} of org {}: {} ({})",
        dst_db_id.get(),
        org_id.get(),
        clean_err.message,
        clean_err.sqlstate
      );
    }
    return Err(err);
  }

  engine.bump_catalog_epoch(org_id, dst_db_id, None);
  engine.invalidate_org_cache(org_id);
  Ok(())
}

async fn clone_schema_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(org_id, src_db_id)
    .cloned()
    .collect();
  for mut schema in schema_li {
    // PostgreSQL cloning preserves the source owner and ACL; rewriting the
    // owner to the cloning role would silently escalate or downgrade every
    // object created under that schema.
    schema.db_id = dst_db_id;
    catalog_store::persist_schema_row(&engine.catalog.kv, org_id, &schema, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_schema(org_id, schema);
  }
  Ok(())
}

/// Clones every enum type and returns the source-to-target OID mapping.
async fn clone_enum_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let enum_li: Vec<EnumTypeMeta> = engine
    .catalog
    .dir
    .borrow()
    .enum_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut oid_map = HashMap::with_capacity(enum_li.len());
  for mut item in enum_li {
    let src_oid = item.pg_oid;
    item.pg_oid = engine
      .alloc_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    item.array_oid = engine
      .alloc_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    oid_map.insert(src_oid, item.pg_oid);
    catalog_store::persist_enum_row(&engine.catalog.kv, org_id, dst_db_id, &item, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_enum(org_id, dst_db_id, item);
  }
  Ok(oid_map)
}

async fn clone_sequence_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let seq_li: Vec<SequenceEntry> = engine
    .catalog
    .dir
    .borrow()
    .sequence_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut seq_map = HashMap::with_capacity(seq_li.len());
  for mut entry in seq_li {
    let src_oid = entry.meta.pg_oid.get();
    // `nextval` advances the live cursor without updating the catalog row on
    // every tick; when this core has not observed any `nextval` yet (`!called`),
    // reconcile the persisted catalog row.
    if !entry.called
      && let Some(persisted) =
        persisted_sequence_entry(engine, org_id, src_db_id, &entry, budget).await?
    {
      entry.current_val = persisted.current_val;
      entry.called = persisted.called;
    }
    // Another core may have advanced the durable watermark beyond this core's
    // `current_val`. The destination must start above every reserved value, so
    // the source watermark always participates in the ceiling, including on a
    // hot clone core that already ran `nextval`.
    let (src_key, _) = engine
      .sequence_auto_key(
        org_id,
        src_db_id,
        entry.meta.schema_id,
        entry.meta.name.as_str(),
        entry.meta.pg_oid,
      )
      .map_err(engine_diag)?;
    if let Some(wm) = read_autoid_watermark(engine, src_key, budget).await?
      && ((entry.meta.increment >= 0 && wm >= entry.current_val)
        || (entry.meta.increment < 0 && wm <= entry.current_val))
    {
      entry.current_val = wm;
      entry.called = true;
    }
    let base_val = if entry.called {
      entry
        .current_val
        .saturating_add(entry.meta.increment.saturating_sub(1))
    } else {
      entry.current_val.saturating_sub(1)
    };
    if let Some((src_table_id, col_id)) = entry.owned_by {
      let dst_table_id = *table_map.get(&src_table_id).ok_or_else(|| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!(
            "cloned sequence \"{}\" lost its owning table",
            entry.meta.name.as_str()
          ),
        )
      })?;
      entry.owned_by = Some((dst_table_id, col_id));
    }
    entry.meta.pg_oid = engine
      .alloc_nonzero_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    seq_map.insert(src_oid, entry.meta.pg_oid.get());
    catalog_store::persist_sequence_row(&engine.catalog.kv, org_id, dst_db_id, &entry, budget)
      .await
      .map_err(engine_diag)?;
    let (key, kind) = cloned_sequence_key(engine, org_id, dst_db_id, &entry)?;
    engine
      .catalog
      .auto_id
      .force_rebase_budget(key, kind, base_val, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_sequence(org_id, dst_db_id, entry);
  }
  Ok(seq_map)
}

/// Resolves the distributed key of one cloned sequence from its stored owner.
///
/// The destination sequence is not resident yet, so the caller relies on the
/// persisted binding and the already cloned table instead of a lookup. Only a
/// sequence created for a `SERIAL`/identity column shares the column key; an
/// `OWNED BY` association alone keeps the independent `(0, pg_oid)` key.
fn cloned_sequence_key<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &SequenceEntry,
) -> PgResult<(AutoIdKey, AutoIdKind)> {
  let Some((table_id, col_id)) = entry.owned_by.filter(|_| entry.binds_column_auto_id) else {
    let key = AutoIdKey::column(org_id.get(), db_id.get(), 0, entry.meta.pg_oid.get());
    return Ok((key, AutoIdKind::Int8));
  };
  let dir = engine.catalog.dir.borrow();
  let table = dir.table_by_id(org_id, db_id, table_id).ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!(
        "cloned sequence \"{}\" lost its owning table",
        entry.meta.name.as_str()
      ),
    )
  })?;
  auto_id_key_for_column(&table.meta, col_id).map_err(engine_diag)
}

/// Reads the durable KV `AutoId` watermark of one sequence or identity key.
async fn read_autoid_watermark<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  key: AutoIdKey,
  budget: TimeoutBudget,
) -> PgResult<Option<i64>> {
  let kv = engine.kv_backend();
  let ts = engine
    .store
    .tso
    .tso()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let raw_key = autoid_key(
    key.org_id(),
    key.db_id(),
    key.kind(),
    key.object_id(),
    key.sub_id(),
  );
  let deadline = budget
    .effective_deadline_ms(Instant::now())
    .map_err(|err| Box::new(err.to_diag()))?;
  let val_li = kv
    .batch_get(&[raw_key.as_slice()], Some(tso_to_hlc_u64(ts)), deadline)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(
    val_li
      .first()
      .and_then(|val| val.as_deref())
      .and_then(|raw| raw.try_into().ok().map(i64::from_be_bytes)),
  )
}

/// Reads the durable state behind one in-memory sequence, when a row exists.
async fn persisted_sequence_entry<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  entry: &SequenceEntry,
  budget: TimeoutBudget,
) -> PgResult<Option<SequenceEntry>> {
  let Some(obj) = engine
    .catalog
    .kv
    .get_seq(
      org_id,
      src_db_id,
      entry.meta.schema_id,
      u64::from(entry.meta.pg_oid.get()),
      budget,
    )
    .await
    .map_err(|err| engine_diag(err.into()))?
  else {
    return Ok(None);
  };
  let decoded = catalog_store::decode_sequence_entry(&obj).map_err(engine_diag)?;
  Ok(Some(decoded))
}

/// Source and target identity of one database clone.
#[derive(Clone, Copy)]
struct CloneScope {
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
}

async fn clone_table_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: CloneScope,
  enum_map: &HashMap<u32, u32>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<TableId, TableId>> {
  let CloneScope {
    org_id,
    src_db_id,
    dst_db_id,
  } = scope;
  let table_li: Vec<(String, EmbedTable)> = engine
    .catalog
    .dir
    .borrow()
    .table_li(org_id, src_db_id)
    .map(|(name, embed)| (name.to_owned(), embed.clone()))
    .collect();
  let mut id_map = HashMap::with_capacity(table_li.len());
  for (table_name, embed) in table_li {
    let mut column_li = embed.meta.column_li.clone();
    for column in &mut column_li {
      if let Some(src_oid) = column.enum_type_oid
        && let Some(dst_oid) = enum_map.get(&src_oid)
      {
        column.enum_type_oid = Some(*dst_oid);
      }
    }
    let mut index_li = Vec::with_capacity(embed.meta.index_li.len());
    for mut index in embed.meta.index_li.clone() {
      let index_oid = engine
        .alloc_oid(org_id, dst_db_id, budget)
        .await
        .map_err(engine_diag)?;
      index.pg_oid = index_oid;
      index.index_id = IndexId::new(u64::from(index_oid));
      index_li.push(index);
    }
    let dst_meta = engine
      .create_table_with_ext(
        org_id,
        dst_db_id,
        CreateTableSpec {
          schema_id: embed.meta.schema_id,
          name: table_name.clone(),
          column_li,
          constraint_li: embed.meta.constraint_li.clone(),
          index_li,
          owner: embed.meta.owner,
          temporary: embed.meta.temporary,
          unlogged: embed.meta.unlogged,
        },
        TableExt {
          identity_col: embed.identity_col,
          fk_li: &embed.fk_li,
          temp_owner: None,
        },
        budget,
      )
      .await
      .map_err(engine_diag)?;
    id_map.insert(embed.meta.table_id, dst_meta.table_id);

    copy_table_rows(engine, scope, &embed.meta, &dst_meta, budget).await?;

    if let Some(col_id) = embed.identity_col {
      let (src_key, _) = auto_id_key_for_column(&embed.meta, col_id).map_err(engine_diag)?;
      let (dst_key, kind) = auto_id_key_for_column(&dst_meta, col_id).map_err(engine_diag)?;
      if let Some(wm) = read_autoid_watermark(engine, src_key, budget).await?
        && wm > 0
      {
        engine
          .catalog
          .auto_id
          .force_rebase_budget(dst_key, kind, wm, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      }
    }

    let policy_li =
      clone_table_policy_li(engine, org_id, dst_db_id, &dst_meta, &embed, budget).await?;
    engine.catalog.dir.borrow_mut().insert_table(
      org_id,
      dst_db_id,
      table_name,
      EmbedTable {
        meta: dst_meta,
        identity_col: embed.identity_col,
        temp_owner: None,
        policy_li,
        fk_li: embed.fk_li,
      },
    );
  }
  Ok(id_map)
}

/// Clones the row-security policies of one table and registers them in Tier-2.
async fn clone_table_policy_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  dst_db_id: DatabaseId,
  dst_meta: &TableMeta,
  src: &EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<Vec<PolicyMeta>> {
  let mut out = Vec::with_capacity(src.policy_li.len());
  for meta in &src.policy_li {
    let policy_id = u64::from(
      engine
        .alloc_oid(org_id, dst_db_id, budget)
        .await
        .map_err(engine_diag)?,
    );
    let mut cloned = meta.clone();
    cloned.table_id = dst_meta.table_id;
    let policy_cmd = match cloned.command {
      PolicyCommand::All => PolicyCmd::All,
      PolicyCommand::Select => PolicyCmd::Select,
      PolicyCommand::Insert => PolicyCmd::Insert,
      PolicyCommand::Update => PolicyCmd::Update,
      PolicyCommand::Delete => PolicyCmd::Delete,
    };
    let rls = if cloned.permissive {
      RlsPolicy::permissive(policy_id, dst_meta.table_id.get(), policy_cmd)
    } else {
      RlsPolicy::restrictive(policy_id, dst_meta.table_id.get(), policy_cmd)
    };
    catalog_store::persist_policy_row(
      &engine.catalog.kv,
      catalog_store::MetaKey {
        org_id,
        db_id: dst_db_id,
        schema_id: dst_meta.schema_id,
        object_id: policy_id,
      },
      &cloned,
      &rls,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine
      .tier2
      .record_policy_id(dst_meta.table_id.get(), cloned.name.as_str(), policy_id);
    engine.tier2.store_policy(dst_meta.table_id.get(), rls);
    out.push(cloned);
  }
  Ok(out)
}

async fn copy_table_rows<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  scope: CloneScope,
  src_meta: &TableMeta,
  dst_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let src_store = TableStore::new(src_meta.clone(), handle_col(src_meta))
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let dst_store = TableStore::new(dst_meta.clone(), handle_col(dst_meta))
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let projection = src_store.full_projection();
  let mut read_txn = open_ephemeral_txn(engine, scope.org_id, scope.src_db_id, budget).await?;
  let mut cursor = TablePageCursor::new();
  let mut row_buf = Vec::with_capacity(projection.len());
  while let Some(page) = cursor
    .next_page(&mut read_txn, &src_store, &projection)
    .await?
  {
    if page.is_empty() {
      continue;
    }
    let mut write_txn = open_ephemeral_txn(engine, scope.org_id, scope.dst_db_id, budget).await?;
    write_txn
      .ensure_write_xid()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    for (_, value_li) in page {
      row_buf.clear();
      row_buf.extend(projection.iter().copied().zip(value_li));
      let handle = row_handle_for_insert(engine, dst_meta, &row_buf, budget).await?;
      dst_store
        .insert(&mut write_txn, &handle, &row_buf)
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    }
    write_txn
      .commit()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  }
  read_txn
    .commit()
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  Ok(())
}

async fn open_ephemeral_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<SqlTxn<B>> {
  let mut txn = SqlTxn::begin(engine.backend.clone(), SqlTxnCfg::new().with_budget(budget))
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  engine.attach_schema_validator(&mut txn);
  engine.attach_txid_allocator(&mut txn, org_id, db_id);
  Ok(txn)
}

async fn clone_view_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let view_li: Vec<ViewEntry> = engine
    .catalog
    .dir
    .borrow()
    .view_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut view_map = HashMap::with_capacity(view_li.len());
  for mut entry in view_li {
    let src_view_id = entry.meta.view_id;
    entry.meta.view_id = engine
      .alloc_view_id(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    view_map.insert(src_view_id, entry.meta.view_id);
    entry.backing_table = entry
      .backing_table
      .and_then(|old_id| table_map.get(&old_id).copied());
    entry.refresh_fence = None;
    catalog_store::persist_view_row(&engine.catalog.kv, org_id, dst_db_id, &entry, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_view(org_id, dst_db_id, entry);
  }
  Ok(view_map)
}

async fn clone_extension_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  dst_auth: &SessionIdentity,
  org_id: OrgId,
  src_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let installed_li = {
    let reg = engine.plugin.reg.borrow();
    engine
      .plugin
      .host
      .installed_extension_li(&reg, org_id, src_db_id)
  };
  for ext in installed_li {
    if !engine
      .plugin
      .host
      .is_ext_installed(org_id, src_db_id, &ext.name)
    {
      continue;
    }
    let has_builtin = engine.plugin.reg.borrow().has_builtin(&ext.name);
    if !has_builtin {
      continue;
    }
    let pext = PersistedExtension {
      name: ext.name.clone(),
      schema: ext.schema.clone(),
      version: ext.version.clone(),
      relocatable: ext.relocatable,
      comment: ext.comment.clone(),
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth: dst_auth,
        txn: None,
        budget,
      },
      None,
      &ext.name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade: true,
      },
      &pext,
    )
    .await?;
  }
  Ok(())
}

async fn clone_routine_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  dst_auth: &SessionIdentity,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let mut pending = Vec::new();
  for (sig_text, src) in engine.tier2.pl_function_src_li(org_id, src_db_id) {
    let schema_name = sig_text.split('.').next().unwrap_or("public");
    let owner = routine_owner(engine, org_id, src_db_id, &sig_text)?;
    let sig = engine
      .tier2
      .register_function_sig_in(org_id, dst_db_id, &src, schema_name, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    pending.push((sig, src, owner));
  }
  for routine in engine.tier2.sql_function_li(org_id, src_db_id) {
    let src = routine.src.clone();
    let owner = routine_owner(engine, org_id, src_db_id, &routine.sig_text())?;
    let sig = engine
      .tier2
      .register_sql_function_sig(org_id, dst_db_id, routine, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    pending.push((sig, src, owner));
  }
  for (sig, src, owner) in pending {
    persist_routine_obj(engine, dst_auth, &sig, &src, owner, budget).await?;
    copy_acl(engine, org_id, src_db_id, dst_db_id, &sig, budget).await?;
  }
  Ok(())
}

// PostgreSQL cloning preserves object ownership; substituting the cloning
// role would escalate or silently downgrade every definer routine.
fn routine_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  sig_text: &str,
) -> PgResult<RoleId> {
  engine
    .tier2
    .routine_owner_of(org_id, src_db_id, sig_text)
    .ok_or_else(|| {
      pg_error(
        "55000",
        format!("function \"{sig_text}\" has no recorded owner role"),
      )
    })
}

/// Resolves one database by name via at most two catalog point lookups.
pub(super) async fn resolve_database_id<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<DatabaseId>> {
  let normalized = normalize_db_name(name);
  if let Some(meta) = engine
    .catalog
    .kv
    .get_database_by_name(org_id, normalized, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
  {
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_database_meta(org_id, meta.clone());
    return Ok(Some(meta.db_id));
  }
  let mut dir = engine.catalog.dir.borrow_mut();
  if let Some(stale_id) = dir.database(org_id, normalized) {
    dir.evict_db(org_id, stale_id);
  }
  Ok(None)
}

/// Resolves a role record by name inside `org_id`.
pub(super) async fn resolve_role_by_name<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<PgRoleRecord> {
  engine
    .get_role_by_name(org_id, name, budget)
    .await
    .map_err(engine_diag)?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      )
      .into()
    })
}
