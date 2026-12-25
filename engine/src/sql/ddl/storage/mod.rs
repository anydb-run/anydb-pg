//! Table storage teardown and partition detach staging.

use anydb_autoid::{AutoIdKey, AutoIdSlot};
use anydb_base::DatabaseId;
use anydb_catalog::{
  CatalogNameKind, MetaKind, MetaObject, autoid_key, meta_name_key, meta_object_key,
  table_scoped_name,
};
use anydb_spi_kv::KvStore;

use super::prelude::*;
use crate::engine::{OrgId, auto_id_key_for_column};

mod truncate;

pub(crate) use truncate::{decode_truncate_marker, truncate_marker_key};
pub(super) use truncate::{exec_truncate, rebind_ext_after_truncate};

/// Removes one sequence's durable `SYS_AUTOID` row and resident windows.
pub(super) async fn remove_sequence_watermark<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  key: AutoIdKey,
  budget: TimeoutBudget,
) -> PgResult<()> {
  engine
    .catalog
    .auto_id
    .0
    .remove_budget(key, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  engine.catalog.sys_id.invalidate(key);
  Ok(())
}

#[inline(never)]
pub(super) async fn drop_one_table_in<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  drop_one_table_in_with_gc(engine, auth, schema_id, name, true, budget).await
}

/// Removes one table without a per-table GC task because the owning database
/// extent task already covers its physical range.
#[inline(never)]
pub(super) async fn drop_one_table_in_no_gc<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  drop_one_table_in_with_gc(engine, auth, schema_id, name, false, budget).await
}

async fn drop_one_table_in_with_gc<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  queue_gc: bool,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let Some(embed) = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      name,
    )
    .cloned()
  else {
    return Ok(false);
  };
  drop_table_storage_with_gc(engine, auth, schema_id, embed, queue_gc, budget).await?;
  Ok(true)
}

#[inline(never)]
pub(super) async fn drop_table_storage<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  embed: EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  drop_table_storage_with_gc(engine, auth, schema_id, embed, true, budget).await
}

async fn drop_table_storage_with_gc<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  embed: EmbedTable,
  queue_gc: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let tid = embed.meta.table_id.get();
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let mut policy_entries: Vec<(u64, String)> = Vec::new();
  for policy in &embed.policy_li {
    if let Some(pid) = engine.tier2.policy_id_of(tid, policy.name.as_str()) {
      policy_entries.push((pid, policy.name.as_str().to_owned()));
    }
  }
  let mut fallback_policy_id_li = Vec::new();
  for pid in engine.tier2.policy_id_li_for_table(tid) {
    if !policy_entries.iter().any(|(seen_id, _)| *seen_id == pid) {
      fallback_policy_id_li.push(pid);
    }
  }
  let trigger_entries: Vec<(u64, String)> = engine
    .tier2
    .trigger_set(tid)
    .map(|set| {
      set
        .trigger_li()
        .iter()
        .filter(|meta| meta.oid != 0)
        .map(|meta| (meta.oid, meta.name.as_str().to_owned()))
        .collect()
    })
    .unwrap_or_default();
  // A `SERIAL`/identity sequence records its owning column, so dropping the
  // table also drops every sequence owned by it and never leaves an orphan
  // that points at a missing table. The durable watermark of each sequence is
  // removed together with its catalog row.
  let owned_seq_li: Vec<(SchemaId, LocalHipStr<'static>, u32, AutoIdKey)> = {
    let dir = engine.catalog.dir.borrow();
    let mut out = Vec::new();
    for entry in dir.sequence_li(org_id, db_id) {
      let Some((table_id, col_id)) = entry.owned_by else {
        continue;
      };
      if table_id != embed.meta.table_id {
        continue;
      }
      let key = if entry.binds_column_auto_id {
        auto_id_key_for_column(&embed.meta, col_id)
          .map_err(engine_diag)?
          .0
      } else {
        AutoIdKey::column(
          auth.tenant_id.get(),
          auth.db_id.get(),
          0,
          entry.meta.pg_oid.get(),
        )
      };
      out.push((
        entry.meta.schema_id,
        entry.meta.name.clone(),
        entry.meta.pg_oid.get(),
        key,
      ));
    }
    out
  };
  let mut col_autoid_li = Vec::with_capacity(embed.meta.column_li.len());
  for col in &embed.meta.column_li {
    if let Ok((key, _)) = auto_id_key_for_column(&embed.meta, col.col_id) {
      col_autoid_li.push(key);
    }
  }

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let outcome = if queue_gc {
    executor.drop_table(&embed.meta, budget).await
  } else {
    executor.drop_table_without_gc(&embed.meta, budget).await
  }
  .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  // Database-wide teardown retires the whole database summary in O(1), so a
  // per-table scan here would only add unbounded work while scanning rows that
  // are already covered by the retiring database summary.
  if queue_gc {
    engine
      .delete_table_storage_usage(&embed.meta, auth, outcome.commit_ts, budget)
      .await
      .map_err(store_diag)?;
  }

  let mut dep_keys: Vec<Vec<u8>> = Vec::new();
  let table_name_key = meta_name_key(
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    CatalogNameKind::Table,
    embed.meta.name.as_str(),
  );
  if let Some(raw) = engine
    .catalog
    .kv
    .get_raw(&table_name_key, budget)
    .await
    .map_err(store_diag)?
    && raw.len() == 8
    && u64::from_be_bytes(raw[..8].try_into().unwrap_or_default()) == tid
  {
    dep_keys.push(table_name_key);
  }
  for (policy_id, policy_name) in &policy_entries {
    dep_keys.push(meta_object_key(
      MetaKind::Policy.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      *policy_id,
    ));
    dep_keys.push(meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Policy,
      &table_scoped_name(tid, policy_name),
    ));
  }
  for policy_id in &fallback_policy_id_li {
    let obj_key = meta_object_key(
      MetaKind::Policy.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      *policy_id,
    );
    if let Some(raw) = engine
      .catalog
      .kv
      .get_raw(&obj_key, budget)
      .await
      .map_err(store_diag)?
    {
      let meta = MetaObject::decode(&raw).map_err(store_diag)?;
      dep_keys.push(meta_name_key(
        org_id.get(),
        db_id.get(),
        schema_id.get(),
        CatalogNameKind::Policy,
        &table_scoped_name(tid, meta.name.as_str()),
      ));
    }
    dep_keys.push(obj_key);
  }
  for (trigger_id, trigger_name) in &trigger_entries {
    dep_keys.push(meta_object_key(
      MetaKind::Trigger.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      *trigger_id,
    ));
    dep_keys.push(meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Trigger,
      &table_scoped_name(tid, trigger_name),
    ));
  }
  // Matches `catalog_store::acl::table_acl_raw_key`.
  dep_keys.push(meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    0,
    tid,
  ));
  for (seq_schema, _, seq_oid, seq_key) in &owned_seq_li {
    dep_keys.push(meta_object_key(
      MetaKind::Sequence.table_id(),
      org_id.get(),
      db_id.get(),
      seq_schema.get(),
      u64::from(*seq_oid),
    ));
    push_autoid_keys(&mut dep_keys, *seq_key);
  }
  for col_key in &col_autoid_li {
    push_autoid_keys(&mut dep_keys, *col_key);
  }
  dep_keys.sort();
  dep_keys.dedup();
  // Commit all dependent catalog and watermark deletions in a single atomic
  // transaction so failures cannot leave partial orphan metadata behind.
  engine
    .catalog
    .kv
    .delete_raw_li(&dep_keys, budget)
    .await
    .map_err(store_diag)?;

  // Evict local caches after the durable cleanup commits, keeping in-memory
  // directories aligned with committed storage.
  engine
    .catalog
    .kv
    .cache()
    .remove(TableKey::new(org_id, db_id, schema_id, embed.meta.table_id));
  engine
    .catalog
    .acl
    .borrow_mut()
    .drop_table_acl(org_id, db_id, embed.meta.table_id);
  engine
    .catalog
    .dir
    .borrow_mut()
    .drop_table_in(org_id, db_id, schema_id, embed.meta.name.as_str());
  engine
    .catalog
    .table_store
    .borrow_mut()
    .remove(&embed.meta.table_id);
  engine
    .catalog
    .auto_id
    .0
    .invalidate_table(auth.tenant_id.get(), auth.db_id.get(), tid);
  let _ = engine.tier2.take_table_policy_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);

  for (seq_schema, seq_name, _, seq_key) in owned_seq_li {
    engine
      .catalog
      .dir
      .borrow_mut()
      .drop_sequence_in(org_id, db_id, seq_schema, &seq_name);
    engine
      .catalog
      .sequence
      .borrow_mut()
      .invalidate_seq(org_id, db_id, seq_schema, &seq_name);
    engine.catalog.auto_id.0.invalidate(seq_key);
    engine.catalog.sys_id.invalidate(seq_key);
  }
  Ok(())
}

/// Appends both the monotonic watermark row and reset-marker key for `key`.
fn push_autoid_keys(out: &mut Vec<Vec<u8>>, key: AutoIdKey) {
  out.push(autoid_key(
    key.org_id(),
    key.db_id(),
    key.kind(),
    key.object_id(),
    key.sub_id(),
  ));
  out.push(autoid_key(
    key.org_id(),
    key.db_id(),
    key.kind(),
    key.object_id(),
    key.sub_id() | AutoIdSlot::RESET_MARKER_BIT,
  ));
}

/// Deletes every catalog and resident sequence owned by one dropped column.
pub(super) async fn drop_owned_sequence_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  col_id: ColId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let table_meta = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|table| table.meta.clone());
  let owned_seq_li: Vec<(SchemaId, LocalHipStr<'static>, u32, AutoIdKey)> = {
    let dir = engine.catalog.dir.borrow();
    let mut out = Vec::new();
    for entry in dir.sequence_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    ) {
      let Some((owner_table, owner_col)) = entry.owned_by else {
        continue;
      };
      if owner_table != table_id || owner_col != col_id {
        continue;
      }
      let key = if entry.binds_column_auto_id {
        match &table_meta {
          Some(meta) => auto_id_key_for_column(meta, col_id).map_err(engine_diag)?.0,
          None => {
            log::warn!(
              "table {} left the resident view before dropping sequence {}",
              table_id.get(),
              entry.meta.name.as_str()
            );
            AutoIdKey::column(
              auth.tenant_id.get(),
              auth.db_id.get(),
              0,
              entry.meta.pg_oid.get(),
            )
          }
        }
      } else {
        AutoIdKey::column(
          auth.tenant_id.get(),
          auth.db_id.get(),
          0,
          entry.meta.pg_oid.get(),
        )
      };
      out.push((
        entry.meta.schema_id,
        entry.meta.name.clone(),
        entry.meta.pg_oid.get(),
        key,
      ));
    }
    out
  };
  for (seq_schema, seq_name, seq_oid, seq_key) in owned_seq_li {
    catalog_store::delete_sequence_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      seq_schema,
      seq_oid,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine.catalog.dir.borrow_mut().drop_sequence_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      seq_schema,
      &seq_name,
    );
    engine.catalog.sequence.borrow_mut().invalidate_seq(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      seq_schema,
      &seq_name,
    );
    remove_sequence_watermark(engine, seq_key, budget).await?;
  }
  Ok(())
}

/// Persists a parent's partition snapshot without `table_name` before the
/// in-memory scheme is detached from the dropped child.
pub(super) async fn stage_partition_detach<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(parent_id) = engine.tier2.parent_of_child(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    table_id,
  ) else {
    return Ok(());
  };
  let parent = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      parent_id,
    )
    .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
  let Some((parent_schema, parent_name)) = parent else {
    return Ok(());
  };
  let Some(mut snapshot) = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    parent_id.get(),
  ) else {
    return Ok(());
  };
  snapshot
    .child_li
    .retain(|(_, meta, _)| meta.table_id != table_id.get());
  engine
    .persist_table_with_part(
      TableRef {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
        schema_id: parent_schema,
        name: &parent_name,
      },
      Some(&snapshot),
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}
