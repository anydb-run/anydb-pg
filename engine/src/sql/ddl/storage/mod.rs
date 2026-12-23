//! Table storage teardown and partition detach staging.

use anydb_autoid::AutoIdKey;
use anydb_base::DatabaseId;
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
  let tid = embed.meta.table_id.get();
  // Collect dependent object ids without mutating Tier-2 state, so a failed
  // storage commit leaves the in-memory catalog untouched.
  let policy_id_li = engine.tier2.policy_id_li_for_table(tid);
  let trigger_id_li: Vec<u64> = engine
    .tier2
    .trigger_set(tid)
    .map(|set| {
      set
        .trigger_li()
        .iter()
        .filter(|meta| meta.oid != 0)
        .map(|meta| meta.oid)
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
    for entry in dir.sequence_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    ) {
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
  engine
    .catalog
    .kv
    .delete_table_name_entry(
      TableKey::new(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        embed.meta.table_id,
      ),
      embed.meta.name.as_str(),
      budget,
    )
    .await
    .map_err(store_diag)?;

  // Evict local caches immediately after the descriptor drop commits and
  // converges, so a transient cleanup error cannot leave a dropped table live.
  engine.catalog.kv.cache().remove(TableKey::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    embed.meta.table_id,
  ));
  engine.catalog.acl.borrow_mut().drop_table_acl(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id,
  );
  engine.catalog.dir.borrow_mut().drop_table_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    embed.meta.name.as_str(),
  );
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
  // Also ensure the durable column watermarks are removed under the exact
  // `(org, db, column_domain, table_id)` prefix.
  engine
    .catalog
    .auto_id
    .0
    .remove_table_budget(auth.tenant_id.get(), auth.db_id.get(), tid, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let _ = engine.tier2.take_table_policy_id_li(tid);
  engine.tier2.drop_table_gin(tid);
  engine.tier2.drop_table_hnsw(tid);
  engine.tier2.drop_policy(tid, None);
  engine.tier2.drop_table_trigger(tid);

  for policy_id in policy_id_li {
    catalog_store::delete_policy_row(
      &engine.catalog.kv,
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
      ),
      tid,
      policy_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  for trigger_id in trigger_id_li {
    catalog_store::delete_trigger_row(
      &engine.catalog.kv,
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
      ),
      tid,
      trigger_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  catalog_store::delete_table_acl_li(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id,
    budget,
  )
  .await
  .map_err(engine_diag)?;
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
