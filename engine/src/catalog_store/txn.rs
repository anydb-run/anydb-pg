//! Catalog mutations that co-persist an open `GcTask` in one transaction.
//!
//! A range may only be queued for safe-point destruction by the transaction
//! that makes it unreachable. Committing the metadata row and the task in two
//! transactions leaves a crash window where the row is gone but the range is
//! never destroyed. These helpers therefore build the whole mutation batch,
//! including the open task (`drop_ts = 0`, `drop_start_ts = start_ts`), and
//! commit it with `Assertion::NotExist`. The caller finalises the task with the
//! returned commit timestamp, exactly like `anydb_ddl`.

use std::time::Instant;

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget};
use anydb_catalog::{
  Catalog, CatalogNameKind, Error as AnydbCatalogError, ObjHeader, SchemaDiffKind,
  SchemaPublishReq, SchemaVerState, TableExtList, TableKey, TableMeta, commit_mutation_li_at,
  db_key, gc_task_open_key, is_cas_conflict, meta_name_key, obj_key, oid_key, oid_value,
  schema_publish_li, schema_ver_key,
};
use anydb_ddl::GcTask;
use anydb_kv::{GetReq, KeyspaceCodec, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_runtime::{Error, Result};

/// Maximum retries when `put_table_with_gc` contends on `SYS_SCHEMA_VER`.
const SCHEMA_CAS_RETRY_CNT: u32 = 4;

/// Inputs for an atomic descriptor + GC task persistence transaction.
pub(crate) struct PutTableGcReq<'a> {
  pub meta: &'a TableMeta,
  /// Epoch floor this rewrite must not fall below.
  pub catalog_epoch: u64,
  pub ext_li: &'a TableExtList,
  pub expected_table_version: Option<u64>,
  pub bump_schema_ver: bool,
  pub task_li: Vec<GcTask>,
}

/// Committed result of one descriptor + GC task transaction.
pub(crate) struct PutTableGcOutcome {
  /// Commit timestamp of the transaction.
  pub commit_ts: u64,
  /// Epoch the descriptor actually carries.
  ///
  /// A peer or a previous process incarnation may have advanced it beyond the
  /// caller's floor, so the owner raises its in-memory epoch to this value.
  pub catalog_epoch: u64,
  /// Tasks finalised with `commit_ts`.
  pub task_li: Vec<GcTask>,
}

/// Upserts one table descriptor and every open GC task atomically.
pub(crate) async fn put_table_with_gc<B: KvClient>(
  catalog: &Catalog<B>,
  req: PutTableGcReq<'_>,
  budget: TimeoutBudget,
) -> Result<PutTableGcOutcome> {
  let PutTableGcReq {
    meta,
    catalog_epoch,
    ext_li,
    expected_table_version,
    bump_schema_ver,
    mut task_li,
  } = req;
  let backend = catalog.backend();
  let db_row_key = db_key(meta.org_id.get(), meta.db_id.get());
  let obj = obj_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let ver_key = schema_ver_key(meta.org_id.get(), meta.db_id.get());
  let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
  let max_attempts = if bump_schema_ver {
    SCHEMA_CAS_RETRY_CNT
  } else {
    1
  };

  for attempt in 0..max_attempts {
    let start_ts = backend.tso().await?;
    for task in &mut task_li {
      task.drop_start_ts = start_ts;
    }
    let key_li = if bump_schema_ver {
      vec![db_row_key.clone(), obj.clone(), ver_key.clone()]
    } else {
      vec![db_row_key.clone(), obj.clone()]
    };
    // Read the database row, descriptor header, and optional schema version at
    // `start_ts` so explicit CAS guards detect any prior overwrite or conflict.
    let raw_li = backend
      .get(GetReq {
        key_li,
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some("internal_ddl".into()),
      })
      .await?;
    let mut raw_iter = raw_li.into_iter();
    let db_raw = raw_iter.next().flatten();
    let obj_raw = raw_iter.next().flatten();
    let ver_raw = raw_iter.next().flatten();
    if db_raw.is_none() {
      return Err(Error::Catalog(Box::new(
        AnydbCatalogError::DatabaseNotFound {
          org_id: meta.org_id,
          db_id: meta.db_id,
        },
      )));
    }
    let observed = catalog.cache().observed_epoch(key);
    let obj_header = obj_raw.as_deref().map(ObjHeader::decode).transpose()?;
    let mut current_meta = None;
    let assertion = match (expected_table_version, obj_header) {
      (Some(expected), Some(header)) => {
        if header.table_version != expected || meta.table_version <= expected {
          return Err(Error::Catalog(Box::new(AnydbCatalogError::InvalidTable {
            reason: "concurrent ddl changed the table descriptor",
          })));
        }
        Assertion::Exist
      }
      (Some(_), None) => {
        return Err(Error::Catalog(Box::new(AnydbCatalogError::InvalidTable {
          reason: "table descriptor disappeared before its update",
        })));
      }
      (None, Some(header)) => {
        // Non-CAS extension rewrites persist the version the descriptor
        // already reached; a stale in-memory version must never lower it.
        if header.table_version > meta.table_version {
          let mut current = meta.clone();
          current.table_version = header.table_version;
          current_meta = Some(current);
        }
        Assertion::Exist
      }
      (None, None) => {
        if meta.table_version > 1 {
          return Err(Error::Catalog(Box::new(AnydbCatalogError::InvalidTable {
            reason: "table descriptor disappeared before its update",
          })));
        }
        Assertion::NotExist
      }
    };
    let meta = current_meta.as_ref().unwrap_or(meta);
    // The persisted epoch survives process restarts and peer writes, so it is
    // the authoritative floor of this rewrite; the caller's epoch only seeds it.
    // A live descriptor never carries epoch zero: the invalidation stream
    // reserves zero for a deleted table.
    let next_epoch = catalog_epoch
      .max(obj_header.map_or(0, |header| header.catalog_epoch))
      .max(1);
    let encoded_ext = meta.encode_with_ext(next_epoch, ext_li)?;
    let name_key = meta_name_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      CatalogNameKind::Table,
      meta.name.as_str(),
    );
    let mut mutation_li = vec![
      MutationEntry::lock(&db_row_key),
      MutationEntry::put(&obj, &encoded_ext).with_assertion(assertion),
      MutationEntry::put(&name_key, &meta.table_id.get().to_be_bytes()),
    ];
    if let Some(raw) = obj_raw.as_deref() {
      let old_meta = TableMeta::decode(raw)?;
      let old_name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        CatalogNameKind::Table,
        old_meta.name.as_str(),
      );
      if old_name_key != name_key {
        mutation_li.push(MutationEntry::delete(&old_name_key));
      }
    }
    if meta.pg_oid != 0 {
      mutation_li.push(MutationEntry::put(
        &oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
    if bump_schema_ver {
      // The publish entry plans the per-database version, the cluster epoch and
      // the diff in one CAS-arbitrated batch, so a change can never reuse an
      // epoch another writer already took.
      let state = SchemaVerState::decode(ver_raw.as_deref())?;
      let publish = schema_publish_li(SchemaPublishReq {
        org_id: meta.org_id,
        db_id: meta.db_id,
        schema_id: meta.schema_id,
        table_id: meta.table_id,
        kind: SchemaDiffKind::Alter,
        start_ts,
        state,
      })?;
      mutation_li.extend(publish.mutation_li);
    }
    for task in &mut task_li {
      push_open_task(&mut mutation_li, backend.keyspace(), task)?;
    }
    match commit_mutation_li_at(backend, start_ts, mutation_li, &obj, budget, "internal_ddl").await
    {
      Ok(commit_ts) => {
        for task in &mut task_li {
          task.drop_ts = commit_ts;
        }
        let _ = catalog
          .cache()
          .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
        return Ok(PutTableGcOutcome {
          commit_ts,
          catalog_epoch: next_epoch,
          task_li,
        });
      }
      Err(err) if bump_schema_ver && attempt + 1 < max_attempts && is_cas_conflict(&err) => {
        hio::maybe_yield().await;
      }
      Err(err) => return Err(Error::Kv(Box::new(err))),
    }
  }
  Err(Error::Catalog(Box::new(AnydbCatalogError::InvalidTable {
    reason: "schema version CAS retry limit exhausted",
  })))
}

/// Appends the open task row with its not-exist assertion.
pub(super) fn push_open_task(
  mutation_li: &mut Vec<MutationEntry>,
  keyspace: &KeyspaceCodec,
  task: &mut GcTask,
) -> Result<()> {
  task.stamp_keyspace(keyspace, KeyspaceSlot::Engine(EngineKind::Pg));
  let key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
  mutation_li.push(MutationEntry::put(&key, &task.encode()?).with_assertion(Assertion::NotExist));
  Ok(())
}
