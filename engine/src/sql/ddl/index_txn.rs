//! In-transaction `CREATE INDEX` backfill and catalog descriptor staging.
//!
//! Plain B-tree indexes (including unique, `INCLUDE`, expression, partial, and
//! partitioned tables) delegate directly to [`DdlExecutor::create_index_in_txn`],
//! while GIN indexes write sharded postings and metadata mutations inside the
//! same caller [`SqlTxn`] so `COMMIT` and `ROLLBACK` remain atomic.

use anydb_base::{DatabaseId, tso_physical_ms};
use anydb_catalog::{
  CatalogMutation, CatalogOp, SchemaDiffKind, SchemaPublishReq, SchemaVerState, TableMeta,
  obj_key, schema_publish_li, schema_ver_key,
};
use anydb_ddl::{DdlCall, Error as DdlError, TxnIndexReq};
use anydb_fts::store::KvGinStore;
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_store::{Error as StoreError, LocalKeyState, SqlTxn, TableStore};

use super::{
  alter_object::remap_index_for_child,
  index_build::register_gin_index,
  prelude::*,
};
use crate::{
  engine::OrgId,
  sql::{
    dml_host::scan::TablePageCursor,
    plane::{IndexUndoLog, PendingIndexUndo},
  },
};

/// Evicts a transaction-local GIN registration if the statement aborts before completion.
struct GinRegistrationGuard<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  index_name: &'a str,
  table_id: u64,
  armed: bool,
}

impl<B: KvStore + Clone + 'static> Drop for GinRegistrationGuard<'_, B> {
  fn drop(&mut self) {
    if self.armed {
      let _removed = self
        .engine
        .tier2
        .drop_gin_by_name(self.index_name, |tid| tid == self.table_id);
    }
  }
}

/// Projects only the table columns feeding the table's registered GIN indexes.
struct GinProjection {
  col_li: Vec<ColId>,
  col_pos_li: Vec<(ColId, usize)>,
}

fn gin_projection(
  table_meta: &TableMeta,
  target_meta: &TableMeta,
  parent_col_li: &[ColId],
) -> GinProjection {
  let mut col_li = Vec::with_capacity(parent_col_li.len());
  let mut col_pos_li = Vec::with_capacity(parent_col_li.len());
  for &parent_col_id in parent_col_li {
    let child_col_id = if target_meta.table_id == table_meta.table_id {
      Some(parent_col_id)
    } else {
      table_meta.column(parent_col_id).and_then(|pcol| {
        target_meta
          .column_li
          .iter()
          .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
          .map(|ccol| ccol.col_id)
      })
    };
    let Some(child_col_id) = child_col_id else {
      continue;
    };
    let pos = col_li.len();
    col_li.push(child_col_id);
    col_pos_li.push((parent_col_id, pos));
  }
  GinProjection { col_li, col_pos_li }
}

/// Translates one DDL in-transaction failure into its PostgreSQL diagnostic.
fn ddl_index_diag(err: DdlError, index_name: &str) -> Box<PgDiag> {
  match err {
    DdlError::UniqueViolation(_) => pg_error(
      SQLSTATE_UNIQUE_VIOLATION,
      format!("could not create unique index \"{index_name}\""),
    ),
    other => pg_error(other.sqlstate(), other.to_string()),
  }
}

/// Applies one catalog mutation inside `txn` without losing prior local preconditions.
fn apply_catalog_mutation_in_sql_txn<B: KvStore>(
  txn: &mut SqlTxn<B>,
  mutation: &CatalogMutation,
) -> anydb_store::Result<()> {
  let local = txn.local_key_state(&mutation.key);
  let drop_cond = local == LocalKeyState::Occupied
    || (local == LocalKeyState::Deleted && mutation.cond == WriteCond::IfAbsent);
  match &mutation.op {
    CatalogOp::Put(val) => {
      if drop_cond || mutation.cond == WriteCond::None {
        txn.put(&mutation.key, val)
      } else {
        txn.put_with_cond(&mutation.key, val, mutation.cond)
      }
    }
    CatalogOp::Delete => {
      if drop_cond || mutation.cond == WriteCond::None {
        txn.delete(&mutation.key)
      } else {
        txn.delete_with_cond(&mutation.key, mutation.cond)
      }
    }
    CatalogOp::Lock | CatalogOp::SharedLock => Err(StoreError::Unsupported(
      "lock catalog op is unsupported inside SqlTxn",
    )),
  }
}

/// Publishes one `IndexMeta` (`IndexState::Public`) onto `meta`'s descriptor inside `txn`.
async fn publish_index_meta_in_txn<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  meta: &TableMeta,
  mut index: IndexMeta,
) -> PgResult<TableMeta> {
  let obj = obj_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let raw = txn
    .get(&obj)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", meta.name.as_str()),
      )
    })?;
  let (mut current, ext_li, epoch) =
    TableMeta::decode_with_ext_epoch(&raw).map_err(catalog_diag)?;
  index.state = IndexState::Public;
  current.index_li.push(index);
  current.table_version = current.table_version.saturating_add(1);
  let ver_key = schema_ver_key(current.org_id.get(), current.db_id.get());
  let db_raw = txn
    .get(&ver_key)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let state = SchemaVerState::decode(db_raw.as_deref()).map_err(catalog_diag)?;
  let publish = schema_publish_li(SchemaPublishReq {
    org_id: current.org_id,
    db_id: current.db_id,
    schema_id: current.schema_id,
    table_id: current.table_id,
    kind: SchemaDiffKind::Alter,
    start_ts: txn.start_ts(),
    state,
  })
  .map_err(catalog_diag)?;
  for mutation in &publish.mutation_li {
    apply_catalog_mutation_in_sql_txn(txn, mutation)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  }
  let encoded = current
    .encode_with_ext(epoch.max(1), &ext_li)
    .map_err(catalog_diag)?;
  let obj_mutation = CatalogMutation::put(&obj, &encoded).with_cond(WriteCond::IfPresent);
  apply_catalog_mutation_in_sql_txn(txn, &obj_mutation)
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  Ok(current)
}

/// Inputs of one in-transaction `CREATE INDEX` run.
pub(super) struct TxnIndexBuildReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) index_undo_li: Option<&'a IndexUndoLog>,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: hio_sync::AbortToken,
  pub(super) table_meta: &'a TableMeta,
  pub(super) target_meta_li: &'a [TableMeta],
  pub(super) new_index: &'a IndexMeta,
  pub(super) index_name: &'a str,
  pub(super) gin_cfg: TsConfig,
  pub(super) gin_expression: bool,
  pub(super) gin_registrable: bool,
  pub(super) is_gin: bool,
  pub(super) is_partitioned: bool,
}

/// Executes an explicit-transaction `CREATE INDEX` inside the caller's `SqlTxn`.
pub(super) async fn run_index_in_txn<B: KvStore + Clone + 'static>(
  req: TxnIndexBuildReq<'_, B>,
) -> PgResult<()> {
  let TxnIndexBuildReq {
    engine,
    auth,
    txn,
    index_undo_li,
    budget,
    abort,
    table_meta,
    target_meta_li,
    new_index,
    index_name,
    gin_cfg,
    gin_expression,
    gin_registrable,
    is_gin,
    is_partitioned,
  } = req;
  let Some(txn_rc) = txn else {
    return Err(internal("in-transaction index build requires a transaction"));
  };
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let mut gin_guard = GinRegistrationGuard {
    engine,
    index_name,
    table_id: table_meta.table_id.get(),
    armed: false,
  };
  let mut updated_metas: Vec<TableMeta> = Vec::with_capacity(target_meta_li.len() + 1);
  if is_gin {
    if gin_registrable {
      register_gin_index(
        engine,
        table_meta,
        new_index,
        index_name,
        gin_cfg,
        gin_expression,
      )?;
      gin_guard.armed = true;
    }
    let mut guard = txn_rc.lock().await;
    if gin_registrable {
      let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
      let tso_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
      let gin_ctx = GinWriteCtx {
        org_id,
        db_id,
        tso_ms,
        budget,
      };
      engine.track_gin_sidecars(&mut guard, table_meta.table_id.get());
      let gin_col_li = engine.tier2.gin_col_id_li(table_meta.table_id.get());
      for target_meta in target_meta_li {
        let target_store =
          TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
        let gin_proj = gin_projection(table_meta, target_meta, &gin_col_li);
        let mut cursor = TablePageCursor::new();
        loop {
          let Some(page) = cursor
            .next_page(&mut guard, &target_store, &gin_proj.col_li)
            .await?
          else {
            break;
          };
          let mut op_li = Vec::with_capacity(page.len());
          for (handle, val_li) in page {
            if let Some(op) = engine.tier2.gin_op_upsert(
              table_meta.table_id.get(),
              &handle,
              &val_li,
              &gin_proj.col_pos_li,
            ) {
              op_li.push(op);
            }
          }
          if !op_li.is_empty() {
            let mut store = KvGinStore::new(&mut guard);
            engine
              .tier2
              .gin_apply_op_li(&mut store, &alloc, gin_ctx, op_li)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
          }
        }
      }
    }
    for target_meta in target_meta_li {
      let target_idx = if target_meta.table_id == table_meta.table_id {
        new_index.clone()
      } else {
        remap_index_for_child(table_meta, target_meta, new_index, None)?
      };
      updated_metas.push(publish_index_meta_in_txn(&mut guard, target_meta, target_idx).await?);
    }
    if is_partitioned {
      updated_metas
        .push(publish_index_meta_in_txn(&mut guard, table_meta, new_index.clone()).await?);
    }
  } else {
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let call = DdlCall {
      budget,
      abort: &abort,
    };
    let mut guard = txn_rc.lock().await;
    for target_meta in target_meta_li {
      let target_idx = if target_meta.table_id == table_meta.table_id {
        new_index.clone()
      } else {
        remap_index_for_child(table_meta, target_meta, new_index, None)?
      };
      let report = executor
        .create_index_in_txn(
          &mut guard,
          TxnIndexReq {
            meta: target_meta,
            index: target_idx,
            handle_col: handle_col(target_meta),
            batch: 1_024,
          },
          call,
        )
        .await
        .map_err(|err| ddl_index_diag(err, index_name))?;
      updated_metas.push(report.meta);
    }
    if is_partitioned {
      let parent_meta = if table_meta.column_li.is_empty() {
        publish_index_meta_in_txn(&mut guard, table_meta, new_index.clone()).await?
      } else {
        executor
          .create_index_in_txn(
            &mut guard,
            TxnIndexReq {
              meta: table_meta,
              index: new_index.clone(),
              handle_col: handle_col(table_meta),
              batch: 1_024,
            },
            call,
          )
          .await
          .map_err(|err| ddl_index_diag(err, index_name))?
          .meta
      };
      updated_metas.push(parent_meta);
    }
  }

  let prev_tables: Vec<EmbedTable> = {
    let dir = engine.catalog.dir.borrow();
    updated_metas
      .iter()
      .filter_map(|meta| dir.table_by_id(org_id, db_id, meta.table_id).cloned())
      .collect()
  };
  if let Some(undo_li) = index_undo_li {
    undo_li.borrow_mut().push(PendingIndexUndo {
      org_id,
      db_id,
      prev_tables,
      gin_drop: (is_gin && gin_registrable)
        .then(|| (table_meta.table_id.get(), index_name.to_owned())),
    });
  }
  for meta in updated_metas {
    engine.catalog.kv.cache().remove(TableKey::new(
      org_id,
      db_id,
      meta.schema_id,
      meta.table_id,
    ));
    if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
      org_id,
      db_id,
      meta.schema_id,
      meta.name.as_str(),
    ) {
      embed.meta = meta.clone();
    }
    engine.evict_table_store(&meta);
  }
  gin_guard.armed = false;
  Ok(())
}
