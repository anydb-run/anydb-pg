//! In-transaction `CREATE INDEX` backfill and catalog descriptor staging.
//!
//! Plain B-tree indexes (including unique, `INCLUDE`, expression, partial, and
//! partitioned tables) backfill inside the caller [`SqlTxn`] via
//! [`TableStore::prepare_backfill`] and [`TableStore::backfill_index_page`],
//! while GIN indexes write sharded postings and metadata mutations inside the
//! same caller [`SqlTxn`] so `COMMIT` and `ROLLBACK` remain atomic.

use core::cell::RefCell;

use anydb_base::{DatabaseId, tso_physical_ms};
use anydb_catalog::{
  CatalogMutation, CatalogOp, SchemaDiffKind, SchemaFence, SchemaPublishReq, SchemaVerState,
  TableMeta, obj_key, schema_publish_li, schema_ver_key,
};
use anydb_fts::store::KvGinStore;
use anydb_index::Error as IndexError;
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_store::{Error as StoreError, LocalKeyState, SqlTxn, TableStore};
use hio_sync::AbortToken;

use super::{alter_object::remap_index_for_child, index_build::build_gin_spec, prelude::*};
use crate::{
  engine::OrgId,
  sql::{
    dml_host::scan::TablePageCursor,
    plane::{IndexOverlayHandle, StagedIndexStep},
  },
  tier2::{GinEntry, GinKey, GinOp, GinPending, build_gin_entry},
};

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

/// Translates one B-tree in-transaction backfill error into its PostgreSQL diagnostic.
fn txn_index_store_diag(err: StoreError, index_name: &str) -> Box<PgDiag> {
  match err {
    StoreError::Index(IndexError::UniqueViolation(_)) => pg_error(
      SQLSTATE_UNIQUE_VIOLATION,
      format!("could not create unique index \"{index_name}\""),
    ),
    other => store_diag(other),
  }
}

fn btree_backfill_projection(
  meta: &TableMeta,
  index: &IndexMeta,
  store: &TableStore,
) -> PgResult<Vec<ColId>> {
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return Ok(store.full_projection());
  }
  let mut out = Vec::with_capacity(index.key_col_li.len() + index.include_col_li.len());
  for col_id in index.key_col_li.iter().chain(index.include_col_li.iter()) {
    let Some(col) = meta.column(*col_id) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        "index column is not part of the table",
      ));
    };
    if col.dropped {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "cannot index a dropped column",
      ));
    }
    if !out.contains(col_id) {
      out.push(*col_id);
    }
  }
  out.sort_unstable_by_key(|col_id| col_id.get());
  Ok(out)
}

async fn backfill_btree_index_in_txn<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  meta: &TableMeta,
  mut index: IndexMeta,
  index_name: &str,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> PgResult<TableMeta> {
  if abort.is_aborted() {
    return Err(pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(store_diag(StoreError::Timeout(kind)));
  }
  if txn.is_flushed() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "in-transaction index backfill cannot run after a pipelined flush",
    ));
  }
  if !matches!(index.kind, IndexKind::BTree) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "in-transaction index backfill supports B-tree indexes only",
    ));
  }

  let pinned_rc_snapshot = txn.isolation().is_read_committed() && !txn.has_stmt_snapshot();
  if pinned_rc_snapshot {
    txn.begin_stmt_snapshot().await.map_err(store_diag)?;
  }
  let sp_name = format!("__anydb_ddl_idx_sp_{}", txn.depth());
  if let Err(err) = txn.savepoint(&sp_name).map_err(store_diag) {
    if pinned_rc_snapshot {
      txn.end_stmt_snapshot();
    }
    return Err(err);
  }

  let outcome: PgResult<TableMeta> = async {
    index.state = IndexState::Public;
    let store = TableStore::new(meta.clone(), handle_col(meta)).map_err(store_diag)?;
    let spec = store.prepare_backfill(&index).map_err(store_diag)?;
    let projection = btree_backfill_projection(meta, &index, &store)?;
    let mut cursor = TablePageCursor::new();
    loop {
      if abort.is_aborted() {
        return Err(pg_error(
          SQLSTATE_QUERY_CANCELED,
          "canceling statement due to user request",
        ));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(store_diag(StoreError::Timeout(kind)));
      }
      let Some(row_li) = cursor.next_page(txn, &store, &projection).await? else {
        break;
      };
      store
        .backfill_index_page(txn, &spec, &projection, row_li)
        .await
        .map_err(|err| txn_index_store_diag(err, index_name))?;
      hio::maybe_yield().await;
    }
    publish_index_meta_in_txn(txn, meta, index).await
  }
  .await;

  if pinned_rc_snapshot {
    txn.end_stmt_snapshot();
  }
  match outcome {
    Ok(updated_meta) => {
      txn.release_savepoint(&sp_name).map_err(store_diag)?;
      Ok(updated_meta)
    }
    Err(err) => {
      if let Err(rb_err) = txn.rollback_to_savepoint(&sp_name).await {
        log::warn!("in-txn index backfill savepoint rollback failed: {rb_err}");
      } else if let Err(rel_err) = txn.release_savepoint(&sp_name) {
        log::warn!("in-txn index backfill savepoint release failed: {rel_err}");
      }
      Err(err)
    }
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
  pub(super) index_overlay: Option<&'a IndexOverlayHandle>,
  pub(super) gin_pending: Option<&'a Rc<RefCell<GinPending>>>,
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

/// Builds a backfill `GinOp::Upsert` targeting one staged GIN column.
fn staged_gin_upsert(
  table_id: u64,
  handle: &anydb_index::Handle,
  row: &[OwnedDatum],
  col_pos_li: &[(ColId, usize)],
  col_id: ColId,
) -> Option<GinOp> {
  let (_, ord) = col_pos_li.iter().find(|(cid, _)| *cid == col_id)?;
  let Some(OwnedDatum::Text(text)) = row.get(*ord) else {
    return None;
  };
  Some(GinOp::Upsert {
    table_id,
    handle: handle.clone(),
    text_li: vec![(col_id, text.to_string())],
  })
}

/// Executes an explicit-transaction `CREATE INDEX` inside the caller's `SqlTxn`.
///
/// Metadata descriptors and GIN registrations remain private to `TxnPlane`
/// until `COMMIT`, so concurrent sessions never see uncommitted indexes and
/// rollbacks never touch the shared directory or Tier-2 registries.
pub(super) async fn run_index_in_txn<B: KvStore + Clone + 'static>(
  req: TxnIndexBuildReq<'_, B>,
) -> PgResult<()> {
  let TxnIndexBuildReq {
    engine,
    auth,
    txn,
    index_overlay,
    gin_pending,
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
    return Err(internal(
      "in-transaction index build requires a transaction",
    ));
  };
  let Some(overlay_handle) = index_overlay else {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "CREATE INDEX cannot run in this nested transaction context",
    ));
  };
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let mut staged_gin: Option<(GinKey, GinEntry)> = None;
  let mut updated_metas: Vec<TableMeta> = Vec::with_capacity(target_meta_li.len() + 1);
  if is_gin {
    if gin_registrable {
      let spec = build_gin_spec(table_meta, new_index, index_name, gin_cfg, gin_expression)?;
      staged_gin =
        Some(build_gin_entry(spec).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?);
    }
    let mut guard = txn_rc.lock().await;
    if let Some((gin_key, gin_entry)) = staged_gin.as_ref() {
      let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
      let tso_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
      let gin_ctx = GinWriteCtx {
        org_id,
        db_id,
        tso_ms,
        budget,
      };
      engine.track_gin_sidecars(&mut guard, table_meta.table_id.get());
      let gin_col_li = [gin_entry.col_id];
      let staged_slice = [(*gin_key, gin_entry.clone())];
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
            if let Some(op) = staged_gin_upsert(
              table_meta.table_id.get(),
              &handle,
              &val_li,
              &gin_proj.col_pos_li,
              gin_entry.col_id,
            ) {
              op_li.push(op);
            }
          }
          if !op_li.is_empty() {
            let mut store = KvGinStore::new(&mut guard);
            engine
              .tier2
              .gin_apply_op_li_with_staged(&mut store, &alloc, gin_ctx, op_li, &staged_slice)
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
    let mut guard = txn_rc.lock().await;
    for target_meta in target_meta_li {
      let target_idx = if target_meta.table_id == table_meta.table_id {
        new_index.clone()
      } else {
        remap_index_for_child(table_meta, target_meta, new_index, None)?
      };
      updated_metas.push(
        backfill_btree_index_in_txn(
          &mut guard,
          target_meta,
          target_idx,
          index_name,
          budget,
          &abort,
        )
        .await?,
      );
    }
    if is_partitioned {
      let parent_meta = if table_meta.column_li.is_empty() {
        publish_index_meta_in_txn(&mut guard, table_meta, new_index.clone()).await?
      } else {
        backfill_btree_index_in_txn(
          &mut guard,
          table_meta,
          new_index.clone(),
          index_name,
          budget,
          &abort,
        )
        .await?
      };
      updated_metas.push(parent_meta);
    }
  }

  let base_fences = {
    let overlay = overlay_handle.borrow();
    let dir = engine.catalog.dir.borrow();
    updated_metas
      .iter()
      .filter(|meta| !overlay.has_base_fence(meta.table_id))
      .filter_map(|meta| {
        dir
          .table_by_id(org_id, db_id, meta.table_id)
          .map(|embed| (meta.table_id, SchemaFence::from_meta(&embed.meta)))
      })
      .collect()
  };
  if let Some(staged) = staged_gin
    && let Some(pending) = gin_pending
  {
    pending.borrow_mut().stage_gin(staged);
  }
  overlay_handle.borrow_mut().push(StagedIndexStep {
    org_id,
    db_id,
    base_fences,
    metas: updated_metas,
  });
  Ok(())
}
