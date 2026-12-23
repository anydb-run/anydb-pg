//! Row rekeying for primary-key backfills.

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::hnsw_intent_key;
use anydb_fts::store::KvGinStore;
use anydb_index::NodeWrite;

use super::{resolve::scan_rows_with_ctx, *};
use crate::{
  engine,
  sql::{dml_host::clear_hnsw_intent_li},
  tier2::GinOp,
};

/// Nodes merged per bounded post-commit HNSW flush step.
const HNSW_FLUSH_BATCH: usize = 256;

/// Shared engine, session and table context of one rekey operation.
struct RekeyCtx<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  meta: &'a TableMeta,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> Clone for RekeyCtx<'_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore + Clone + 'static> Copy for RekeyCtx<'_, B> {}

/// Root table descriptor owning shared HNSW indexes of a table or partition.
fn hnsw_root_meta(
  engine: &EngineCtx<impl KvStore + Clone + 'static>,
  meta: &TableMeta,
) -> TableMeta {
  let tier2 = &engine.tier2;
  let (org_id, db_id) = (meta.org_id, meta.db_id);
  let mut root = meta.clone();
  for _ in 0..64 {
    let Some(parent_id) = tier2.parent_of_child(org_id, db_id, root.table_id) else {
      break;
    };
    let parent = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(org_id, db_id, parent_id)
      .map(|embed| embed.meta.clone());
    let Some(parent) = parent else {
      break;
    };
    root = parent;
  }
  root
}

/// Maps a root HNSW column id to the matching column id on a leaf partition.
fn root_col_for_leaf(meta: &TableMeta, root: &TableMeta, col_id: ColId) -> Option<ColId> {
  if meta.table_id == root.table_id {
    return Some(col_id);
  }
  let name = root.column(col_id)?.name.as_str();
  meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
    .map(|col| col.col_id)
}

/// Whether the table or its owning partition root carries an HNSW index.
fn has_hnsw(engine: &EngineCtx<impl KvStore + Clone + 'static>, meta: &TableMeta) -> bool {
  let root = hnsw_root_meta(engine, meta);
  root
    .index_li
    .iter()
    .any(|idx| matches!(idx.kind, IndexKind::Hnsw { .. }) && idx.state.maintains_write())
}

/// Rejects primary-key rekeys on HNSW-indexed tables inside explicit transactions.
fn reject_explicit_hnsw_rekey<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  old_meta: &TableMeta,
  new_meta: &TableMeta,
) -> PgResult<()> {
  let explicit = bridge.is_some_and(|bridge| bridge.explicit_txn);
  if explicit && (has_hnsw(engine, old_meta) || has_hnsw(engine, new_meta)) {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "primary-key rekey on a table with an HNSW index cannot run inside a transaction block",
    ));
  }
  Ok(())
}

/// HNSW index identities owned by one table descriptor.
fn hnsw_index_id_li(meta: &TableMeta) -> Vec<u64> {
  meta
    .index_li
    .iter()
    .filter(|idx| matches!(idx.kind, IndexKind::Hnsw { .. }))
    .map(|idx| idx.index_id.get())
    .collect()
}

/// Marker key of one `(table, index, handle)` HNSW synchronization intent.
fn hnsw_marker_key(
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: u64,
  index_id: u64,
  handle: &Handle,
) -> Vec<u8> {
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  let raw = handle.encode_handle();
  hnsw_intent_key(org_id.get(), db_id.get(), table_id, index_id, space, &raw)
}

/// All marker keys of one rekey across the table's owning root HNSW indexes.
fn hnsw_rekey_marker_li(
  engine: &EngineCtx<impl KvStore + Clone + 'static>,
  org_id: OrgId,
  db_id: DatabaseId,
  meta: &TableMeta,
  handle_pair_li: &[(Handle, Handle)],
) -> Vec<Vec<u8>> {
  let root = hnsw_root_meta(engine, meta);
  let table_id = root.table_id.get();
  let index_id_li = hnsw_index_id_li(&root);
  let mut out = Vec::new();
  for index_id in index_id_li {
    for (old_handle, new_handle) in handle_pair_li {
      if old_handle == new_handle {
        continue;
      }
      out.push(hnsw_marker_key(
        org_id, db_id, table_id, index_id, old_handle,
      ));
      out.push(hnsw_marker_key(
        org_id, db_id, table_id, index_id, new_handle,
      ));
    }
  }
  out
}

/// Stages rekey recovery intents inside the main-table commit transaction.
fn stage_rekey_hnsw_intent_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  txn: &mut SqlTxn<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  handle_pair_li: &[(Handle, Handle)],
) -> PgResult<()> {
  let marker_li = hnsw_rekey_marker_li(
    engine,
    engine::OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta,
    handle_pair_li,
  );
  if marker_li.is_empty() {
    return Ok(());
  }
  let version = txn.start_ts().to_be_bytes();
  for key in marker_li {
    txn.put(&key, &version).map_err(store_diag)?;
  }
  Ok(())
}

/// Rebuilds one GIN document's handle after a primary-key change.
///
/// All old handles are deleted before any new one is upserted so crossed
/// handles (a new handle equal to another row's old handle) never remove a
/// freshly written document.
async fn rekey_gin_in_txn<B: KvStore + Clone + 'static>(
  ctx: RekeyCtx<'_, B>,
  row_li: &[ChildRowPair],
  handle_pair_li: &[(Handle, Handle)],
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let RekeyCtx {
    engine,
    auth,
    meta,
    budget,
  } = ctx;
  let table_id = meta.table_id.get();
  let col_li = engine.tier2.gin_col_id_li(table_id);
  if col_li.is_empty() {
    return Ok(());
  }
  let mut op_li = Vec::with_capacity(handle_pair_li.len().saturating_mul(2));
  for (old_handle, new_handle) in handle_pair_li {
    if old_handle != new_handle {
      op_li.push(GinOp::Delete {
        table_id,
        handle: old_handle.clone(),
      });
    }
  }
  for ((_, val_li), (old_handle, new_handle)) in row_li.iter().zip(handle_pair_li) {
    if old_handle == new_handle {
      continue;
    }
    let mut text_li = Vec::new();
    for (cid, val) in val_li {
      if col_li.contains(cid)
        && let OwnedDatum::Text(text) = val
      {
        text_li.push((*cid, text.to_string()));
      }
    }
    if !text_li.is_empty() {
      op_li.push(GinOp::Upsert {
        table_id,
        handle: new_handle.clone(),
        text_li,
      });
    }
  }
  if op_li.is_empty() {
    return Ok(());
  }
  engine.track_gin_sidecars(txn, table_id);
  let tso_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let write_ctx = GinWriteCtx {
    org_id: engine::OrgId::new(auth.tenant_id.get()),
    db_id: DatabaseId::new(auth.db_id.get()),
    tso_ms,
    budget,
  };
  let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
  let mut store = KvGinStore::new(txn);
  engine
    .tier2
    .gin_apply_op_li(&mut store, &alloc, write_ctx, op_li)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
}

/// Moves every HNSW graph node of a rekeyed table from its old handle to its
/// new handle.
///
/// The graph cannot join `SqlTxn`, so this runs after the base-table
/// transaction committed (and explicit transaction blocks are rejected before
/// rekeying). All old nodes are tombstoned before any new node is written so
/// crossed handles never remove a node written for another row.
async fn rekey_hnsw_after_commit<B: KvStore + Clone + 'static>(
  ctx: RekeyCtx<'_, B>,
  row_li: &[ChildRowPair],
  handle_pair_li: &[(Handle, Handle)],
) -> PgResult<()> {
  let RekeyCtx {
    engine,
    auth,
    meta,
    budget,
  } = ctx;
  let root = hnsw_root_meta(engine, meta);
  let table_id = root.table_id.get();
  let target_set: HashSet<u64> = hnsw_index_id_li(&root).into_iter().collect();
  let mut key_li: Vec<(u64, u64)> = engine
    .tier2
    .hnsw_map
    .borrow()
    .iter()
    .filter(|((tid, iid), _)| *tid == table_id && target_set.contains(iid))
    .map(|(key, _)| *key)
    .collect();
  if key_li.is_empty() {
    return Ok(());
  }
  key_li.sort_unstable();
  let mut result: PgResult<()> = Ok(());
  for key in key_li {
    let Some((index, col_id)) = engine
      .tier2
      .hnsw_map
      .borrow()
      .get(&key)
      .map(|entry| (Rc::clone(&entry.index), entry.col_id))
    else {
      continue;
    };
    let mut index = index.lock().await;
    let step: PgResult<()> = async {
      for (old_handle, new_handle) in handle_pair_li {
        if old_handle == new_handle {
          continue;
        }
        if let Some(node) = index
          .node_of_handle(old_handle, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          index
            .mark_tombstone(node, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
      // Flush tombstones before binding new handles so old common-handle nodes
      // release their forward/reverse mapping rows before an implicit row id
      // claims the same numeric node id.
      while index
        .flush_delta(HNSW_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
      for ((_, val_li), (old_handle, new_handle)) in row_li.iter().zip(handle_pair_li) {
        if old_handle == new_handle {
          continue;
        }
        let Some(leaf_col_id) = root_col_for_leaf(meta, &root, col_id) else {
          continue;
        };
        let Some(vector) = val_li.iter().find_map(|(cid, val)| {
          if *cid != leaf_col_id {
            return None;
          }
          match val {
            OwnedDatum::Vector(vector) => Some(vector.as_slice()),
            _ => None,
          }
        }) else {
          continue;
        };
        let node = index
          .bind_node(new_handle, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        let write_li = [NodeWrite {
          node,
          vector,
          neighbor_li: &[],
        }];
        index
          .put_and_enqueue_batch(&write_li, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      }
      while index
        .flush_delta(HNSW_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
      Ok(())
    }
    .await;
    if let Err(err) = step {
      result = Err(err);
      break;
    }
  }
  if result.is_ok() {
    let marker_li = hnsw_rekey_marker_li(
      engine,
      engine::OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta,
      handle_pair_li,
    );
    clear_hnsw_intent_li(engine, &marker_li, budget).await?;
  }
  result
}

/// Inputs of one ATTACH PARTITION row rekey.
pub(in super::super) struct AttachRekeyReq<'a, 'b, B: KvStore + Clone + 'static> {
  pub(in super::super) engine: &'a EngineCtx<B>,
  pub(in super::super) auth: &'a SessionIdentity,
  pub(in super::super) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(in super::super) old_meta: &'a TableMeta,
  pub(in super::super) old_store: &'a TableStore,
  pub(in super::super) new_meta: &'a TableMeta,
  pub(in super::super) pk_col_li: &'a [ColId],
  pub(in super::super) row_li: &'a [ChildRowPair],
  pub(in super::super) budget: TimeoutBudget,
}

/// Rekeys attached partition rows through the shared two-phase path.
pub(in super::super) async fn rekey_attached_rows_with_ctx<B: KvStore + Clone + 'static>(
  req: AttachRekeyReq<'_, '_, B>,
) -> PgResult<()> {
  rekey_rows_with_ctx(RekeyRowsReq {
    engine: req.engine,
    auth: req.auth,
    bridge: req.bridge,
    old_meta: req.old_meta,
    old_store: req.old_store,
    new_meta: req.new_meta,
    pk_col_li: req.pk_col_li,
    row_li: req.row_li,
    budget: req.budget,
  })
  .await
}

pub(super) async fn rekey_rows_with_ctx<B: KvStore + Clone + 'static>(
  req: RekeyRowsReq<'_, '_, B>,
) -> PgResult<()> {
  let RekeyRowsReq {
    engine,
    auth,
    bridge,
    old_meta,
    old_store,
    new_meta,
    pk_col_li,
    row_li,
    budget,
  } = req;
  let new_store = TableStore::new(new_meta.clone(), handle_col(new_meta)).map_err(store_diag)?;
  let sec_spec_li = collect_btree_sec_specs(old_meta, new_meta)?;
  reject_explicit_hnsw_rekey(engine, bridge, old_meta, new_meta)?;
  if let Some(bridge) = bridge
    && bridge.explicit_txn
  {
    let mut txn = bridge.txn.lock().await;
    apply_rekey_in_txn(
      engine,
      auth,
      budget,
      ApplyRekeyReq {
        old_store,
        new_meta,
        new_store: &new_store,
        pk_col_li,
        row_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut txn,
    )
    .await?;
  } else {
    let cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_owner(Some(auth.principal_id.get()));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    engine.attach_txid_allocator(&mut eph, new_meta.org_id, new_meta.db_id);
    let handle_pair_li = apply_rekey_in_txn(
      engine,
      auth,
      budget,
      ApplyRekeyReq {
        old_store,
        new_meta,
        new_store: &new_store,
        pk_col_li,
        row_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut eph,
    )
    .await?;
    stage_rekey_hnsw_intent_li(engine, &mut eph, auth, new_meta, &handle_pair_li)?;
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    rekey_hnsw_after_commit(
      RekeyCtx {
        engine,
        auth,
        meta: new_meta,
        budget,
      },
      row_li,
      &handle_pair_li,
    )
    .await?;
  }
  Ok(())
}

pub(in crate::sql::ddl) async fn rekey_back_to_implicit<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B>>,
  pk_meta: &TableMeta,
  implicit_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  reject_explicit_hnsw_rekey(engine, bridge, pk_meta, implicit_meta)?;
  let pk_store = TableStore::new(pk_meta.clone(), handle_col(pk_meta)).map_err(store_diag)?;
  let implicit_store =
    TableStore::new(implicit_meta.clone(), handle_col(implicit_meta)).map_err(store_diag)?;
  let full_proj = pk_store.full_projection();
  let row_li = scan_rows_with_ctx(engine, bridge, &pk_store, &full_proj, budget).await?;
  if row_li.is_empty() {
    return Ok(());
  }
  let mut row_id_li = Vec::with_capacity(row_li.len());
  for _ in 0..row_li.len() {
    row_id_li.push(
      engine
        .alloc_row_id(implicit_meta.org_id, implicit_meta.db_id, budget)
        .await
        .map_err(store_diag)?,
    );
  }
  let sec_spec_li = collect_btree_sec_specs(pk_meta, implicit_meta)?;
  if let Some(bridge) = bridge
    && bridge.explicit_txn
  {
    let mut txn = bridge.txn.lock().await;
    apply_rekey_back_in_txn(
      ApplyRekeyBackReq {
        ctx: RekeyCtx {
          engine,
          auth,
          meta: implicit_meta,
          budget,
        },
        pk_store: &pk_store,
        implicit_store: &implicit_store,
        row_li: &row_li,
        row_id_li: &row_id_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut txn,
    )
    .await?;
  } else {
    let cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_owner(Some(auth.principal_id.get()));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    engine.attach_txid_allocator(&mut eph, implicit_meta.org_id, implicit_meta.db_id);
    let handle_pair_li = apply_rekey_back_in_txn(
      ApplyRekeyBackReq {
        ctx: RekeyCtx {
          engine,
          auth,
          meta: implicit_meta,
          budget,
        },
        pk_store: &pk_store,
        implicit_store: &implicit_store,
        row_li: &row_li,
        row_id_li: &row_id_li,
        sec_spec_li: &sec_spec_li,
      },
      &mut eph,
    )
    .await?;
    stage_rekey_hnsw_intent_li(engine, &mut eph, auth, pk_meta, &handle_pair_li)?;
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    rekey_hnsw_after_commit(
      RekeyCtx {
        engine,
        auth,
        meta: pk_meta,
        budget,
      },
      &row_li,
      &handle_pair_li,
    )
    .await?;
  }
  Ok(())
}

pub(super) struct ApplyRekeyBackReq<'a, B: KvStore + Clone + 'static> {
  ctx: RekeyCtx<'a, B>,
  pk_store: &'a TableStore,
  implicit_store: &'a TableStore,
  row_li: &'a [ChildRowPair],
  row_id_li: &'a [i64],
  sec_spec_li: &'a [(IndexSpec, IndexSpec)],
}

pub(super) async fn apply_rekey_back_in_txn<B: KvStore + Clone + 'static>(
  req: ApplyRekeyBackReq<'_, B>,
  txn: &mut SqlTxn<B>,
) -> PgResult<Vec<(Handle, Handle)>> {
  let ApplyRekeyBackReq {
    ctx,
    pk_store,
    implicit_store,
    row_li,
    row_id_li,
    sec_spec_li,
  } = req;
  // Resolve all handles before touching storage so a malformed key cannot
  // leave earlier rows deleted.
  let mut handle_pair_li = Vec::with_capacity(row_li.len());
  for ((raw_key, _), row_id) in row_li.iter().zip(row_id_li.iter().copied()) {
    let old_handle = pk_store.decode_row_handle(raw_key).map_err(store_diag)?;
    handle_pair_li.push((old_handle, Handle::Int(row_id)));
  }
  // Delete every old row and old index entry before writing any new one. The
  // old and new physical tables can share the same `phys_table_id`, and the
  // new row handle of one row may equal the old handle of another row (for
  // example when primary keys cross the implicit row ids), so a single
  // delete-then-insert loop would remove the row or index entry written for a
  // previously processed row.
  txn.ensure_write_xid().await.map_err(store_diag)?;
  for ((_, val_li), (old_handle, _)) in row_li.iter().zip(&handle_pair_li) {
    let _ = pk_store.delete(txn, old_handle).await.map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      delete_sec_li(txn, &idx_row, old_handle, sec_spec_li)?;
    }
  }
  for ((_, val_li), (_, new_handle)) in row_li.iter().zip(&handle_pair_li) {
    implicit_store
      .insert(txn, new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      put_sec_li(txn, &idx_row, new_handle, sec_spec_li)?;
    }
  }
  rekey_gin_in_txn(ctx, row_li, &handle_pair_li, txn).await?;
  Ok(handle_pair_li)
}

pub(in crate::sql::ddl) fn collect_btree_sec_specs(
  old_meta: &TableMeta,
  new_meta: &TableMeta,
) -> PgResult<Vec<(IndexSpec, IndexSpec)>> {
  let mut sec_spec_li = Vec::new();
  for old_idx in &old_meta.index_li {
    if !old_idx.is_btree() || (old_idx.key_col_li.is_empty() && old_idx.expr_raw.is_none()) {
      continue;
    }
    if let Some(new_idx) = new_meta
      .index_li
      .iter()
      .find(|idx| idx.index_id == old_idx.index_id)
    {
      sec_spec_li.push((
        compile_index_spec(old_meta, old_idx)?,
        compile_index_spec(new_meta, new_idx)?,
      ));
    }
  }
  Ok(sec_spec_li)
}

pub(in crate::sql::ddl) async fn apply_rekey_in_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  budget: TimeoutBudget,
  req: ApplyRekeyReq<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<Vec<(Handle, Handle)>> {
  let ApplyRekeyReq {
    old_store,
    new_meta,
    new_store,
    pk_col_li,
    row_li,
    sec_spec_li,
  } = req;
  // Resolve every old and new handle before mutating storage, then delete all
  // source rows and index entries before inserting any destination row. A
  // destination handle can collide with an unprocessed source handle on a
  // shared `phys_table_id`; interleaving delete and insert would let a later
  // delete remove the row or index entry written for an earlier row.
  let mut handle_pair_li = Vec::with_capacity(row_li.len());
  for (raw_key, val_li) in row_li {
    let old_handle = old_store.decode_row_handle(raw_key).map_err(store_diag)?;
    let mut pk_val_li = Vec::with_capacity(pk_col_li.len());
    for cid in pk_col_li {
      let val = val_li
        .iter()
        .find(|(id, _)| *id == *cid)
        .map(|(_, datum)| datum)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            "existing row is missing primary key column",
          )
        })?;
      pk_val_li.push(val);
    }
    let new_handle =
      encode_pk_handle_for_col_li(new_meta, pk_col_li, &pk_val_li).map_err(|err| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!("failed to encode primary key handle: {err}"),
        )
      })?;
    handle_pair_li.push((old_handle, new_handle));
  }
  txn.ensure_write_xid().await.map_err(store_diag)?;
  for ((_, val_li), (old_handle, _)) in row_li.iter().zip(&handle_pair_li) {
    let _ = old_store
      .delete(txn, old_handle)
      .await
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      delete_sec_li(txn, &idx_row, old_handle, sec_spec_li)?;
    }
  }
  for ((_, val_li), (_, new_handle)) in row_li.iter().zip(&handle_pair_li) {
    new_store
      .insert(txn, new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      put_sec_li(txn, &idx_row, new_handle, sec_spec_li)?;
    }
  }
  rekey_gin_in_txn(
    RekeyCtx {
      engine,
      auth,
      meta: new_meta,
      budget,
    },
    row_li,
    &handle_pair_li,
    txn,
  )
  .await?;
  Ok(handle_pair_li)
}

fn delete_sec_li<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  idx_row: &IndexRow,
  old_handle: &Handle,
  sec_spec_li: &[(IndexSpec, IndexSpec)],
) -> PgResult<()> {
  for (old_spec, _) in sec_spec_li {
    if let Some(old_entry) = old_spec
      .entry(idx_row, old_handle)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      txn.delete(&old_entry.key).map_err(store_diag)?;
    }
  }
  Ok(())
}

fn put_sec_li<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  idx_row: &IndexRow,
  new_handle: &Handle,
  sec_spec_li: &[(IndexSpec, IndexSpec)],
) -> PgResult<()> {
  for (_, new_spec) in sec_spec_li {
    if let Some(new_entry) = new_spec
      .entry(idx_row, new_handle)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      txn
        .put(&new_entry.key, &new_entry.value)
        .map_err(store_diag)?;
    }
  }
  Ok(())
}
