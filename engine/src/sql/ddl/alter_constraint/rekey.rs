//! Row rekeying for primary-key backfills.

use anydb_base::UserId;

use super::{resolve::scan_rows_with_ctx, *};

pub(super) async fn rekey_rows_with_ctx<B: KvClient>(req: RekeyRowsReq<'_, '_, B>) -> PgResult<()> {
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
  if let Some(bridge) = bridge
    && bridge.explicit_txn
  {
    let mut txn = bridge.txn.lock().await;
    apply_rekey_in_txn(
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
      .with_owner(auth.user_id.map(UserId::get));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    apply_rekey_in_txn(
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
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
  }
  Ok(())
}

pub(super) async fn rekey_back_to_implicit<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B>>,
  pk_meta: &TableMeta,
  implicit_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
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
      &pk_store,
      &implicit_store,
      &row_li,
      &row_id_li,
      &sec_spec_li,
      &mut txn,
    )
    .await?;
  } else {
    let cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_owner(auth.user_id.map(UserId::get));
    let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    apply_rekey_back_in_txn(
      &pk_store,
      &implicit_store,
      &row_li,
      &row_id_li,
      &sec_spec_li,
      &mut eph,
    )
    .await?;
    let outcome = eph.commit().await.map_err(store_diag)?;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
  }
  Ok(())
}

pub(super) async fn apply_rekey_back_in_txn<B: KvClient>(
  pk_store: &TableStore,
  implicit_store: &TableStore,
  row_li: &[ChildRowPair],
  row_id_li: &[i64],
  sec_spec_li: &[(IndexSpec, IndexSpec)],
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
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
  Ok(())
}

pub(super) fn collect_btree_sec_specs(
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

pub(super) async fn apply_rekey_in_txn<B: KvClient>(
  req: ApplyRekeyReq<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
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
      encode_pk_handle_for_col_li(new_meta, pk_col_li, &pk_val_li).ok_or_else(|| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "failed to encode primary key handle",
        )
      })?;
    handle_pair_li.push((old_handle, new_handle));
  }
  for ((_, val_li), (old_handle, _)) in row_li.iter().zip(&handle_pair_li) {
    let _ = old_store.delete(txn, old_handle).await.map_err(store_diag)?;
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
  Ok(())
}

fn delete_sec_li<B: KvClient>(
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

fn put_sec_li<B: KvClient>(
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
