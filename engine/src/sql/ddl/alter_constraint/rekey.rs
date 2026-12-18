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
  for ((raw_key, val_li), row_id) in row_li.iter().zip(row_id_li.iter().copied()) {
    let old_handle = pk_store.decode_row_handle(raw_key).map_err(store_diag)?;
    let new_handle = Handle::Int(row_id);
    let _ = pk_store
      .delete(txn, &old_handle)
      .await
      .map_err(store_diag)?;
    implicit_store
      .insert(txn, &new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      for (old_spec, new_spec) in sec_spec_li {
        if let Some(old_entry) = old_spec
          .entry(&idx_row, &old_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          txn.delete(&old_entry.key).map_err(store_diag)?;
        }
        if let Some(new_entry) = new_spec
          .entry(&idx_row, &new_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          txn
            .put(&new_entry.key, &new_entry.value)
            .map_err(store_diag)?;
        }
      }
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
    let _ = old_store
      .delete(txn, &old_handle)
      .await
      .map_err(store_diag)?;
    new_store
      .insert(txn, &new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      for (old_spec, new_spec) in sec_spec_li {
        if let Some(old_entry) = old_spec
          .entry(&idx_row, &old_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          txn.delete(&old_entry.key).map_err(store_diag)?;
        }
        if let Some(new_entry) = new_spec
          .entry(&idx_row, &new_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          txn
            .put(&new_entry.key, &new_entry.value)
            .map_err(store_diag)?;
        }
      }
    }
  }
  Ok(())
}
