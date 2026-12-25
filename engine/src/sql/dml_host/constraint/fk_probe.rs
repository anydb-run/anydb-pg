use super::*;
use crate::sql::ddl::compile_index_spec;

/// Inputs for [`prefetch_fk_batch`].
pub(in super::super) struct FkBatchPrefetchReq<'a> {
  pub(in super::super) table: &'a TableMeta,
  pub(in super::super) fk_li: &'a [ForeignKey],
  pub(in super::super) cache: &'a mut [Option<ResolvedFk>],
  pub(in super::super) store_meta: &'a TableMeta,
  pub(in super::super) projection: &'a [ColId],
  pub(in super::super) row_li: &'a [&'a [OwnedDatum]],
}

/// Encoded FK candidate key paired with decoded datum values.
pub(super) type EncodedFkCand = (Vec<u8>, Vec<OwnedDatum>);

/// Outcome of batch-probing FK candidate keys across parent leaves.
pub(super) struct FkLeafBatchOutcome {
  pub(super) hit_phys_map: HashMap<Vec<u8>, i64>,
  pub(super) unindexed_leaf_idx_li: Vec<usize>,
}

/// Batch-probes and `KEY SHARE`-locks distinct parent keys (`encoded_val`, `fk_val_li`)
/// across `leaf_li` using PK `batch_get_for_update`, UNIQUE index `batch_get`, and
/// non-unique B-tree index `scan_scoped_multi_page`, recording hits and any leaves
/// lacking PK/index coverage for `TablePageCursor` fallback.
pub(super) async fn batch_probe_fk_leaves<B: KvStore + Clone + 'static>(
  ref_meta: &TableMeta,
  ref_col_li: &[ColId],
  leaf_li: &[TargetStoreSpec],
  cand_li: &[EncodedFkCand],
  txn: &mut SqlTxn<B>,
) -> PgResult<FkLeafBatchOutcome> {
  let mut hit_phys_map: HashMap<Vec<u8>, i64> = HashMap::default();
  let mut unindexed_leaf_idx_li = Vec::new();
  if leaf_li.is_empty() || cand_li.is_empty() {
    return Ok(FkLeafBatchOutcome {
      hit_phys_map,
      unindexed_leaf_idx_li,
    });
  }
  let chunk_cap = super::scan::SCAN_PAGE as usize;

  for (leaf_idx, (_, leaf_meta, leaf_store)) in leaf_li.iter().enumerate() {
    let remaining: Vec<usize> = (0..cand_li.len())
      .filter(|i| !hit_phys_map.contains_key(&cand_li[*i].0))
      .collect();
    if remaining.is_empty() {
      break;
    }
    let child_col_li = image::child_projection(ref_meta, leaf_meta, ref_col_li);
    if child_col_li.len() != ref_col_li.len() {
      unindexed_leaf_idx_li.push(leaf_idx);
      continue;
    }

    let is_pk_leaf = pk_col_li(leaf_meta)
      .is_some_and(|pk| child_col_li.len() == pk.len() && same_col_set(&child_col_li, pk));
    if is_pk_leaf {
      let mut probe_keys = Vec::with_capacity(remaining.len());
      let mut probe_cand = Vec::with_capacity(remaining.len());
      for cand_idx in remaining {
        let mut paired = Vec::with_capacity(child_col_li.len());
        let mut ok = true;
        for (cid, val) in child_col_li.iter().zip(&cand_li[cand_idx].1) {
          let coerced = match leaf_meta.column(*cid) {
            Some(col) => match coerce_for_column(col, val.clone()) {
              Ok(v) => v,
              Err(_) => {
                ok = false;
                break;
              }
            },
            None => val.clone(),
          };
          paired.push((*cid, coerced));
        }
        if ok && let Some(handle) = encode_pk_handle(leaf_meta, &paired) {
          probe_keys.push(leaf_store.row_key(&handle));
          probe_cand.push(cand_idx);
        }
      }
      for (keys_chunk, cand_chunk) in probe_keys
        .chunks(chunk_cap)
        .zip(probe_cand.chunks(chunk_cap))
      {
        let fetched = txn
          .batch_get_for_update(keys_chunk, LockStrength::KeyShare, LockWait::Block)
          .await
          .map_err(store_error_diag)?;
        for (raw_opt, &cand_idx) in fetched.into_iter().zip(cand_chunk) {
          if raw_opt.is_some() {
            hit_phys_map.insert(cand_li[cand_idx].0.clone(), leaf_meta.phys_table_id);
          }
        }
      }
      continue;
    }

    let Some(index) = fk_index_of(leaf_meta, &child_col_li) else {
      unindexed_leaf_idx_li.push(leaf_idx);
      continue;
    };
    let spec = compile_index_spec(leaf_meta, index)?;
    if index.unique {
      let mut idx_keys = Vec::with_capacity(remaining.len());
      let mut idx_cand = Vec::with_capacity(remaining.len());
      for cand_idx in remaining {
        let mut index_row = Row::new();
        let mut ok = true;
        for (cid, val) in child_col_li.iter().zip(&cand_li[cand_idx].1) {
          let coerced = match leaf_meta.column(*cid) {
            Some(col) => match coerce_for_column(col, val.clone()) {
              Ok(v) => v,
              Err(_) => {
                ok = false;
                break;
              }
            },
            None => val.clone(),
          };
          index_row = index_row.with_field(*cid, coerced);
        }
        if ok && let Ok(Some(entry)) = spec.entry(&index_row, &Handle::Int(0)) {
          idx_keys.push(entry.key);
          idx_cand.push(cand_idx);
        }
      }
      for (keys_chunk, cand_chunk) in idx_keys.chunks(chunk_cap).zip(idx_cand.chunks(chunk_cap)) {
        let idx_vals = txn.batch_get(keys_chunk).await.map_err(store_error_diag)?;
        let mut row_keys = Vec::new();
        let mut row_cand = Vec::new();
        for ((idx_key, raw_opt), &cand_idx) in keys_chunk.iter().zip(idx_vals).zip(cand_chunk) {
          let Some(value) = raw_opt else {
            continue;
          };
          let decoded = spec
            .decode(&IndexEntry {
              key: idx_key.clone(),
              value,
            })
            .map_err(error_diag)?;
          row_keys.push(leaf_store.row_key(&decoded.handle));
          row_cand.push(cand_idx);
        }
        if !row_keys.is_empty() {
          let fetched = txn
            .batch_get_for_update(&row_keys, LockStrength::KeyShare, LockWait::Block)
            .await
            .map_err(store_error_diag)?;
          for (raw_opt, cand_idx) in fetched.into_iter().zip(row_cand) {
            if raw_opt.is_some() {
              hit_phys_map.insert(cand_li[cand_idx].0.clone(), leaf_meta.phys_table_id);
            }
          }
        }
      }
    } else {
      let mut range_li = Vec::with_capacity(remaining.len());
      let mut range_cand = Vec::with_capacity(remaining.len());
      for cand_idx in remaining {
        if let Some(start) =
          fk_index_probe_key(leaf_meta, &spec, &child_col_li, &cand_li[cand_idx].1)?
          && let Some(stop) = prefix_end(&start)
        {
          range_li.push((start, stop));
          range_cand.push(cand_idx);
        }
      }
      for (range_chunk, cand_chunk) in range_li.chunks(chunk_cap).zip(range_cand.chunks(chunk_cap))
      {
        let page_li = txn
          .scan_scoped_multi_page(
            leaf_meta.phys_table_id,
            range_chunk,
            1,
            super::scan::SCAN_PAGE_BYTE,
          )
          .await
          .map_err(store_error_diag)?;
        let mut row_keys = Vec::new();
        let mut row_cand = Vec::new();
        for ((pair_li, _), &cand_idx) in page_li.into_iter().zip(cand_chunk) {
          let Some((key, value)) = pair_li.into_iter().next() else {
            continue;
          };
          let decoded = spec
            .decode(&IndexEntry { key, value })
            .map_err(error_diag)?;
          row_keys.push(leaf_store.row_key(&decoded.handle));
          row_cand.push(cand_idx);
        }
        if !row_keys.is_empty() {
          let fetched = txn
            .batch_get_for_update(&row_keys, LockStrength::KeyShare, LockWait::Block)
            .await
            .map_err(store_error_diag)?;
          for (raw_opt, cand_idx) in fetched.into_iter().zip(row_cand) {
            if raw_opt.is_some() {
              hit_phys_map.insert(cand_li[cand_idx].0.clone(), leaf_meta.phys_table_id);
            }
          }
        }
      }
    }
  }

  Ok(FkLeafBatchOutcome {
    hit_phys_map,
    unindexed_leaf_idx_li,
  })
}

/// Batch-probes and `KEY SHARE`-locks distinct uncached parent keys across
/// `row_li`, populating the transaction-scoped `FkRefCache` on positive hits.
///
/// Missing parent keys are intentionally ignored here so row-order `CHECK`,
/// `NOT NULL`, `UNIQUE`, and same-batch self-referencing rows behave identically
/// to per-row validation.
pub(in super::super) async fn prefetch_fk_batch<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  req: FkBatchPrefetchReq<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let FkBatchPrefetchReq {
    table,
    fk_li,
    cache,
    store_meta,
    projection,
    row_li,
  } = req;
  if fk_li.is_empty() || row_li.is_empty() {
    return Ok(());
  }
  for (idx, fk) in fk_li.iter().enumerate() {
    if fk.match_type == FkMatch::Partial {
      continue;
    }
    let child_fk_cols = image::child_projection(table, store_meta, &fk.col_li);
    let mut slot_li = Vec::with_capacity(child_fk_cols.len());
    let mut all_present = true;
    for cid in &child_fk_cols {
      if let Some(pos) = projection.iter().position(|col| col == cid) {
        slot_li.push((*cid, pos));
      } else {
        all_present = false;
        break;
      }
    }
    if !all_present {
      continue;
    }
    let resolved = ensure_resolved_fk(bridge, table, fk, &mut cache[idx])?;
    if resolved.leaf_li.is_empty() {
      continue;
    }

    let mut cand_li: Vec<EncodedFkCand> = Vec::new();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    {
      let ref_cache = bridge.fk_ref_cache.borrow();
      for row in row_li {
        let Some(fk_val_li) = coerce_prefetch_fk_row(store_meta, &slot_li, row) else {
          continue;
        };
        let Some(encoded_val) =
          encode_fk_cache_val(&resolved.ref_meta, &resolved.ref_col_li, &fk_val_li)
        else {
          continue;
        };
        if !seen.insert(encoded_val.clone()) {
          continue;
        }
        let key = FkCacheKey {
          parent_table_id: resolved.ref_meta.table_id,
          ref_col_li: resolved.ref_col_li.clone(),
          encoded_val: encoded_val.clone(),
        };
        if !ref_cache.contains(&key) {
          cand_li.push((encoded_val, fk_val_li));
        }
      }
    }
    if cand_li.is_empty() {
      continue;
    }

    let outcome = batch_probe_fk_leaves(
      &resolved.ref_meta,
      &resolved.ref_col_li,
      &resolved.leaf_li,
      &cand_li,
      txn,
    )
    .await?;
    if !outcome.hit_phys_map.is_empty() {
      let mut ref_cache = bridge.fk_ref_cache.borrow_mut();
      for (encoded_val, phys_id) in outcome.hit_phys_map {
        ref_cache.insert(
          FkCacheKey {
            parent_table_id: resolved.ref_meta.table_id,
            ref_col_li: resolved.ref_col_li.clone(),
            encoded_val,
          },
          phys_id,
        );
      }
    }
  }
  Ok(())
}

/// Validates the foreign keys of one written row against the referenced tables.
///
/// A partitioned referenced table owns no rows in the parent, so every leaf is
/// probed. A match takes a `KEY SHARE` lock on the referenced row, which keeps a
/// concurrent reader from deleting it and leaving an orphan under a weaker
/// isolation level. Verified parent keys are cached for the active
/// transaction in `bridge.fk_ref_cache` and invalidated on parent mutations or
/// savepoint rollback.
pub(in super::super) async fn validate_fk_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  fk_li: &[ForeignKey],
  cache: &mut [Option<ResolvedFk>],
  row: &[(ColId, OwnedDatum)],
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  for (idx, fk) in fk_li.iter().enumerate() {
    let mut fk_val_li = Vec::with_capacity(fk.col_li.len());
    for cid in &fk.col_li {
      fk_val_li.push(col_value(row, *cid));
    }
    let has_null = fk_val_li.iter().any(OwnedDatum::is_null);
    match fk.match_type {
      FkMatch::Simple => {
        if has_null {
          continue;
        }
      }
      FkMatch::Full => {
        if has_null {
          if fk_val_li.iter().all(OwnedDatum::is_null) {
            continue;
          }
          return Err(fk_violation_diag(
            table,
            fk,
            Some("MATCH FULL does not allow mixing of null and nonnull key values."),
          ));
        }
      }
      FkMatch::Partial => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "MATCH PARTIAL not yet implemented",
        ));
      }
    }
    let resolved = ensure_resolved_fk(bridge, table, fk, &mut cache[idx])?;
    let cache_key = encode_fk_cache_val(&resolved.ref_meta, &resolved.ref_col_li, &fk_val_li).map(
      |encoded_val| FkCacheKey {
        parent_table_id: resolved.ref_meta.table_id,
        ref_col_li: resolved.ref_col_li.clone(),
        encoded_val,
      },
    );
    if let Some(key) = &cache_key
      && bridge.fk_ref_cache.borrow().contains(key)
    {
      continue;
    }
    // A self-referencing INSERT/UPDATE may point to the row itself before the
    // row enters storage; allow it without caching the uncommitted key.
    if table.table_id == resolved.ref_meta.table_id {
      let self_match = resolved
        .ref_col_li
        .iter()
        .zip(&fk_val_li)
        .all(|(cid, expected)| cmp_datum(&col_value(row, *cid), expected) == Ordering::Equal);
      if self_match {
        continue;
      }
    }
    let mut matched_phys = None;
    for (_, child_meta, store) in &resolved.leaf_li {
      if let Some(phys_id) = ref_match(
        txn,
        RefMatchReq {
          ref_meta: &resolved.ref_meta,
          child_meta,
          store,
          ref_col_li: &resolved.ref_col_li,
          fk_val_li: &fk_val_li,
          exclude_handle: None,
        },
      )
      .await?
      {
        matched_phys = Some(phys_id);
        break;
      }
    }
    let Some(phys_id) = matched_phys else {
      return Err(fk_violation_diag(table, fk, None));
    };
    if let Some(key) = cache_key {
      bridge.fk_ref_cache.borrow_mut().insert(key, phys_id);
    }
  }
  Ok(())
}

/// Tests one referenced leaf/table for a matching row, returning its physical
/// table id when matched.
///
/// When `exclude_handle` is `Some`, a self-referencing `DELETE` ignores the
/// row being deleted itself so only independent referencing rows trigger a
/// conflict.
pub(in super::super) async fn ref_match<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  req: RefMatchReq<'_>,
) -> PgResult<Option<i64>> {
  let RefMatchReq {
    ref_meta,
    child_meta,
    store,
    ref_col_li,
    fk_val_li,
    exclude_handle,
  } = req;
  let child_col_li = image::child_projection(ref_meta, child_meta, ref_col_li);
  if child_col_li.len() != fk_val_li.len() {
    return Ok(None);
  }
  let paired: Vec<(ColId, OwnedDatum)> = child_col_li
    .iter()
    .copied()
    .zip(fk_val_li.iter().cloned())
    .collect();
  if target_pk_col_li(child_meta)?
    .is_some_and(|pk| child_col_li.len() == pk.len() && same_col_set(&child_col_li, pk))
    && let Some(handle) = encode_pk_handle(child_meta, &paired)
  {
    if exclude_handle == Some(&handle) {
      return Ok(None);
    }
    return Ok(
      lock_exists(txn, store, &handle)
        .await?
        .then_some(child_meta.phys_table_id),
    );
  }
  if let Some(index) = fk_index_of(child_meta, &child_col_li) {
    let spec = compile_index_spec(child_meta, index)?;
    let Some(start) = fk_index_probe_key(child_meta, &spec, &child_col_li, fk_val_li)? else {
      return Ok(None);
    };
    let Some(stop) = prefix_end(&start) else {
      return Ok(None);
    };
    // A row handle is unique inside a table, so at most one index entry can
    // match `exclude_handle`; requesting 2 entries finds any other child row.
    let limit = if exclude_handle.is_some() { 2 } else { 1 };
    let pair_li = txn
      .scan_scoped(child_meta.phys_table_id, (&start, &stop), limit, false)
      .await
      .map_err(store_error_diag)?;
    for (key, value) in pair_li {
      let decoded = spec
        .decode(&IndexEntry { key, value })
        .map_err(error_diag)?;
      if exclude_handle == Some(&decoded.handle) {
        continue;
      }
      if lock_exists(txn, store, &decoded.handle).await? {
        return Ok(Some(child_meta.phys_table_id));
      }
    }
    return Ok(None);
  }
  let mut cursor = super::scan::TablePageCursor::new();
  while let Some(page) = cursor.next_page(txn, store, &child_col_li).await? {
    for (handle, val_li) in page {
      if exclude_handle == Some(&handle) {
        continue;
      }
      let matched = val_li
        .iter()
        .zip(fk_val_li)
        .all(|(actual, expected)| cmp_datum(actual, expected) == Ordering::Equal);
      if matched && lock_exists(txn, store, &handle).await? {
        return Ok(Some(child_meta.phys_table_id));
      }
    }
  }
  Ok(None)
}

/// Locks one referenced row with `KEY SHARE` and reports whether it exists.
async fn lock_exists<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  handle: &Handle,
) -> PgResult<bool> {
  let key = store.row_key(handle);
  Ok(
    txn
      .get_for_update(&key, LockStrength::KeyShare, LockWait::Block)
      .await
      .map_err(store_error_diag)?
      .is_some(),
  )
}

/// Encodes the b-tree probe key of one foreign-key lookup.
pub(in super::super) fn fk_index_probe_key(
  ref_meta: &TableMeta,
  spec: &IndexSpec,
  ref_col_li: &[ColId],
  fk_val_li: &[OwnedDatum],
) -> PgResult<Option<Vec<u8>>> {
  let mut ref_pos: ihash::HashMap<ColId, usize> = HashMap::default();
  for (pos, col) in ref_col_li.iter().enumerate() {
    ref_pos.entry(*col).or_insert(pos);
  }
  let mut key_buf = IndexKeyBuf::new();
  spec.prefix_into(&mut key_buf).map_err(error_diag)?;
  for cid in &spec.key_col_li {
    let Some(pos) = ref_pos.get(cid).copied() else {
      return Ok(None);
    };
    let Some(col) = ref_meta.column(*cid) else {
      return Ok(None);
    };
    let Ok(value) = coerce_for_column(col, fk_val_li[pos].clone()) else {
      return Ok(None);
    };
    encode_key_col_into(value.as_datum(), &mut key_buf).map_err(error_diag)?;
  }
  Ok(Some(key_buf.into_vec()))
}

/// Finds a maintained b-tree index whose key columns cover `ref_col_li`.
pub(in super::super) fn fk_index_of<'a>(
  ref_meta: &'a TableMeta,
  ref_col_li: &[ColId],
) -> Option<&'a anydb_catalog::IndexMeta> {
  ref_meta.index_li.iter().find(|index| {
    index.kind == IndexKind::BTree
      && index.state.is_public()
      && index.key_attr_li.is_empty()
      && index.expr_raw.is_none()
      && index.pred_raw.is_none()
      && same_col_set(&index.key_col_li, ref_col_li)
  })
}

/// Validates enum labels and NOT NULL for a table without CHECK or FK rules.
pub(crate) fn validate_fast_update_row<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let projection: Vec<ColId> = row.iter().map(|(col, _)| *col).collect();
  let val_li: Vec<OwnedDatum> = row.iter().map(|(_, value)| value.clone()).collect();
  validate_enum_not_null(bridge, table, &projection, &val_li)
}

/// Invalidates cached parent keys on parent `DELETE`/`UPDATE` and rejects
/// immediate `RESTRICT` violations before mutating storage.
///
/// `CASCADE`, `SET NULL`, `SET DEFAULT`, and `NO ACTION` run after the parent
/// row mutation via [`super::cascade::apply_incoming_fk_li`].
pub(in super::super) async fn validate_incoming_fk_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  incoming_li: &[IncomingFk],
  cache: &mut [Option<ResolvedIncomingFk>],
  check: IncomingFkCheck<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let IncomingFkCheck {
    parent,
    store_meta,
    old_row,
    new_row,
    self_handle,
  } = check;
  bridge
    .fk_ref_cache
    .borrow_mut()
    .invalidate_parent_row(parent, store_meta, old_row, new_row);
  let is_delete = new_row.is_none();
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if incoming.fk.match_type == FkMatch::Partial {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "MATCH PARTIAL not yet implemented",
      ));
    }
    let action = if is_delete {
      incoming.fk.on_delete
    } else {
      incoming.fk.on_update
    };
    if action != FkAction::Restrict {
      continue;
    }
    let slot = &mut cache[idx];
    if slot.is_none() {
      let ref_col_li = resolve_ref_col_li(parent, &incoming.fk)?;
      let leaf_li = super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?;
      *slot = Some(ResolvedIncomingFk {
        ref_col_li,
        leaf_li,
      });
    }
    let resolved = slot.as_ref().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "incoming foreign key cache slot missing after resolution",
      )
    })?;
    let old_val_li: Vec<OwnedDatum> = resolved
      .ref_col_li
      .iter()
      .map(|col_id| col_value(old_row, *col_id))
      .collect();
    if old_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    if let Some(new_row) = new_row {
      let key_unchanged = resolved
        .ref_col_li
        .iter()
        .zip(&old_val_li)
        .all(|(col_id, old)| cmp_datum(&col_value(new_row, *col_id), old) == Ordering::Equal);
      if key_unchanged {
        continue;
      }
    }
    let exclude = (incoming.child.table_id == parent.table_id && is_delete)
      .then_some(self_handle)
      .flatten();
    for (_, leaf_meta, store) in &resolved.leaf_li {
      // Probe the child table using `incoming.fk.col_li` (child column ids),
      // remapping onto partition leaves via `incoming.child`.
      if ref_match(
        txn,
        RefMatchReq {
          ref_meta: &incoming.child,
          child_meta: leaf_meta,
          store,
          ref_col_li: &incoming.fk.col_li,
          fk_val_li: &old_val_li,
          exclude_handle: exclude,
        },
      )
      .await?
      .is_some()
      {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_FOREIGN_KEY_VIOLATION,
            format!(
              "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
              parent.name.as_str(),
              incoming.fk.name.as_str(),
              incoming.child.name.as_str()
            ),
          )
          .with_table(parent.name.as_str())
          .with_constraint(incoming.fk.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Coerces FK columns of one prefetch row, returning `None` when a column is
/// `NULL` or fails coercion so per-row checks surface errors in row order.
fn coerce_prefetch_fk_row(
  store_meta: &TableMeta,
  slot_li: &[(ColId, usize)],
  row: &[OwnedDatum],
) -> Option<Vec<OwnedDatum>> {
  let mut fk_val_li = Vec::with_capacity(slot_li.len());
  for (cid, pos) in slot_li {
    let raw = row.get(*pos).cloned().unwrap_or(OwnedDatum::Null);
    let coerced = match store_meta.column(*cid) {
      Some(col) => coerce_for_column(col, raw).ok()?,
      None => raw,
    };
    if coerced.is_null() {
      return None;
    }
    fk_val_li.push(coerced);
  }
  Some(fk_val_li)
}
