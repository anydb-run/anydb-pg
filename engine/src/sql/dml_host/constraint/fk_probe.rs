use super::*;

/// Inputs for [`prefetch_fk_batch`].
pub(in super::super) struct FkBatchPrefetchReq<'a> {
  pub(in super::super) table: &'a TableMeta,
  pub(in super::super) fk_li: &'a [ForeignKey],
  pub(in super::super) cache: &'a mut [Option<ResolvedFk>],
  pub(in super::super) store_meta: &'a TableMeta,
  pub(in super::super) projection: &'a [ColId],
  pub(in super::super) row_li: &'a [&'a [OwnedDatum]],
}

/// Batch-probes and `KEY SHARE`-locks distinct uncached parent keys across
/// `row_li`, populating the transaction-scoped `FkRefCache` on positive hits.
///
/// Missing parent keys are intentionally ignored here so row-order `CHECK`,
/// `NOT NULL`, `UNIQUE`, and same-batch self-referencing rows behave identically
/// to per-row validation.
pub(in super::super) async fn prefetch_fk_batch<B: KvClient>(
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

    let mut cand_li: Vec<(FkCacheKey, Vec<OwnedDatum>)> = Vec::new();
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
          encoded_val,
        };
        if ref_cache.contains(&key) {
          continue;
        }
        cand_li.push((key, fk_val_li));
      }
    }
    if cand_li.is_empty() {
      continue;
    }

    // Strategy 1: All leaf stores use primary-key point lookups -> 1 batch_get_for_update RPC.
    let all_pk_leaves = resolved.leaf_li.iter().all(|(_, leaf_meta, _)| {
      let child_col_li =
        image::child_projection(&resolved.ref_meta, leaf_meta, &resolved.ref_col_li);
      pk_col_li(leaf_meta)
        .is_some_and(|pk| child_col_li.len() == pk.len() && same_col_set(&child_col_li, pk))
    });
    if all_pk_leaves {
      let mut probe_keys = Vec::with_capacity(cand_li.len() * resolved.leaf_li.len());
      let mut probe_meta: Vec<(usize, i64)> =
        Vec::with_capacity(cand_li.len() * resolved.leaf_li.len());
      for (cand_idx, (_, fk_val_li)) in cand_li.iter().enumerate() {
        for (_, leaf_meta, leaf_store) in &resolved.leaf_li {
          let child_col_li =
            image::child_projection(&resolved.ref_meta, leaf_meta, &resolved.ref_col_li);
          let mut paired = Vec::with_capacity(child_col_li.len());
          let mut ok = true;
          for (cid, val) in child_col_li.iter().zip(fk_val_li) {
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
          if !ok {
            continue;
          }
          if let Some(handle) = encode_pk_handle(leaf_meta, &paired) {
            probe_keys.push(leaf_store.row_key(&handle));
            probe_meta.push((cand_idx, leaf_meta.phys_table_id));
          }
        }
      }
      if !probe_keys.is_empty() {
        let fetched = txn
          .batch_get_for_update(&probe_keys, LockStrength::KeyShare, LockWait::Block)
          .await
          .map_err(store_error_diag)?;
        let mut ref_cache = bridge.fk_ref_cache.borrow_mut();
        for (raw_opt, (cand_idx, phys_id)) in fetched.into_iter().zip(probe_meta) {
          if raw_opt.is_some() {
            ref_cache.insert(cand_li[cand_idx].0.clone(), phys_id);
          }
        }
      }
      continue;
    }

    // Strategy 2: All leaf stores have a public non-partial UNIQUE B-tree index ->
    // 1 batch_get on index keys + 1 batch_get_for_update on base row keys.
    type LeafIndexSpec = (usize, IndexSpec, Vec<ColId>);
    let mut leaf_specs: Vec<LeafIndexSpec> = Vec::with_capacity(resolved.leaf_li.len());
    let mut all_unique_idx = true;
    for (leaf_idx, (_, leaf_meta, _)) in resolved.leaf_li.iter().enumerate() {
      let child_col_li =
        image::child_projection(&resolved.ref_meta, leaf_meta, &resolved.ref_col_li);
      let Some(index) = fk_index_of(leaf_meta, &child_col_li) else {
        all_unique_idx = false;
        break;
      };
      if !index.unique {
        all_unique_idx = false;
        break;
      }
      let spec = IndexSpec::from_meta(
        leaf_meta.org_id,
        leaf_meta.phys_table_id,
        leaf_meta.scope_id,
        index,
        None,
        None,
      )
      .map_err(error_diag)?
      .with_handle_kind(leaf_meta.handle_kind());
      leaf_specs.push((leaf_idx, spec, child_col_li));
    }
    if all_unique_idx {
      let mut idx_keys = Vec::with_capacity(cand_li.len() * leaf_specs.len());
      let mut idx_meta: Vec<(usize, usize)> = Vec::with_capacity(cand_li.len() * leaf_specs.len());
      for (cand_idx, (_, fk_val_li)) in cand_li.iter().enumerate() {
        for (spec_idx, (leaf_idx, spec, child_col_li)) in leaf_specs.iter().enumerate() {
          let (_, leaf_meta, _) = &resolved.leaf_li[*leaf_idx];
          let mut index_row = Row::new();
          let mut ok = true;
          for (cid, val) in child_col_li.iter().zip(fk_val_li) {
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
          if !ok {
            continue;
          }
          if let Ok(Some(entry)) = spec.entry(&index_row, &Handle::Int(0)) {
            idx_keys.push(entry.key);
            idx_meta.push((cand_idx, spec_idx));
          }
        }
      }
      if !idx_keys.is_empty() {
        let idx_vals = txn.batch_get(&idx_keys).await.map_err(store_error_diag)?;
        let mut row_keys = Vec::new();
        let mut row_meta: Vec<(usize, i64)> = Vec::new();
        for ((idx_key, raw_opt), (cand_idx, spec_idx)) in
          idx_keys.into_iter().zip(idx_vals).zip(idx_meta)
        {
          let Some(value) = raw_opt else {
            continue;
          };
          let (leaf_idx, spec, _) = &leaf_specs[spec_idx];
          let decoded = spec
            .decode(&IndexEntry {
              key: idx_key,
              value,
            })
            .map_err(error_diag)?;
          let (_, leaf_meta, leaf_store) = &resolved.leaf_li[*leaf_idx];
          row_keys.push(leaf_store.row_key(&decoded.handle));
          row_meta.push((cand_idx, leaf_meta.phys_table_id));
        }
        if !row_keys.is_empty() {
          let fetched = txn
            .batch_get_for_update(&row_keys, LockStrength::KeyShare, LockWait::Block)
            .await
            .map_err(store_error_diag)?;
          let mut ref_cache = bridge.fk_ref_cache.borrow_mut();
          for (raw_opt, (cand_idx, phys_id)) in fetched.into_iter().zip(row_meta) {
            if raw_opt.is_some() {
              ref_cache.insert(cand_li[cand_idx].0.clone(), phys_id);
            }
          }
        }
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
pub(in super::super) async fn validate_fk_li<B: KvClient>(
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
pub(in super::super) async fn ref_match<B: KvClient>(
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
    let spec = IndexSpec::from_meta(
      child_meta.org_id,
      child_meta.phys_table_id,
      child_meta.scope_id,
      index,
      None,
      None,
    )
    .map_err(error_diag)?;
    let Some(start) = fk_index_probe_key(child_meta, &spec, &child_col_li, fk_val_li)? else {
      return Ok(None);
    };
    let Some(stop) = strinc(&start) else {
      return Ok(None);
    };
    if txn.isolation().is_serializable() {
      txn
        .track_range_epoch(child_meta.phys_table_id, child_meta.scope_id, &start, &stop)
        .await
        .map_err(store_error_diag)?;
    }
    // A row handle is unique inside a table, so at most one index entry can
    // match `exclude_handle`; requesting 2 entries finds any other child row.
    let limit = if exclude_handle.is_some() { 2 } else { 1 };
    let pair_li = txn
      .scan(&start, &stop, limit)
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
  let existing = super::scan::scan_table_all(txn, store, &child_col_li).await?;
  for (raw_key, ref_row) in existing {
    let matched = child_col_li.iter().zip(fk_val_li).all(|(cid, expected)| {
      let actual = col_value(&ref_row, *cid);
      cmp_datum(&actual, expected) == Ordering::Equal
    });
    if matched {
      let handle = store
        .decode_row_handle(&raw_key)
        .map_err(store_error_diag)?;
      if exclude_handle == Some(&handle) {
        continue;
      }
      if lock_exists(txn, store, &handle).await? {
        return Ok(Some(child_meta.phys_table_id));
      }
    }
  }
  Ok(None)
}

/// Locks one referenced row with `KEY SHARE` and reports whether it exists.
async fn lock_exists<B: KvClient>(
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
  index_prefix_into(
    spec.phys_table_id,
    spec.index_id,
    spec.scope_id,
    &mut key_buf,
  )
  .map_err(error_diag)?;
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
pub(crate) fn validate_fast_update_row<B: KvClient>(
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
pub(in super::super) async fn validate_incoming_fk_li<B: KvClient>(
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

#[cfg(test)]
mod prefetch_coerce_tests {
  use anydb_base::{
    ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  };
  use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
  use hipstr::LocalHipStr;

  use super::coerce_prefetch_fk_row;

  #[test]
  fn coerce_prefetch_fk_row_skips_coercion_errors_without_aborting() {
    let meta = TableMeta {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(10),
      name: LocalHipStr::from("c_i2"),
      pg_oid: 100,
      phys_table_id: 1024,
      scope_id: None,
      temporary: false,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li: vec![
        ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "pid", SqlType::Int2),
      ],
      constraint_li: Vec::new(),
      foreign_key_li: Vec::new(),
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    };

    let slots = [(ColId::new(2), 1usize)];
    // Out-of-range Int8 for Int2 column must return None instead of failing early.
    let bad_row = [OwnedDatum::Int8(2), OwnedDatum::Int8(9_999_999_999)];
    assert!(coerce_prefetch_fk_row(&meta, &slots, &bad_row).is_none());

    // Valid value coerces cleanly for batch KeyShare prefetching.
    let ok_row = [OwnedDatum::Int8(1), OwnedDatum::Int8(42)];
    assert_eq!(
      coerce_prefetch_fk_row(&meta, &slots, &ok_row),
      Some(vec![OwnedDatum::Int2(42)])
    );
  }
}
