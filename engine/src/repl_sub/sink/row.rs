//! Inbound row handle resolution, column mapping and trigger images.

use core::mem::replace;

use super::*;

/// Cached mapping between one replicated relation's columns and a local table generation.
#[derive(Debug, Clone)]
pub(super) struct RelationColMap {
  /// Target table schema generation this column map was compiled for.
  pub(super) table_version: u64,
  /// Source relation width at compile time.
  pub(super) rel_col_len: usize,
  /// Maps each source relation column index to its target `meta.column_li` ordinal.
  pub(super) col_ord_li: Vec<usize>,
  /// Maps each target `meta.column_li` ordinal to its first matching source column index.
  pub(super) meta_to_rel_li: Vec<Option<usize>>,
  /// Maps each live target `ColId` to its `meta.column_li` ordinal.
  pub(super) col_id_to_ord: HashMap<ColId, usize>,
}

/// Proof that a source relation identity covers every local key column of a
/// target table generation.
#[derive(Debug, Clone)]
pub(super) struct IdentityProof {
  /// Target table schema generation the proof was established for.
  pub(super) table_version: u64,
  /// Cached column mapping shared with tuple decoding.
  pub(super) col_map: Rc<RelationColMap>,
  /// Target columns receiving the source replica-identity tuple.
  pub(super) identity_col_li: Vec<ColId>,
  /// Local primary-key columns, all covered by `identity_col_li`.
  pub(super) pk_col_li: Option<Vec<ColId>>,
}

impl IdentityProof {
  /// Whether the target table addresses rows by a declared primary key.
  #[inline]
  pub(super) fn has_pk(&self) -> bool {
    self.pk_col_li.is_some()
  }
}

/// Encodes the declared primary key of one inbound row when the table has one.
///
/// A declared primary key that cannot be encoded is a replication fault: a
/// synthetic fallback would address a row that never matches the source.
/// Tables without a primary key store rows under allocated row handles, so
/// they return `None` here and are addressed through replica identity lookup.
pub(super) fn pk_handle_optional(
  meta: &TableMeta,
  val_li: &[(ColId, OwnedDatum)],
) -> ReplResult<Option<Handle>> {
  if let Some(handle) = encode_pk_handle(meta, val_li) {
    return Ok(Some(handle));
  }
  if pk_col_li(meta).is_some() {
    return Err(ReplError::Hook(format!(
      "primary key of \"{}\" cannot be encoded into a row handle",
      meta.name
    )));
  }
  Ok(None)
}

/// Encodes the declared primary-key handle of one inbound row.
fn inbound_handle(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> ReplResult<Handle> {
  pk_handle_optional(meta, val_li)?.ok_or_else(|| {
    ReplError::Hook(format!(
      "table \"{}\" has no declarative primary key handle",
      meta.name
    ))
  })
}

/// Builds a catalog-order image from column-keyed row values in `O(C)`.
pub(super) fn image_of_pair_li(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut out_li = Vec::with_capacity(meta.column_li.len());
  let mut pair_idx = 0usize;
  let mut aligned = true;
  for col in &meta.column_li {
    if col.dropped {
      out_li.push(OwnedDatum::Null);
      continue;
    }
    if let Some((cid, datum)) = val_li.get(pair_idx)
      && *cid == col.col_id
    {
      out_li.push(datum.clone());
      pair_idx += 1;
    } else {
      aligned = false;
      break;
    }
  }
  if aligned && pair_idx == val_li.len() {
    return RowImage::new(out_li);
  }
  out_li.clear();
  let mut by_cid: HashMap<ColId, &OwnedDatum> = HashMap::default();
  by_cid.reserve(val_li.len());
  for (cid, datum) in val_li {
    by_cid.entry(*cid).or_insert(datum);
  }
  for col in &meta.column_li {
    if col.dropped {
      out_li.push(OwnedDatum::Null);
    } else {
      out_li.push(
        by_cid
          .get(&col.col_id)
          .copied()
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      );
    }
  }
  RowImage::new(out_li)
}

/// Writes a trigger-rewritten image back into column-keyed row values in `O(C)`.
pub(super) fn apply_image_to_pair_li(
  meta: &TableMeta,
  image: &RowImage,
  val_li: &mut Vec<(ColId, OwnedDatum)>,
) {
  let mut pos_by_cid: HashMap<ColId, usize> = HashMap::default();
  pos_by_cid.reserve(val_li.len());
  for (idx, (cid, _)) in val_li.iter().enumerate() {
    pos_by_cid.entry(*cid).or_insert(idx);
  }
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    // Generated column values are owned by local recomputation and are never
    // taken from a trigger-rewritten image.
    if col.attgenerated != GeneratedKind::None {
      continue;
    }
    let Some(value) = image.val_li.get(ord) else {
      continue;
    };
    if let Some(&idx) = pos_by_cid.get(&col.col_id) {
      val_li[idx].1 = value.clone();
    } else {
      pos_by_cid.insert(col.col_id, val_li.len());
      val_li.push((col.col_id, value.clone()));
    }
  }
}

/// Lists columns whose value changed between two row images.
pub(super) fn changed_col_li(
  meta: &TableMeta,
  old: Option<&RowImage>,
  new: &RowImage,
) -> Vec<ColId> {
  let mut out = Vec::new();
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    let changed = match old {
      Some(old) => old.val_li.get(ord) != new.val_li.get(ord),
      None => true,
    };
    if changed {
      out.push(col.col_id);
    }
  }
  out
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Resolves the non-empty replica-identity column indices of a relation.
  fn identity_index_li(relation: &InboundRelation) -> ReplResult<Vec<usize>> {
    let key_index_li = relation.key_index_li();
    if key_index_li.is_empty() {
      return Err(ReplError::Protocol(format!(
        "relation {} has no replica identity",
        relation.rel_id
      )));
    }
    Ok(key_index_li)
  }

  /// Resolves and caches the `O(1)` column mapping between `relation` and `meta`.
  pub(super) fn relation_col_map(
    &mut self,
    relation: &InboundRelation,
    meta: &TableMeta,
  ) -> ReplResult<Rc<RelationColMap>> {
    let key = (relation.rel_id, meta.table_id);
    if let Some(cached) = self.col_map_cache.get(&key)
      && cached.table_version == meta.table_version
      && cached.rel_col_len == relation.col_li.len()
    {
      return Ok(Rc::clone(cached));
    }
    let mut name_to_ord: HashMap<&str, usize> = HashMap::default();
    name_to_ord.reserve(meta.column_li.len());
    let mut col_id_to_ord: HashMap<ColId, usize> = HashMap::default();
    col_id_to_ord.reserve(meta.column_li.len());
    for (ord, col) in meta.column_li.iter().enumerate() {
      if col.dropped {
        continue;
      }
      name_to_ord.entry(col.name.as_str()).or_insert(ord);
      col_id_to_ord.insert(col.col_id, ord);
    }
    let mut col_ord_li = Vec::with_capacity(relation.col_li.len());
    let mut meta_to_rel_li = vec![None; meta.column_li.len()];
    for (rel_idx, rel_col) in relation.col_li.iter().enumerate() {
      let Some(&ord) = name_to_ord.get(rel_col.name.as_str()) else {
        return Err(ReplError::Hook(format!(
          "target table \"{}.{}\" is missing replicated column \"{}\"",
          relation.nspname, relation.relname, rel_col.name
        )));
      };
      col_ord_li.push(ord);
      meta_to_rel_li[ord].get_or_insert(rel_idx);
    }
    let col_map = Rc::new(RelationColMap {
      table_version: meta.table_version,
      rel_col_len: relation.col_li.len(),
      col_ord_li,
      meta_to_rel_li,
      col_id_to_ord,
    });
    self.col_map_cache.insert(key, Rc::clone(&col_map));
    Ok(col_map)
  }

  /// Establishes the updatability proof of one relation against one target
  /// table generation, rejecting a local key column absent from the source
  /// replica identity.
  pub(super) fn identity_proof(
    &mut self,
    relation: &InboundRelation,
    meta: &TableMeta,
  ) -> ReplResult<Rc<IdentityProof>> {
    let key = (relation.rel_id, meta.table_id);
    if let Some(proof) = self.identity_proof_map.get(&key)
      && proof.table_version == meta.table_version
      && proof.col_map.rel_col_len == relation.col_li.len()
    {
      return Ok(Rc::clone(proof));
    }
    let key_index_li = Self::identity_index_li(relation)?;
    let col_map = self.relation_col_map(relation, meta)?;
    let mut identity_col_li = Vec::with_capacity(key_index_li.len());
    for idx in key_index_li {
      let Some(&ord) = col_map.col_ord_li.get(idx) else {
        return Err(ReplError::Protocol(String::from(
          "missing identity column descriptor",
        )));
      };
      identity_col_li.push(meta.column_li[ord].col_id);
    }
    let pk_col_li = pk_col_li(meta).map(<[ColId]>::to_vec);
    if let Some(pk_li) = &pk_col_li {
      for &cid in pk_li {
        if !identity_col_li.contains(&cid) {
          let name = meta
            .column(cid)
            .map_or("<unknown>", |column| column.name.as_str());
          return Err(ReplError::Hook(format!(
            "replication identity mismatch on \"{}\": local key column \"{}\" is not a source replica-identity column",
            meta.name, name
          )));
        }
      }
    }
    let proof = Rc::new(IdentityProof {
      table_version: meta.table_version,
      col_map,
      identity_col_li,
      pk_col_li,
    });
    self.identity_proof_map.insert(key, Rc::clone(&proof));
    Ok(proof)
  }

  /// Encodes a local primary-key handle from an inbound identity tuple only.
  ///
  /// Full new tuples, catalog defaults and trigger-rewritten images are never
  /// used to locate the old row, so a source identity that does not cover the
  /// local key cannot silently address another row.
  pub(super) fn identity_handle(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
    proof: &IdentityProof,
  ) -> ReplResult<Handle> {
    let pk_col_li = proof.pk_col_li.as_ref().ok_or_else(|| {
      ReplError::Hook(format!(
        "table \"{}\" has no local primary-key identity for replication lookup",
        meta.name
      ))
    })?;
    let pair_li = self.identity_pair_li(relation, row, meta)?;
    for &cid in pk_col_li {
      if !proof.identity_col_li.contains(&cid) || !pair_li.iter().any(|(id, _)| *id == cid) {
        let name = meta
          .column(cid)
          .map_or("<unknown>", |column| column.name.as_str());
        return Err(ReplError::Hook(format!(
          "replication identity mismatch on \"{}\": local key column \"{}\" has no source identity value",
          meta.name, name
        )));
      }
    }
    inbound_handle(meta, &pair_li)
  }

  pub(super) fn target_table(&self, rel: &InboundRelation) -> ReplResult<(TableMeta, TableStore)> {
    let meta = {
      let dir = self.dir.borrow();
      let schema = dir
        .schema(self.org_id, self.db_id, &rel.nspname)
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "target schema \"{}\" not found in local database",
            rel.nspname
          ))
        })?;
      dir
        .table_in(self.org_id, self.db_id, schema.schema_id, &rel.relname)
        .map(|embed| embed.meta.clone())
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "target table \"{}.{}\" not found in local database",
            rel.nspname, rel.relname
          ))
        })?
    };
    let hcol = handle_col(&meta);
    let store =
      TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((meta, store))
  }

  pub(super) fn leaf_table_li(
    &self,
    parent_table_id: TableId,
  ) -> ReplResult<Vec<(TableMeta, TableStore)>> {
    let mut stack = self
      .tier2
      .partition_child_li(self.org_id, self.db_id, parent_table_id);
    let mut meta_li = Vec::new();
    {
      let dir = self.dir.borrow();
      while let Some(route) = stack.pop() {
        let child_id = TableId::new(route.table_id);
        if self.tier2.is_partitioned(self.org_id, self.db_id, child_id) {
          stack.extend(
            self
              .tier2
              .partition_child_li(self.org_id, self.db_id, child_id),
          );
          continue;
        }
        if let Some(embed) = dir.table_by_id(self.org_id, self.db_id, child_id) {
          meta_li.push(embed.meta.clone());
        }
      }
    }
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      let hcol = handle_col(&meta);
      let store =
        TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
      out.push((meta, store));
    }
    Ok(out)
  }

  pub(super) fn resolve_routed_target(
    &self,
    parent: &TableMeta,
    val_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<WriteTarget> {
    let mut cur_meta = parent.clone();
    let mut cur_row = val_li.to_vec();
    while self
      .tier2
      .is_partitioned(self.org_id, self.db_id, cur_meta.table_id)
    {
      let key_col_li = self
        .tier2
        .partition_key_col_li(self.org_id, self.db_id, cur_meta.table_id)
        .unwrap_or_default();
      let mut key_row: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
      for cid in &key_col_li {
        let datum = cur_row
          .iter()
          .find(|(c, _)| c == cid)
          .map_or(&OwnedDatum::Null, |(_, d)| d);
        let pv = datum_to_part_value(datum).ok_or_else(|| {
          ReplError::Hook(format!(
            "no partition of relation \"{}\" found for row",
            cur_meta.name
          ))
        })?;
        key_row.push(pv);
      }
      let route = self
        .tier2
        .route_partition_row(self.org_id, self.db_id, cur_meta.table_id, &[key_row])
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "missing partition scheme for \"{}\"",
            cur_meta.name
          ))
        })?
        .map_err(ReplError::Hook)?;
      let child_meta = {
        let dir = self.dir.borrow();
        dir
          .table_by_id(self.org_id, self.db_id, TableId::new(route.table_id))
          .map(|embed| embed.meta.clone())
          .ok_or_else(|| {
            ReplError::Hook(format!(
              "partition \"{}\" not found in local database",
              route.child_name
            ))
          })?
      };
      cur_row = remap_row_if_needed(&cur_meta, &child_meta, &cur_row);
      cur_meta = child_meta;
    }
    let hcol = handle_col(&cur_meta);
    let store =
      TableStore::new(cur_meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((cur_meta, store, cur_row))
  }

  pub(super) fn ordered_parent_row(
    parent: &TableMeta,
    val_li: &[(ColId, OwnedDatum)],
  ) -> Vec<OwnedDatum> {
    let mut out = Vec::with_capacity(parent.column_li.len());
    let mut pair_idx = 0usize;
    let mut aligned = true;
    for col in &parent.column_li {
      if col.dropped {
        out.push(OwnedDatum::Null);
        continue;
      }
      if let Some((cid, datum)) = val_li.get(pair_idx)
        && *cid == col.col_id
      {
        out.push(datum.clone());
        pair_idx += 1;
      } else {
        aligned = false;
        break;
      }
    }
    if aligned && pair_idx == val_li.len() {
      return out;
    }
    out.clear();
    let mut by_cid: HashMap<ColId, &OwnedDatum> = HashMap::default();
    by_cid.reserve(val_li.len());
    for (cid, datum) in val_li {
      by_cid.entry(*cid).or_insert(datum);
    }
    for col in &parent.column_li {
      if col.dropped {
        out.push(OwnedDatum::Null);
      } else {
        out.push(
          by_cid
            .get(&col.col_id)
            .copied()
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      }
    }
    out
  }

  pub(super) fn encode_inbound_row(
    &mut self,
    relation: &InboundRelation,
    meta: &TableMeta,
    stored: &[(ColId, OwnedDatum)],
  ) -> ReplResult<InboundRow> {
    let col_map = self.relation_col_map(relation, meta)?;
    let mut by_cid: HashMap<ColId, &OwnedDatum> = HashMap::default();
    by_cid.reserve(stored.len());
    for (cid, datum) in stored {
      by_cid.entry(*cid).or_insert(datum);
    }
    let mut value_li = Vec::with_capacity(relation.col_li.len());
    let mut binary_li = Vec::with_capacity(relation.col_li.len());
    for &ord in &col_map.col_ord_li {
      let target = &meta.column_li[ord];
      let datum = by_cid
        .get(&target.col_id)
        .copied()
        .unwrap_or(&OwnedDatum::Null);
      if datum.is_null() {
        value_li.push(None);
      } else {
        let mut buf = Vec::new();
        encode_datum_text(datum.as_datum(), &mut buf)
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        value_li.push(Some(buf));
      }
      binary_li.push(false);
    }
    Ok(InboundRow {
      value_li,
      binary_li,
    })
  }

  /// Resolves the replica-identity columns of an inbound tuple to target values.
  ///
  /// A full-width tuple is aligned with the relation columns; a key-width tuple
  /// carries only the relation's identity columns in identity order.
  pub(super) fn identity_pair_li(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let key_idx_li = Self::identity_index_li(relation)?;
    let col_map = self.relation_col_map(relation, meta)?;
    if row.value_li.len() == relation.col_li.len() {
      let mut decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
      let mut out = Vec::with_capacity(key_idx_li.len());
      for idx in key_idx_li {
        let Some(&ord) = col_map.col_ord_li.get(idx) else {
          return Err(ReplError::Protocol(String::from(
            "missing identity column descriptor",
          )));
        };
        let target = &meta.column_li[ord];
        let datum = decoded_li
          .get_mut(idx)
          .map(|slot| replace(slot, OwnedDatum::Null))
          .ok_or_else(|| ReplError::Protocol(String::from("missing identity column descriptor")))?;
        let coerced = coerce_for_column(target, datum)
          .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
        out.push((target.col_id, coerced));
      }
      return Ok(out);
    }
    if key_idx_li.len() != row.value_li.len() {
      return Err(ReplError::Protocol(format!(
        "replica key tuple width {} does not match {} key columns",
        row.value_li.len(),
        key_idx_li.len()
      )));
    }
    let mut key_col_li = Vec::with_capacity(key_idx_li.len());
    let mut key_ord_li = Vec::with_capacity(key_idx_li.len());
    for &idx in &key_idx_li {
      let col = relation
        .col_li
        .get(idx)
        .ok_or_else(|| ReplError::Protocol(String::from("missing key column descriptor")))?;
      let Some(&ord) = col_map.col_ord_li.get(idx) else {
        return Err(ReplError::Protocol(String::from(
          "missing key column descriptor",
        )));
      };
      key_col_li.push(col.clone());
      key_ord_li.push(ord);
    }
    let key_rel = InboundRelation {
      rel_id: relation.rel_id,
      nspname: relation.nspname.clone(),
      relname: relation.relname.clone(),
      replica_identity: relation.replica_identity,
      col_li: key_col_li,
    };
    let decoded_li = decode_inbound_row(&key_rel, row, &self.oid_map)?;
    let mut out = Vec::with_capacity(decoded_li.len());
    for (ord, datum) in key_ord_li.into_iter().zip(decoded_li) {
      let target = &meta.column_li[ord];
      let coerced = coerce_for_column(target, datum)
        .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
      out.push((target.col_id, coerced));
    }
    Ok(out)
  }

  /// Resolves the full inbound tuple into column values without encoding a handle.
  pub(super) fn map_full_val_li(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let width = row.value_li.len();
    if width != relation.col_li.len() {
      return Err(ReplError::Protocol(format!(
        "replica tuple width {width} does not match {} relation columns",
        relation.col_li.len()
      )));
    }
    let col_map = self.relation_col_map(relation, meta)?;
    let mut decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(meta.column_li.len());
    for (ord, col_meta) in meta.column_li.iter().enumerate() {
      if col_meta.dropped {
        continue;
      }
      if col_meta.attgenerated != GeneratedKind::None {
        // Publisher values for generated columns are always ignored; the
        // placeholder is overwritten by local recomputation before storage.
        val_li.push((col_meta.col_id, OwnedDatum::Null));
        continue;
      }
      let datum = match col_map.meta_to_rel_li[ord] {
        Some(rel_idx) => {
          let raw_datum = replace(&mut decoded_li[rel_idx], OwnedDatum::Null);
          coerce_for_column(col_meta, raw_datum)
            .map_err(|diag| ReplError::Hook(diag.message.to_string()))?
        }
        None => {
          // Catalog defaults are stored as SQL expression text; parse them into
          // the target column type so the row checksum matches the catalog type.
          let raw_default = col_meta.default_val.clone().unwrap_or(OwnedDatum::Null);
          coerce_for_column(col_meta, raw_default)
            .map_err(|diag| ReplError::Hook(diag.message.to_string()))?
        }
      };
      val_li.push((col_meta.col_id, datum));
    }
    Ok(val_li)
  }

  /// Resolves an inbound UPDATE tuple over the locked target row.
  ///
  /// Only columns the publisher sent overwrite the stored row; target-only
  /// columns keep their locked values instead of falling back to catalog
  /// defaults. A sent column holding SQL `NULL` overwrites with `NULL`, while
  /// a column absent from the tuple keeps the stored value. Unchanged TOAST
  /// columns are already resolved by the subscriber before reaching the sink,
  /// so they arrive as stored payloads and overwrite with the same value.
  pub(super) fn map_update_val_li(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
    old_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let width = row.value_li.len();
    if width != relation.col_li.len() {
      return Err(ReplError::Protocol(format!(
        "replica tuple width {width} does not match {} relation columns",
        relation.col_li.len()
      )));
    }
    let col_map = self.relation_col_map(relation, meta)?;
    let mut decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut old_by_ord: Vec<Option<&OwnedDatum>> = vec![None; meta.column_li.len()];
    for (cid, datum) in old_li {
      if let Some(&ord) = col_map.col_id_to_ord.get(cid) {
        old_by_ord[ord] = Some(datum);
      }
    }
    let mut val_li = Vec::with_capacity(meta.column_li.len());
    for (ord, col_meta) in meta.column_li.iter().enumerate() {
      if col_meta.dropped {
        continue;
      }
      let datum = if col_meta.attgenerated != GeneratedKind::None {
        // A publisher-sent generated value is ignored; local recomputation
        // overwrites this placeholder from the final updated row.
        old_by_ord[ord].cloned().unwrap_or(OwnedDatum::Null)
      } else {
        match col_map.meta_to_rel_li[ord] {
          Some(rel_idx) => {
            let raw_datum = replace(&mut decoded_li[rel_idx], OwnedDatum::Null);
            coerce_for_column(col_meta, raw_datum)
              .map_err(|diag| ReplError::Hook(diag.message.to_string()))?
          }
          None => old_by_ord[ord].cloned().unwrap_or(OwnedDatum::Null),
        }
      };
      val_li.push((col_meta.col_id, datum));
    }
    Ok(val_li)
  }
}
