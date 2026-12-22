//! Inbound row handle resolution, column mapping and trigger images.

use super::*;
use crate::sql::dml_host::col_value;

/// Proof that a source relation identity covers every local key column of a
/// target table generation.
#[derive(Debug, Clone)]
pub(super) struct IdentityProof {
  /// Target table schema generation the proof was established for.
  pub(super) table_version: u64,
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

/// Finds one live target column by exact PostgreSQL identifier match.
fn target_column<'a>(
  meta: &'a TableMeta,
  relation: &InboundRelation,
  name: &str,
) -> ReplResult<&'a anydb_catalog::ColumnMeta> {
  meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str() == name)
    .ok_or_else(|| {
      ReplError::Hook(format!(
        "target table \"{}.{}\" is missing replicated column \"{}\"",
        relation.nspname, relation.relname, name
      ))
    })
}

/// One relation column resolved to its exact target column and decoded value.
struct MappedValue<'a> {
  /// Exact-match target column.
  target: &'a anydb_catalog::ColumnMeta,
  /// Decoded inbound value; `OwnedDatum::Null` represents an explicit SQL NULL.
  datum: OwnedDatum,
}

/// Decodes one full-width inbound row and pairs every relation column
/// descriptor with its exact-match target column and decoded value.
fn decode_mapped_row<'a>(
  meta: &'a TableMeta,
  relation: &InboundRelation,
  row: &InboundRow,
  oid_map: &DynamicOidMap,
) -> ReplResult<Vec<MappedValue<'a>>> {
  let width = row.value_li.len();
  if width != relation.col_li.len() {
    return Err(ReplError::Protocol(format!(
      "replica tuple width {width} does not match {} relation columns",
      relation.col_li.len()
    )));
  }
  let target_li = relation
    .col_li
    .iter()
    .map(|col| target_column(meta, relation, &col.name))
    .collect::<ReplResult<Vec<_>>>()?;
  let decoded_li = decode_inbound_row(relation, row, oid_map)?;
  Ok(
    target_li
      .into_iter()
      .zip(decoded_li)
      .map(|(target, datum)| MappedValue { target, datum })
      .collect(),
  )
}

/// Builds a catalog-order image from column-keyed row values.
pub(super) fn image_of_pair_li(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut out_li = Vec::with_capacity(meta.column_li.len());
  for col in &meta.column_li {
    if col.dropped {
      out_li.push(OwnedDatum::Null);
      continue;
    }
    let value = val_li
      .iter()
      .find(|(cid, _)| *cid == col.col_id)
      .map_or(OwnedDatum::Null, |(_, datum)| datum.clone());
    out_li.push(value);
  }
  RowImage::new(out_li)
}

/// Writes a trigger-rewritten image back into column-keyed row values.
pub(super) fn apply_image_to_pair_li(
  meta: &TableMeta,
  image: &RowImage,
  val_li: &mut Vec<(ColId, OwnedDatum)>,
) {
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
    if let Some(entry) = val_li.iter_mut().find(|(cid, _)| *cid == col.col_id) {
      entry.1 = value.clone();
    } else {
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

  /// Establishes the updatability proof of one relation against one target
  /// table generation, rejecting a local key column absent from the source
  /// replica identity.
  pub(super) fn identity_proof(
    &mut self,
    relation: &InboundRelation,
    meta: &TableMeta,
  ) -> ReplResult<IdentityProof> {
    let key = (relation.rel_id, meta.table_id);
    if let Some(proof) = self.identity_proof_map.get(&key)
      && proof.table_version == meta.table_version
    {
      return Ok(proof.clone());
    }
    let key_index_li = Self::identity_index_li(relation)?;
    let mut identity_col_li = Vec::with_capacity(key_index_li.len());
    for idx in key_index_li {
      let rel_col = relation
        .col_li
        .get(idx)
        .ok_or_else(|| ReplError::Protocol(String::from("missing identity column descriptor")))?;
      let target = target_column(meta, relation, &rel_col.name)?;
      identity_col_li.push(target.col_id);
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
    let proof = IdentityProof {
      table_version: meta.table_version,
      identity_col_li,
      pk_col_li,
    };
    self.identity_proof_map.insert(key, proof.clone());
    Ok(proof)
  }

  /// Encodes a local primary-key handle from an inbound identity tuple only.
  ///
  /// Full new tuples, catalog defaults and trigger-rewritten images are never
  /// used to locate the old row, so a source identity that does not cover the
  /// local key cannot silently address another row.
  pub(super) fn identity_handle(
    &self,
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
    parent
      .column_li
      .iter()
      .map(|col| {
        val_li
          .iter()
          .find(|(cid, _)| *cid == col.col_id)
          .map_or(OwnedDatum::Null, |(_, d)| d.clone())
      })
      .collect()
  }

  pub(super) fn encode_inbound_row(
    relation: &InboundRelation,
    meta: &TableMeta,
    stored: &[(ColId, OwnedDatum)],
  ) -> ReplResult<InboundRow> {
    let mut value_li = Vec::with_capacity(relation.col_li.len());
    let mut binary_li = Vec::with_capacity(relation.col_li.len());
    for col in &relation.col_li {
      let target = target_column(meta, relation, &col.name)?;
      let datum = stored
        .iter()
        .find(|(id, _)| *id == target.col_id)
        .map_or(&OwnedDatum::Null, |(_, d)| d);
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
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let key_idx_li = Self::identity_index_li(relation)?;
    if row.value_li.len() == relation.col_li.len() {
      let mapped_li = decode_mapped_row(meta, relation, row, &self.oid_map)?;
      let mut out = Vec::with_capacity(key_idx_li.len());
      for idx in key_idx_li {
        let mapped = mapped_li
          .get(idx)
          .ok_or_else(|| ReplError::Protocol(String::from("missing identity column descriptor")))?;
        let coerced = coerce_for_column(mapped.target, mapped.datum.clone())
          .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
        out.push((mapped.target.col_id, coerced));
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
    for idx in &key_idx_li {
      let col = relation
        .col_li
        .get(*idx)
        .ok_or_else(|| ReplError::Protocol(String::from("missing key column descriptor")))?;
      key_col_li.push(col.clone());
    }
    let key_rel = InboundRelation {
      rel_id: relation.rel_id,
      nspname: relation.nspname.clone(),
      relname: relation.relname.clone(),
      replica_identity: relation.replica_identity,
      col_li: key_col_li,
    };
    let mapped_li = decode_mapped_row(meta, &key_rel, row, &self.oid_map)?;
    let mut out = Vec::with_capacity(mapped_li.len());
    for mapped in mapped_li {
      let coerced = coerce_for_column(mapped.target, mapped.datum)
        .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
      out.push((mapped.target.col_id, coerced));
    }
    Ok(out)
  }

  /// Resolves the full inbound tuple into column values without encoding a handle.
  pub(super) fn map_full_val_li(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let mapped_li = decode_mapped_row(meta, relation, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped {
        continue;
      }
      if col_meta.attgenerated != GeneratedKind::None {
        // Publisher values for generated columns are always ignored; the
        // placeholder is overwritten by local recomputation before storage.
        val_li.push((col_meta.col_id, OwnedDatum::Null));
        continue;
      }
      let matched = mapped_li
        .iter()
        .find(|mapped| mapped.target.col_id == col_meta.col_id);
      let datum = match matched {
        Some(mapped) => coerce_for_column(col_meta, mapped.datum.clone())
          .map_err(|diag| ReplError::Hook(diag.message.to_string()))?,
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
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
    old_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let mapped_li = decode_mapped_row(meta, relation, row, &self.oid_map)?;
    let mut val_li = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped {
        continue;
      }
      let datum = if col_meta.attgenerated != GeneratedKind::None {
        // A publisher-sent generated value is ignored; local recomputation
        // overwrites this placeholder from the final updated row.
        col_value(old_li, col_meta.col_id)
      } else {
        let matched = mapped_li
          .iter()
          .find(|mapped| mapped.target.col_id == col_meta.col_id);
        match matched {
          Some(mapped) => coerce_for_column(col_meta, mapped.datum.clone())
            .map_err(|diag| ReplError::Hook(diag.message.to_string()))?,
          None => col_value(old_li, col_meta.col_id),
        }
      };
      val_li.push((col_meta.col_id, datum));
    }
    Ok(val_li)
  }
}
