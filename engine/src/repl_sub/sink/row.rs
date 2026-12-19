//! Inbound row handle resolution, column mapping and trigger images.

use crate::sql::dml_host::col_value;

use super::*;

type MappedRow = (Handle, Vec<(ColId, OwnedDatum)>);

/// Encodes the handle of an inbound row from its handle column type.
///
/// Replication must never address a row with a fabricated key: a value that
/// cannot be encoded losslessly into the handle column type is a fault.
fn replay_handle(meta: &TableMeta, hcol: ColId, row: &[(ColId, OwnedDatum)]) -> ReplResult<Handle> {
  let col_ty = meta
    .column(hcol)
    .ok_or_else(|| ReplError::Hook(format!("missing handle column {}", hcol.get())))?
    .pg_type;
  let value = row
    .iter()
    .find(|(cid, _)| *cid == hcol)
    .map_or(&OwnedDatum::Null, |(_, datum)| datum);
  anydb_exec::pk_handle_of_value(value, col_ty)
    .map_err(|err| ReplError::Hook(format!("handle encoding failed: {err}")))
}

/// Encodes the storage handle of one inbound row.
///
/// A declared primary key that cannot be encoded is a replication fault: the
/// synthetic single-column fallback would address a row that never matches the
/// source. Only a genuinely primary-key-less table uses that fallback.
fn inbound_handle(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> ReplResult<Handle> {
  if let Some(handle) = encode_pk_handle(meta, val_li) {
    return Ok(handle);
  }
  if pk_col_li(meta).is_some() {
    return Err(ReplError::Hook(format!(
      "primary key of \"{}\" cannot be encoded into a row handle",
      meta.name
    )));
  }
  replay_handle(meta, handle_col(meta), val_li)
}

/// Builds a catalog-order image from column-keyed row values.
pub(super) fn image_of_pairs(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut values = Vec::with_capacity(meta.column_li.len());
  for col in &meta.column_li {
    if col.dropped {
      values.push(OwnedDatum::Null);
      continue;
    }
    let value = val_li
      .iter()
      .find(|(cid, _)| *cid == col.col_id)
      .map_or(OwnedDatum::Null, |(_, datum)| datum.clone());
    values.push(value);
  }
  RowImage::new(values)
}

/// Writes a trigger-rewritten image back into column-keyed row values.
pub(super) fn apply_image_to_pairs(
  meta: &TableMeta,
  image: &RowImage,
  val_li: &mut Vec<(ColId, OwnedDatum)>,
) {
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped || col.attgenerated != GeneratedKind::None {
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

impl<B: KvClient> EmbedInboundSink<B> {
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

  pub(super) fn resolve_write_target(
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
    let handle = inbound_handle(&cur_meta, &cur_row)?;
    let store =
      TableStore::new(cur_meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((cur_meta, store, handle, cur_row))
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
      let col_id = meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str() == col.name)
        .or_else(|| {
          meta
            .column_li
            .iter()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(&col.name))
        })
        .map(|c| c.col_id);
      let datum = col_id
        .and_then(|cid| stored.iter().find(|(id, _)| *id == cid))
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

  fn map_full_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<MappedRow> {
    let val_li = self.map_full_values(relation, row, meta)?;
    let handle = inbound_handle(meta, &val_li)?;
    Ok((handle, val_li))
  }

  /// Resolves the full inbound tuple into column values without encoding a handle.
  pub(super) fn map_full_values(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped || col_meta.attgenerated != GeneratedKind::None {
        continue;
      }
      let matched = relation
        .col_li
        .iter()
        .enumerate()
        .find(|(_, c)| c.name == col_meta.name.as_str())
        .or_else(|| {
          relation
            .col_li
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(col_meta.name.as_str()))
        });
      let datum = match matched.and_then(|(idx, _)| decoded_li.get(idx).cloned()) {
        Some(raw_datum) => coerce_for_column(col_meta, raw_datum)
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
  pub(super) fn map_update_values(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
    old_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut val_li = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped {
        continue;
      }
      let matched = relation
        .col_li
        .iter()
        .enumerate()
        .find(|(_, c)| c.name == col_meta.name.as_str())
        .or_else(|| {
          relation
            .col_li
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(col_meta.name.as_str()))
        });
      let datum = match matched.map(|(idx, _)| (idx, row.value_li.get(idx))) {
        Some((idx, Some(Some(_)))) => {
          let raw_datum = decoded_li.get(idx).cloned().unwrap_or(OwnedDatum::Null);
          coerce_for_column(col_meta, raw_datum)
            .map_err(|diag| ReplError::Hook(diag.message.to_string()))?
        }
        Some((_, Some(None))) => OwnedDatum::Null,
        Some((_, None)) | None => col_value(old_li, col_meta.col_id),
      };
      val_li.push((col_meta.col_id, datum));
    }
    Ok(val_li)
  }

  pub(super) fn extract_handle_from_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Handle> {
    // A full old row follows the same path as an insert, so composite primary
    // keys produce the same encoded handle on both sides of an UPDATE.
    if row.value_li.len() == relation.col_li.len() {
      return self
        .map_full_row(relation, row, meta)
        .map(|(handle, _)| handle);
    }
    let key_idx_li = relation.key_index_li();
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
    let decoded_li = decode_inbound_row(&key_rel, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(decoded_li.len());
    for (key_col, datum) in key_rel.col_li.iter().zip(decoded_li) {
      let Some(target) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.eq_ignore_ascii_case(&key_col.name))
      else {
        continue;
      };
      let coerced = coerce_for_column(target, datum)
        .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
      val_li.push((target.col_id, coerced));
    }
    inbound_handle(meta, &val_li)
  }
}
