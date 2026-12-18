//! Flat-row to catalog-order conversions used by the host hooks.

use super::*;

/// Position of `col` inside `projection`.
fn slot_of(projection: &[ColId], col: ColId) -> Option<usize> {
  projection.iter().position(|item| *item == col)
}

/// Ordinal of a source column in the destination descriptor, matched by name
/// when the row comes from a partition child with a different column order.
fn dst_ordinal(
  dst: &TableMeta,
  src: &TableMeta,
  projection: &[ColId],
  slot: usize,
) -> Option<usize> {
  let col = projection.get(slot)?;
  if dst.table_id == src.table_id {
    return dst
      .column_li
      .iter()
      .position(|column| column.col_id == *col);
  }
  let name = src.column(*col)?.name.as_str();
  dst
    .column_li
    .iter()
    .position(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name))
}

/// Builds a destination-order row image from a flat source-projection row.
pub(super) fn image_of(
  dst: &TableMeta,
  src: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> RowImage {
  let mut val_li = Vec::with_capacity(dst.column_li.len());
  for column in &dst.column_li {
    if column.dropped {
      val_li.push(OwnedDatum::Null);
      continue;
    }
    let value = if dst.table_id == src.table_id {
      slot_of(projection, column.col_id)
        .and_then(|slot| row.get(slot))
        .cloned()
    } else {
      src
        .column_li
        .iter()
        .position(|item| {
          !item.dropped
            && item
              .name
              .as_str()
              .eq_ignore_ascii_case(column.name.as_str())
        })
        .and_then(|src_ord| {
          let col = src.column_li.get(src_ord)?.col_id;
          slot_of(projection, col)
        })
        .and_then(|slot| row.get(slot))
        .cloned()
    };
    val_li.push(value.unwrap_or(OwnedDatum::Null));
  }
  RowImage::new(val_li)
}

/// Writes a destination-order image back into a flat source-projection row.
pub(super) fn apply_image(
  dst: &TableMeta,
  src: &TableMeta,
  projection: &[ColId],
  image: &RowImage,
  row: &mut [OwnedDatum],
) {
  for slot in 0..projection.len() {
    let Some(ordinal) = dst_ordinal(dst, src, projection, slot) else {
      continue;
    };
    let Some(value) = image.val_li.get(ordinal) else {
      continue;
    };
    if let Some(target) = row.get_mut(slot) {
      *target = value.clone();
    }
  }
}

/// Converts a flat source-projection row into a parent column-keyed row.
pub(super) fn parent_pairs(
  dst: &TableMeta,
  src: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> Vec<(ColId, OwnedDatum)> {
  let mut out = Vec::with_capacity(projection.len());
  for slot in 0..projection.len() {
    let Some(ordinal) = dst_ordinal(dst, src, projection, slot) else {
      continue;
    };
    let Some(value) = row.get(slot) else {
      continue;
    };
    if let Some(column) = dst.column_li.get(ordinal) {
      out.push((column.col_id, value.clone()));
    }
  }
  out
}

/// Maps every parent projection slot to the matching child column identifier.
pub(super) fn child_projection(
  parent: &TableMeta,
  child: &TableMeta,
  parent_proj: &[ColId],
) -> Vec<ColId> {
  parent_proj
    .iter()
    .map(|col| {
      if parent.table_id == child.table_id {
        return *col;
      }
      parent
        .column(*col)
        .and_then(|column| {
          child.column_li.iter().find(|item| {
            !item.dropped
              && item
                .name
                .as_str()
                .eq_ignore_ascii_case(column.name.as_str())
          })
        })
        .map_or(*col, |column| column.col_id)
    })
    .collect()
}
