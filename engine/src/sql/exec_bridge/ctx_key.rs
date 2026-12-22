//! Key-suffix helpers shared by the pushdown range builders.

use anydb_catalog::{HandleLayout, IndexMeta, TableMeta};
use anydb_base::{KeyBound, KeyRange, strinc};
use anydb_index::index_prefix;
use anydb_tuple::{INT_HANDLE_LEN, INT_TAG};

/// Whether the table row key stores a bare integer handle.
///
/// An invalid primary-key descriptor returns `false` so pushdown declines the
/// optimization instead of interpreting a malformed table as an integer handle.
pub(super) fn table_has_int_handle(meta: &TableMeta) -> bool {
  matches!(
    meta.handle_layout(),
    Ok(HandleLayout::RowId | HandleLayout::IntPk(_))
  )
}

/// Converts one memcomparable key bound into a row handle suffix.
pub(super) fn range_key_suffix(meta: &TableMeta, int_handle: bool, key: &[u8]) -> Option<Vec<u8>> {
  let _ = meta;
  if !int_handle {
    return Some(key.to_vec());
  }
  key
    .strip_prefix(&[INT_TAG])
    .filter(|rest| rest.len() == INT_HANDLE_LEN)
    .map(<[u8]>::to_vec)
}

/// Converts one memcomparable key bound into an index key suffix.
pub(super) fn index_key_suffix<'a>(meta: &TableMeta, key: &'a [u8]) -> Option<&'a [u8]> {
  let _ = meta;
  Some(key)
}

/// Half-open index key range bytes `(start, end)`.
pub(crate) type IndexKeySpan = (Vec<u8>, Vec<u8>);

/// Converts splitter index range bounds into one bounding full index key span.
pub(crate) fn pushdown_index_range(
  meta: &TableMeta,
  index: &IndexMeta,
  range_li: &[KeyRange],
) -> Option<IndexKeySpan> {
  if range_li.is_empty() {
    return None;
  }
  let base_prefix = index_prefix(meta.phys_table_id, index.index_id).ok()?;
  let prefix_end = strinc(&base_prefix)?;
  let mut min_start: Option<Vec<u8>> = None;
  let mut max_stop: Option<Vec<u8>> = None;
  for range in range_li {
    if matches!(range.begin, KeyBound::Unbounded) && matches!(range.end, KeyBound::Unbounded) {
      return None;
    }
    let range_begin = match &range.begin {
      KeyBound::Unbounded => base_prefix.clone(),
      KeyBound::Included(key) => {
        let suffix = index_key_suffix(meta, key)?;
        let mut out = base_prefix.clone();
        out.extend_from_slice(suffix);
        out
      }
      KeyBound::Excluded(key) => {
        let suffix = index_key_suffix(meta, key)?;
        let mut out = base_prefix.clone();
        out.extend_from_slice(suffix);
        strinc(&out)?
      }
    };
    let range_end = match &range.end {
      KeyBound::Unbounded => prefix_end.clone(),
      KeyBound::Excluded(key) => {
        let suffix = index_key_suffix(meta, key)?;
        let mut out = base_prefix.clone();
        out.extend_from_slice(suffix);
        out
      }
      KeyBound::Included(key) => {
        let suffix = index_key_suffix(meta, key)?;
        let mut out = base_prefix.clone();
        out.extend_from_slice(suffix);
        strinc(&out)?
      }
    };
    min_start = Some(match min_start {
      Some(prev) => prev.min(range_begin),
      None => range_begin,
    });
    max_stop = Some(match max_stop {
      Some(prev) => prev.max(range_end),
      None => range_end,
    });
  }
  Some((min_start?, max_stop?))
}
