//! Key-suffix helpers shared by the pushdown range builders.

use anydb_base::{KeyBound, KeyRange};
use anydb_catalog::{HandleLayout, IndexMeta, TableMeta};
use anydb_index::index_prefix;
use anydb_tuple::{INT_HANDLE_LEN, INT_TAG};
use ordkey::{prefix_end, prefix_end_in_place};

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
pub(super) fn range_key_suffix(int_handle: bool, key: &[u8]) -> Option<&[u8]> {
  if !int_handle {
    return Some(key);
  }
  key
    .strip_prefix(&[INT_TAG])
    .filter(|rest| rest.len() == INT_HANDLE_LEN)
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
  let endpoint = |suffix: &[u8], advance: bool| {
    let mut out = Vec::with_capacity(base_prefix.len() + suffix.len());
    out.extend_from_slice(&base_prefix);
    out.extend_from_slice(suffix);
    (!advance || prefix_end_in_place(&mut out)).then_some(out)
  };
  let mut min_start: Option<Vec<u8>> = None;
  let mut max_stop: Option<Vec<u8>> = None;
  for range in range_li {
    if matches!(range.begin, KeyBound::Unbounded) && matches!(range.end, KeyBound::Unbounded) {
      return None;
    }
    let range_begin = match &range.begin {
      KeyBound::Unbounded => base_prefix.clone(),
      KeyBound::Included(key) => endpoint(key, false)?,
      KeyBound::Excluded(key) => endpoint(key, true)?,
    };
    let range_end = match &range.end {
      KeyBound::Unbounded => prefix_end(&base_prefix)?,
      KeyBound::Excluded(key) => endpoint(key, false)?,
      KeyBound::Included(key) => endpoint(key, true)?,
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
