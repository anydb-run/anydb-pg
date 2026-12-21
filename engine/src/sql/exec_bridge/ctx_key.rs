//! Key-suffix helpers shared by the pushdown range builders.

use anydb_catalog::{HandleLayout, TableMeta};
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
