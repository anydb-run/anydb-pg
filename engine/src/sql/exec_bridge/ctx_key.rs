//! Key-suffix helpers shared by the pushdown range builders.

use anydb_base::SqlType;
use anydb_catalog::{ConstraintKind, TableMeta};
use anydb_plan::opt::scope_prefix;
use anydb_tuple::{INT_HANDLE_LEN, INT_TAG};

use super::prelude::handle_col;

/// Whether the table row key stores a bare integer handle.
pub(super) fn table_has_int_handle(meta: &TableMeta) -> bool {
  if meta.scope_id.is_some() {
    return false;
  }
  let handle_col = handle_col(meta);
  let int_type = meta.column(handle_col).is_some_and(|col| {
    matches!(
      col.pg_type,
      SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Year
    )
  });
  int_type
    && meta
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .is_none_or(|pk| pk.col_li.len() <= 1)
}

/// Converts one memcomparable key bound into a row handle suffix.
pub(super) fn range_key_suffix(meta: &TableMeta, int_handle: bool, key: &[u8]) -> Option<Vec<u8>> {
  let suffix = match meta.scope_id {
    Some(scope) => key.strip_prefix(scope_prefix(scope).as_slice())?,
    None => key,
  };
  if !int_handle {
    return Some(suffix.to_vec());
  }
  if let Some(rest) = suffix.strip_prefix(&[INT_TAG])
    && rest.len() == INT_HANDLE_LEN
  {
    return Some(rest.to_vec());
  }
  (suffix.len() == INT_HANDLE_LEN).then(|| suffix.to_vec())
}

/// Converts one memcomparable key bound into an index key suffix.
pub(super) fn index_key_suffix<'a>(meta: &TableMeta, key: &'a [u8]) -> Option<&'a [u8]> {
  match meta.scope_id {
    Some(scope) => key.strip_prefix(scope_prefix(scope).as_slice()),
    None => Some(key),
  }
}
