//! Wire type OIDs, array OIDs and format codes.
//!
//! Scalar and array OIDs come from [`anydb_pg_err::OidMap`], the single
//! PostgreSQL OID source shared with the diagnostics layer.

use anydb_base::{Oid, SqlType};
use anydb_pg_err::OidMap;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::value::RECORD_ARRAY_OID;

/// Format of a parameter or result column.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum FormatCode {
  /// Textual representation.
  #[default]
  Text = 0,
  /// Binary representation.
  Binary = 1,
}

impl FormatCode {
  /// Wire encoding.
  #[inline]
  pub const fn as_i16(self) -> i16 {
    self as i16
  }

  /// Decodes the wire value, rejecting values outside `0..=1`.
  #[inline]
  pub const fn from_i16(value: i16) -> Option<Self> {
    match value {
      0 => Some(Self::Text),
      1 => Some(Self::Binary),
      _ => None,
    }
  }

  /// Whether this is the binary format.
  #[inline]
  pub const fn is_binary(self) -> bool {
    matches!(self, Self::Binary)
  }
}

/// PostgreSQL wire OID of `sql_type`.
///
/// Kept as a protocol-crate alias for the CLI and embedded front ends; the
/// table itself lives in [`anydb_pg_err::OidMap`].
#[inline]
pub const fn type_oid(sql_type: SqlType) -> Oid {
  OidMap::oid(sql_type)
}

/// Reverse of [`type_oid`].
#[inline]
pub const fn type_from_oid(oid: Oid) -> Option<SqlType> {
  OidMap::from_oid(oid)
}

/// OID of the one-dimensional array of `sql_type`.
#[inline]
pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
  OidMap::array_oid(sql_type)
}

/// Element type of a one-dimensional array OID.
///
/// `_record` has no scalar [`SqlType`] pair, so its anonymous `record` element
/// is reported explicitly.
#[inline]
pub const fn element_oid(array_oid: Oid) -> Option<SqlType> {
  if array_oid.0 == RECORD_ARRAY_OID {
    return Some(SqlType::Record);
  }
  OidMap::element_type(array_oid)
}

/// Whether `oid` names a one-dimensional array.
#[inline]
pub const fn is_array_oid(oid: Oid) -> bool {
  element_oid(oid).is_some()
}

/// `typlen` advertised in `RowDescription`, `-1` for variable width.
#[inline]
pub const fn type_len(sql_type: SqlType) -> i16 {
  OidMap::type_len(sql_type)
}

/// Extension type named `name`, or `None` for a standard PostgreSQL type.
pub use anydb_pg_err::{extension_array_element, extension_type};

/// Session-local extension type OIDs learned from a logical replication stream.
///
/// Built-in OIDs are fixed by [`OidMap::oid`]; extension types are assigned by
/// the publisher, so a subscriber maps the announced `remote_oid` back to its
/// own [`SqlType`] (and element [`SqlType`] for extension arrays). Both
/// directions are kept so a `Relation` frame can resolve its column types and
/// a `Type` frame can be recorded by name.
#[derive(Debug, Clone, Default)]
pub struct DynamicOidMap {
  /// Remote OID to the local scalar type (or [`SqlType::AnyArray`] for arrays).
  oid_map: HashMap<u32, SqlType>,
  /// Remote array OID to the local extension element type.
  array_elem_map: HashMap<u32, SqlType>,
  /// Type name to the remote OID that announced it.
  name_map: HashMap<LocalHipStr<'static>, u32>,
}

impl DynamicOidMap {
  /// Creates an empty registry.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one announced extension type (scalar or array) and returns its
  /// local type (`SqlType::AnyArray` when `typname` names an extension array).
  ///
  /// A name outside the extension set is ignored and reported as `None`.
  pub fn learn(&mut self, remote_oid: u32, typname: &str) -> Option<SqlType> {
    if let Some(elem_ty) = extension_array_element(typname) {
      self.array_elem_map.insert(remote_oid, elem_ty);
      self.oid_map.insert(remote_oid, SqlType::AnyArray);
      self.name_map.insert(LocalHipStr::from(typname), remote_oid);
      return Some(SqlType::AnyArray);
    }
    let sql_type = extension_type(typname)?;
    self.array_elem_map.remove(&remote_oid);
    self.oid_map.insert(remote_oid, sql_type);
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    Some(sql_type)
  }

  /// Records an explicit scalar mapping learned from a `pg_type` query.
  pub fn insert(&mut self, remote_oid: u32, typname: &str, sql_type: SqlType) -> Option<SqlType> {
    // Overwriting an OID with a scalar drops any stale array element mapping.
    self.array_elem_map.remove(&remote_oid);
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self.oid_map.insert(remote_oid, sql_type)
  }

  /// Records an explicit extension array mapping learned from a `pg_type` query.
  pub fn insert_array(
    &mut self,
    remote_oid: u32,
    typname: &str,
    elem_type: SqlType,
  ) -> Option<SqlType> {
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self.oid_map.insert(remote_oid, SqlType::AnyArray);
    self.array_elem_map.insert(remote_oid, elem_type)
  }

  /// Local type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve(&self, remote_oid: u32) -> Option<SqlType> {
    self.oid_map.get(&remote_oid).copied()
  }

  /// Local array element type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve_array_elem(&self, remote_oid: u32) -> Option<SqlType> {
    self.array_elem_map.get(&remote_oid).copied()
  }

  /// Remote OID previously learned for `typname`.
  #[inline]
  pub fn oid_of(&self, typname: &str) -> Option<u32> {
    self.name_map.get(typname).copied()
  }

  /// Number of learned type OIDs.
  #[inline]
  pub fn len(&self) -> usize {
    self.oid_map.len()
  }

  /// Whether no extension type was learned yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.oid_map.is_empty()
  }
}
