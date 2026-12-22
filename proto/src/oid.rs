//! Wire type OIDs, array OIDs and format codes.
//!
//! Scalar and array OIDs come from [`anydb_base::OidMap`], the single
//! PostgreSQL OID source shared with the diagnostics layer.

use anydb_base::{OidMap, SqlType};
use hipstr::LocalHipStr;
use ihash::HashMap;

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

/// Each remote OID has a single current interpretation.
#[derive(Debug, Clone, Copy)]
enum RemoteType {
  Scalar(SqlType),
  Array(SqlType),
}

impl RemoteType {
  fn sql_type(self) -> SqlType {
    match self {
      Self::Scalar(ty) => ty,
      Self::Array(_) => SqlType::AnyArray,
    }
  }

  fn element(self) -> Option<SqlType> {
    match self {
      Self::Scalar(_) => None,
      Self::Array(ty) => Some(ty),
    }
  }
}

/// Session-local extension type OIDs learned from a logical replication stream.
///
/// Built-in OIDs are fixed by [`OidMap::oid`]; extension types are assigned by
/// the publisher, so a subscriber maps the announced `remote_oid` back to its
/// own [`SqlType`] (and element [`SqlType`] for extension arrays). Both
/// directions are kept so a `Relation` frame can resolve its column types and
/// a `Type` frame can be recorded by name.
#[derive(Debug, Clone, Default)]
pub struct DynamicOidMap {
  oid_map: HashMap<u32, RemoteType>,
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
    if let Some(elem_ty) = OidMap::extension_array_element(typname) {
      self.insert_array(remote_oid, typname, elem_ty);
      return Some(SqlType::AnyArray);
    }
    let sql_type = OidMap::extension_type(typname)?;
    self.insert(remote_oid, typname, sql_type);
    Some(sql_type)
  }

  /// Records an explicit scalar mapping learned from a `pg_type` query.
  pub fn insert(&mut self, remote_oid: u32, typname: &str, sql_type: SqlType) -> Option<SqlType> {
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self
      .oid_map
      .insert(remote_oid, RemoteType::Scalar(sql_type))
      .map(RemoteType::sql_type)
  }

  /// Records an explicit extension array mapping learned from a `pg_type` query.
  pub fn insert_array(
    &mut self,
    remote_oid: u32,
    typname: &str,
    elem_type: SqlType,
  ) -> Option<SqlType> {
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self
      .oid_map
      .insert(remote_oid, RemoteType::Array(elem_type))
      .and_then(RemoteType::element)
  }

  /// Local type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve(&self, remote_oid: u32) -> Option<SqlType> {
    self
      .oid_map
      .get(&remote_oid)
      .copied()
      .map(RemoteType::sql_type)
  }

  /// Local array element type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve_array_elem(&self, remote_oid: u32) -> Option<SqlType> {
    self
      .oid_map
      .get(&remote_oid)
      .copied()
      .and_then(RemoteType::element)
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
