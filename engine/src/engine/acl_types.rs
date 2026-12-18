//! Shared constants and persisted payload types for PG ACLs and owners.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};

/// Sentinel grantee identifier representing the built-in `PUBLIC` pseudo-role.
pub(crate) const PUBLIC_ROLE_ID: RoleId = RoleId::new(0);

/// Table/view privilege bits.
pub(crate) const PRIV_SELECT: u16 = 1 << 0;
pub(crate) const PRIV_INSERT: u16 = 1 << 1;
pub(crate) const PRIV_UPDATE: u16 = 1 << 2;
pub(crate) const PRIV_DELETE: u16 = 1 << 3;
pub(crate) const PRIV_TRUNCATE: u16 = 1 << 4;
pub(crate) const PRIV_REFERENCES: u16 = 1 << 5;
pub(crate) const PRIV_TRIGGER: u16 = 1 << 6;
pub(crate) const PRIV_ALL_TABLE: u16 = 0x7F;

/// Database privilege bits.
pub(crate) const PRIV_DB_CREATE: u16 = 1 << 0;
pub(crate) const PRIV_DB_TEMP: u16 = 1 << 1;
pub(crate) const PRIV_DB_CONNECT: u16 = 1 << 2;
pub(crate) const PRIV_DB_ALL: u16 = PRIV_DB_CREATE | PRIV_DB_TEMP | PRIV_DB_CONNECT;

/// Schema privilege bits.
pub(crate) const PRIV_SCHEMA_USAGE: u16 = 1 << 0;
pub(crate) const PRIV_SCHEMA_CREATE: u16 = 1 << 1;
pub(crate) const PRIV_SCHEMA_ALL: u16 = PRIV_SCHEMA_USAGE | PRIV_SCHEMA_CREATE;

/// Sequence privilege bits.
pub(crate) const PRIV_SEQ_USAGE: u16 = 1 << 0;
pub(crate) const PRIV_SEQ_SELECT: u16 = 1 << 1;
pub(crate) const PRIV_SEQ_UPDATE: u16 = 1 << 2;
pub(crate) const PRIV_SEQ_ALL: u16 = PRIV_SEQ_USAGE | PRIV_SEQ_SELECT | PRIV_SEQ_UPDATE;

/// Type privilege bits.
pub(crate) const PRIV_TYPE_USAGE: u16 = 1 << 0;
pub(crate) const PRIV_TYPE_ALL: u16 = PRIV_TYPE_USAGE;

/// Object class stored in the non-table ACL and owner maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum ObjAclKind {
  Database = 1,
  Schema = 2,
  View = 3,
  Sequence = 4,
  Type = 5,
}

impl ObjAclKind {
  /// Decodes one persisted object kind byte.
  pub(crate) const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::Database),
      2 => Some(Self::Schema),
      3 => Some(Self::View),
      4 => Some(Self::Sequence),
      5 => Some(Self::Type),
      _ => None,
    }
  }

  /// Persisted tag byte of this object kind.
  pub(crate) const fn tag(self) -> u8 {
    self as u8
  }
}

/// One grantee privilege bitmap of a persisted ACL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TableAclGrant {
  pub role_id: RoleId,
  pub bits: u16,
  pub grant_option_bits: u16,
  pub grantor: RoleId,
}

/// Persisted table ACL record loaded from `SYS_META_EXT`.
///
/// Every grantee of one table lives in a single record addressed by the table
/// identifier, so dropping the table removes its whole ACL with one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableAclPayload {
  pub table_id: TableId,
  pub grant_li: Vec<TableAclGrant>,
}

/// Persisted non-table object ACL record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjAclPayload {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub grant_li: Vec<TableAclGrant>,
}

/// Persisted non-table object owner record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjOwnerPayload {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub owner_role_id: RoleId,
}

/// Persisted `ALTER DEFAULT PRIVILEGES` record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DefaultAclPayload {
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
  pub bits: u16,
}

/// Persisted `ALTER ROLE <role> SET role = <target>` record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoleDefaultPayload {
  pub role_id: RoleId,
  pub db_id: Option<DatabaseId>,
  pub target_role_id: RoleId,
  pub target_name: String,
}

/// Decoded ACL snapshot entries assembled during catalog reload.
#[derive(Debug, Default)]
pub(crate) struct LoadedAclState {
  pub strict_db_li: Vec<(OrgId, DatabaseId)>,
  pub table_acl_li: Vec<(OrgId, DatabaseId, TableAclPayload)>,
  pub obj_acl_li: Vec<(OrgId, DatabaseId, ObjAclPayload)>,
  pub obj_owner_li: Vec<(OrgId, DatabaseId, ObjOwnerPayload)>,
  pub default_acl_li: Vec<(OrgId, DatabaseId, DefaultAclPayload)>,
  pub role_default_li: Vec<(OrgId, RoleDefaultPayload)>,
}

/// Scope and identity of one non-table object ACL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjAclTarget {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub kind: ObjAclKind,
  pub obj_id: u64,
}

/// Key identifying one `ALTER DEFAULT PRIVILEGES` entry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DefaultAclKey {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
}
