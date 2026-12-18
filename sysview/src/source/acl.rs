//! Table privilege bits exposed by the metadata source.

/// `SELECT` on a table or view.
pub const PRIV_SELECT: u16 = 1 << 0;
/// `INSERT` on a table or view.
pub const PRIV_INSERT: u16 = 1 << 1;
/// `UPDATE` on a table or view.
pub const PRIV_UPDATE: u16 = 1 << 2;
/// `DELETE` on a table or view.
pub const PRIV_DELETE: u16 = 1 << 3;
/// `TRUNCATE` on a table.
pub const PRIV_TRUNCATE: u16 = 1 << 4;
/// `REFERENCES` on a table or column.
pub const PRIV_REFERENCES: u16 = 1 << 5;
/// `TRIGGER` on a table.
pub const PRIV_TRIGGER: u16 = 1 << 6;
/// Every privilege PostgreSQL defines for a table.
pub const PRIV_ALL: u16 = PRIV_SELECT
  | PRIV_INSERT
  | PRIV_UPDATE
  | PRIV_DELETE
  | PRIV_TRUNCATE
  | PRIV_REFERENCES
  | PRIV_TRIGGER;

/// One `(grantee role, granted privilege bits)` ACL entry.
pub type TableAclEntry = (anydb_base::RoleId, u16);

/// One `(grantee role, granted privilege bits, grant-option bits, grantor role)` ACL entry.
pub type TableAclGrantEntry = (anydb_base::RoleId, u16, u16, anydb_base::RoleId);

/// Object-ACL kind tag for non-table catalog objects.
pub(crate) const OBJ_ACL_DB: u8 = 1;
pub(crate) const OBJ_ACL_SCHEMA: u8 = 2;
pub(crate) const OBJ_ACL_VIEW: u8 = 3;
pub(crate) const OBJ_ACL_SEQUENCE: u8 = 4;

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

/// Privileges a column-level check accepts.
pub const PRIV_COLUMN_ALL: u16 = PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_REFERENCES;

/// One persisted `ALTER DEFAULT PRIVILEGES` entry exposed to `pg_default_acl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefaultAclMeta {
  /// Role whose future objects inherit this default ACL.
  pub owner_id: anydb_base::RoleId,
  /// Schema scope (`DEFAULT_SCHEMA_ID` when omitted).
  pub schema_id: anydb_base::SchemaId,
  /// Object class (`0` = table, `1` = sequence, `2` = routine).
  pub obj_kind: u8,
  /// Grantee role (`RoleId::new(0)` for `PUBLIC`).
  pub grantee_id: anydb_base::RoleId,
  /// Granted privilege bitmask.
  pub bits: u16,
}
