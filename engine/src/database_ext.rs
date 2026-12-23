//! PostgreSQL dialect extension static table (`database_ext`, table ID 22).
//!
//! Stores PostgreSQL-specific attributes (`owner_id`, `collation`, `ctype`,
//! `template_id`, `quota_byte`) alongside core control-plane `resource` rows.

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// `database_ext` static table row (id 22).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 22,
  name = "database_ext",
  shard_by = "tenant_id",
  pk = "database_id",
  cdc = "row",
  write_policy = "read_only"
)]
pub struct DatabaseExtRow {
  /// Database identifier matching `resource.resource_id`.
  pub database_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Owner principal identifier (`principal.principal_id`).
  pub owner_id: u64,
  /// Default collation (`datcollate`).
  pub collation: String,
  /// Default character classification (`datctype`).
  pub ctype: String,
  /// Optional template database identifier.
  pub template_id: Option<u64>,
  /// Optional database storage quota in bytes.
  pub quota_byte: Option<u64>,
}

/// Static schema constant for `database_ext` (id 22).
pub const DATABASE_EXT_SCHEMA: TableSchema = DatabaseExtRow::SCHEMA;

/// Ordered slice of PostgreSQL dialect static tables registered by [`crate::PgModule`].
pub const PG_STATIC_SCHEMA_LI: &[TableSchema] = &[DATABASE_EXT_SCHEMA];
