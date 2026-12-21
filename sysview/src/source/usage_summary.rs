//! Materialized usage summaries consumed by per-scope billing views.

use anydb_base::{DatabaseId, OrgId};

/// Materialized summary of one database.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageDbSummary {
  /// Org owning the database.
  pub org_id: OrgId,
  /// Database identifier.
  pub db_id: DatabaseId,
  /// Session user owning the database space.
  pub owner_user_id: u64,
  /// Exclusive hour through which ledger rows were folded in.
  pub as_of_hour: u64,
  /// Logical business data bytes.
  pub data_byte: u64,
  /// Logical database metadata bytes.
  pub meta_byte: u64,
  /// Logical table count.
  pub table_cnt: u64,
  /// Logical object count.
  pub obj_cnt: u64,
}

impl UsageDbSummary {
  /// Total logical bytes of this database.
  #[must_use]
  pub const fn total_byte(&self) -> u64 {
    self.data_byte.saturating_add(self.meta_byte)
  }
}

/// Materialized real-time and monthly summary of one user.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageUserSummary {
  /// Org owning the user.
  pub org_id: OrgId,
  /// Platform user identifier.
  pub user_id: u64,
  /// User display name.
  pub user_name: String,
  /// Exclusive hour through which the stock was updated.
  pub as_of_hour: u64,
  /// Number of databases owned by this user.
  pub db_cnt: u64,
  /// Number of tables owned by this user.
  pub table_cnt: u64,
  /// Number of objects owned by this user.
  pub obj_cnt: u64,
  /// Logical business data bytes owned by this user.
  pub data_byte: u64,
  /// Logical metadata bytes owned by this user.
  pub meta_byte: u64,
  /// Committed user rows read in the billing month.
  pub read_row_cnt: u64,
  /// Committed user rows written in the billing month.
  pub write_row_cnt: u64,
  /// Logical bytes read in the billing month.
  pub read_byte: u64,
  /// Logical bytes written in the billing month.
  pub write_byte: u64,
  /// Settled and pending logical byte-hours in the billing month.
  pub byte_hour: u128,
}

impl UsageUserSummary {
  /// Total logical bytes owned by this user.
  #[must_use]
  pub const fn total_byte(&self) -> u64 {
    self.data_byte.saturating_add(self.meta_byte)
  }
}

/// Materialized real-time and monthly summary of one organization.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageOrgSummary {
  /// Org identifier.
  pub org_id: OrgId,
  /// Exclusive hour through which the stock was updated.
  pub as_of_hour: u64,
  /// Number of databases in this organization.
  pub db_cnt: u64,
  /// Number of tables in this organization.
  pub table_cnt: u64,
  /// Number of objects in this organization.
  pub obj_cnt: u64,
  /// Logical business data bytes of all databases.
  pub data_byte: u64,
  /// Logical database metadata bytes of all databases.
  pub meta_byte: u64,
  /// Organization-level directory metadata bytes.
  pub org_meta_byte: u64,
  /// Committed user rows read in the billing month.
  pub read_row_cnt: u64,
  /// Committed user rows written in the billing month.
  pub write_row_cnt: u64,
  /// Logical bytes read in the billing month.
  pub read_byte: u64,
  /// Logical bytes written in the billing month.
  pub write_byte: u64,
  /// Settled and pending logical byte-hours in the billing month.
  pub byte_hour: u128,
}

impl UsageOrgSummary {
  /// Total logical bytes of this organization.
  #[must_use]
  pub const fn total_byte(&self) -> u64 {
    self
      .data_byte
      .saturating_add(self.meta_byte)
      .saturating_add(self.org_meta_byte)
  }
}

