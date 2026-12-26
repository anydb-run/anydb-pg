//! Static PostgreSQL engine module registration.
//!
//! Exposes [`PgModule`] for compile-time protocol server registration and
//! dialect static table schema discovery (`database_ext`, table ID 22).

use anydb_spi_proto::ServerModule;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

use crate::database_ext::PG_STATIC_SCHEMA_LI;

/// Statically registered PostgreSQL module.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgModule;

impl ServerModule for PgModule {
  const ENGINE: EngineId = EngineId::PG;
  const NAME: &'static str = "pg";
  const CONF_KEY: &'static str = "pg";
  const DEFAULT_PORT: u16 = 5432;
}

impl PgModule {
  /// Native PostgreSQL dialect static tables registered by this module.
  #[inline]
  #[must_use]
  pub const fn static_schema_li(&self) -> &'static [TableSchema] {
    PG_STATIC_SCHEMA_LI
  }
}
