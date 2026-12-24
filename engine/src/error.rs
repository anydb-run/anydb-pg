//! Embedded PostgreSQL engine error types.

use core::result;

use thiserror::Error;

/// Result alias of the embedded PostgreSQL engine.
pub type Result<T> = result::Result<T, Error>;

/// Failure of one embedded engine operation.
#[derive(Debug, Error)]
pub enum Error {
  /// Catalog metadata failure.
  #[error(transparent)]
  Catalog(Box<anydb_catalog::Error>),
  /// DDL / GC queue failure.
  #[error(transparent)]
  Ddl(Box<anydb_ddl::Error>),
  /// Storage backend failure.
  #[error(transparent)]
  Kv(Box<anydb_spi_kv::KvErr>),
  /// Ordered catalog CDC pipeline failure.
  #[error(transparent)]
  Cdc(Box<anydb_cdc::Error>),
  /// Transactional table store failure.
  #[error(transparent)]
  Store(Box<anydb_store::Error>),
  /// Auto-increment cache failure.
  #[error(transparent)]
  AutoId(Box<anydb_autoid::AutoIdErr>),
  /// Usage accumulation or persistence failure.
  #[error(transparent)]
  Usage(Box<anydb_usage::Error>),
  /// Tenant control-plane failure.
  #[error(transparent)]
  Tenant(Box<anydb_tenant::Error>),
  /// Static relational SPI failure.
  #[error(transparent)]
  Rel(Box<anydb_spi_rel::RelErr>),
  /// Protocol-neutral SQL SPI failure.
  #[error(transparent)]
  Sql(Box<anydb_spi_sql::SqlErr>),
  /// Invalid configuration value.
  #[error("configuration: {0}")]
  Config(Box<String>),
  /// A second instance tried to spawn the single Infra core.
  #[error("another AnyDbInstance already owns the process Infra core")]
  DuplicateInstance,
  /// Session-level engine failure.
  #[error("session: {0}")]
  Session(Box<String>),
  /// Runtime assembly failure.
  #[error("runtime: {0}")]
  Runtime(Box<String>),
  /// Cross-core mesh failure.
  #[error(transparent)]
  Mesh(Box<hio_mesh::MeshError>),
}

macro_rules! boxed_from {
  ($variant:ident, $ty:path) => {
    impl From<$ty> for Error {
      #[inline]
      fn from(err: $ty) -> Self {
        Self::$variant(Box::new(err))
      }
    }
  };
}

boxed_from!(Catalog, anydb_catalog::Error);
boxed_from!(Ddl, anydb_ddl::Error);
boxed_from!(Kv, anydb_spi_kv::KvErr);
boxed_from!(Cdc, anydb_cdc::Error);
boxed_from!(Store, anydb_store::Error);
boxed_from!(AutoId, anydb_autoid::AutoIdErr);
boxed_from!(Usage, anydb_usage::Error);
boxed_from!(Tenant, anydb_tenant::Error);
boxed_from!(Rel, anydb_spi_rel::RelErr);
boxed_from!(Sql, anydb_spi_sql::SqlErr);
boxed_from!(Mesh, hio_mesh::MeshError);

impl From<anydb_base::Error> for Error {
  #[inline]
  fn from(err: anydb_base::Error) -> Self {
    Self::Catalog(Box::new(anydb_catalog::Error::from(err)))
  }
}

impl Error {
  /// Builds an invalid-configuration failure.
  #[must_use]
  pub fn config(message: impl Into<String>) -> Self {
    Self::Config(Box::new(message.into()))
  }

  /// Builds a session-level failure.
  #[must_use]
  pub fn session(message: impl Into<String>) -> Self {
    Self::Session(Box::new(message.into()))
  }

  /// Builds a runtime-assembly failure.
  #[must_use]
  pub fn runtime(message: impl Into<String>) -> Self {
    Self::Runtime(Box::new(message.into()))
  }
}
