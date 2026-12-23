//! Executor error conversion and clock helpers.

use anydb_catalog::Error as CatalogError;
use anydb_spi_kv::KvErr;
use crate::Error as EmbedError;
use anydb_store::Error as StoreError;

use super::*;

/// Converts an embedded engine error into a `PgDiag`, preserving the SQLSTATE
/// of the root cause (`42710`, `40001`, `08P01`, ...).
///
/// A direct storage failure and one wrapped in a catalog error both keep the
/// KV layer's recovery class instead of collapsing into an internal error, so
/// a client still distinguishes a retryable conflict from a permanent fault.
pub(crate) fn engine_diag(err: EmbedError) -> Box<PgDiag> {
  match err {
    EmbedError::Catalog(cat) => catalog_diag(*cat),
    EmbedError::Ddl(ddl) => pg_error(ddl.sqlstate(), ddl.to_string()),
    EmbedError::Kv(kv) => kv_diag(*kv),
    EmbedError::Cdc(cdc) => pg_error(cdc.sqlstate(), cdc.to_string()),
    EmbedError::Store(store) => pg_error(store.sqlstate(), store.to_string()),
    EmbedError::AutoId(autoid) => pg_error(autoid.sqlstate(), autoid.to_string()),
    EmbedError::Usage(usage) => pg_error(
      usage.sqlstate().unwrap_or(SQLSTATE_INTERNAL_ERROR),
      usage.to_string(),
    ),
    EmbedError::Tenant(tenant_err) => pg_error("XX000", tenant_err.to_string()),
    other => store_diag(other),
  }
}

/// Converts a catalog error into a `PgDiag`, preserving its SQLSTATE.
pub(crate) fn catalog_diag(err: CatalogError) -> Box<PgDiag> {
  pg_error(err.sqlstate(), err.to_string())
}

/// Converts a KV error into a `PgDiag`, preserving its SQLSTATE.
pub(crate) fn kv_diag(err: KvErr) -> Box<PgDiag> {
  pg_error(anydb_spi_kv::kv_err_sqlstate(&err), err.to_string())
}

/// Whether `err` reports a commit-time schema-fence failure.
pub(crate) fn is_schema_fence_err(err: &StoreError) -> bool {
  matches!(
    err,
    StoreError::Catalog(CatalogError::SchemaFence { .. } | CatalogError::FenceTableMissing(_))
  )
}

pub(crate) fn exec_diag(err: ExecError) -> Box<PgDiag> {
  if let ExecError::Base(base) = &err {
    // The shared error carries neutral `table` wording; PostgreSQL reports
    // the relation form with the exact object name.
    match base.as_ref() {
      Error::UndefinedTable(name) => {
        return Box::new(PgErr::relation_does_not_exist(name));
      }
      Error::DuplicateTable(name) => {
        return Box::new(PgErr::relation_already_exists(name));
      }
      _ => {}
    }
    let diag = PgDialect::map_error(base);
    return pg_error(diag.code, diag.message);
  }
  Box::new(err.to_diag())
}

pub(crate) fn store_diag(err: impl fmt::Display) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())
}

pub(crate) fn internal(message: &str) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, message)
}

pub(super) fn plan_diag_err(err: PlanError) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

pub(crate) fn now_sec() -> i64 {
  now_us() / 1_000_000
}
