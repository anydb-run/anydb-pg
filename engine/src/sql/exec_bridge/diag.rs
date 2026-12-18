//! Executor error conversion and clock helpers.

use anydb_catalog::Error as CatalogError;
use anydb_runtime::Error as EmbedError;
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
    EmbedError::Org(org_err) => pg_error(org_err.sqlstate(), org_err.to_string()),
    EmbedError::Kv(kv) => pg_error(kv.sqlstate(), kv.to_string()),
    EmbedError::Catalog(cat) => match cat.as_ref() {
      CatalogError::Kv(kv) => pg_error(kv.sqlstate(), kv.to_string()),
      _ => store_diag(EmbedError::Catalog(cat)),
    },
    other => store_diag(other),
  }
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
