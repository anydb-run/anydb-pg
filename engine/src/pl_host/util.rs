//! Shared result and diagnostic helpers for the live PL/pgSQL host.

use anydb_base::{DatabaseId, OidMap, OrgId, OwnedDatum, PG_ERR_TABLE};
use anydb_exec::SyncCheckpoint;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_plpgsql::Error as PlError;
use anydb_plan::BindContext;
use anydb_plugin_core::plugin_err;
use anydb_spi_plugin::PluginResult;
use anydb_spi_tenant::SessionIdentity;
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{Diagnostic, Error, SqlState};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::sql::util::effective_search_path;

/// One column returned by an embedded SQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnDesc {
  /// Column name as reported by the executor.
  pub name: String,
  /// PostgreSQL type OID, zero when unknown.
  pub type_oid: u32,
}

/// Rows plus command tag produced by one SQL statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct SqlOutcome {
  /// Command tag such as `SELECT 3` or `INSERT 0 1`.
  pub tag: String,
  /// Result columns; empty for statements without a result set.
  pub column_li: Vec<ColumnDesc>,
  /// Materialized rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
}

impl SqlOutcome {
  /// Builds an outcome carrying only a command tag.
  pub(crate) fn tagged(tag: impl Into<String>) -> Self {
    Self {
      tag: tag.into(),
      ..Self::default()
    }
  }

  /// Rows affected or returned, as reported by `GET DIAGNOSTICS ROW_COUNT`.
  pub(crate) fn row_count(&self) -> usize {
    for token in self.tag.split_ascii_whitespace().rev() {
      if let Ok(value) = token.parse::<usize>() {
        return value;
      }
    }
    if self.column_li.is_empty() {
      0
    } else {
      self.row_li.len()
    }
  }

  /// First scalar cell of the result set, or `NULL` when empty.
  pub(crate) fn first_datum(&self) -> OwnedDatum {
    self
      .row_li
      .first()
      .and_then(|row| row.first())
      .cloned()
      .unwrap_or(OwnedDatum::Null)
  }
}

/// Maps a dynamic SQLSTATE string onto the catalogue's static code.
///
/// Every SQLSTATE PostgreSQL defines is present in [`PG_ERR_TABLE`], so a
/// routine-level failure keeps its exact code instead of collapsing to
/// `XX000`. A code outside the catalogue has no static spelling and reports
/// `XX000`, the same state PostgreSQL uses for an internal failure.
pub(crate) fn catalog_sqlstate(code: &str) -> &'static str {
  match PG_ERR_TABLE.binary_search_by(|def| def.sqlstate.cmp(code)) {
    Ok(index) => PG_ERR_TABLE[index].sqlstate,
    Err(_) => SQLSTATE_INTERNAL_ERROR,
  }
}

pub(super) fn bind_context(
  auth: &SessionIdentity,
  guc: &HashMap<String, String>,
) -> BindContext<PgDialect> {
  let search_li = effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  BindContext::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz)
}

/// Runs the host checkpoint for one synchronous loop step.
pub(super) fn tick(checkpoint: &SyncCheckpoint, step: usize) -> PluginResult<()> {
  checkpoint
    .tick(step)
    .map_err(|err| plugin_err(err.sqlstate(), err.to_string()))
}

pub(super) fn column_desc(
  output_li: &[anydb_plan::OutputCol],
  name_li: &[LocalHipStr<'static>],
) -> Vec<ColumnDesc> {
  output_li
    .iter()
    .map(|out| ColumnDesc {
      name: name_li
        .get(out.name_id as usize)
        .map_or_else(String::new, |name| name.as_str().to_owned()),
      type_oid: OidMap::oid(out.sql_type).get(),
    })
    .collect()
}

pub(super) fn pl_diag(diag: Box<anydb_base::PgDiag>) -> PlError {
  if diag.sqlstate == "25P04" {
    PlError::SequenceRefill
  } else {
    PlError::raise(diag.sqlstate, diag.message.to_string())
  }
}

pub(super) fn vm_error(error: PlError) -> Error {
  match error {
    PlError::SequenceRefill => Error::Raised(Box::new(Diagnostic::new(
      SqlState::TRANSACTION_TIMEOUT,
      LocalHipStr::from("sequence refill required"),
    ))),
    other => Error::Raised(Box::new(other.to_diag())),
  }
}

/// Whether `sql` starts a statement the DDL dispatcher owns.
pub(super) fn is_pl_utility_ddl(sql: &str) -> bool {
  let trimmed = sql.trim_start_matches(|ch: char| ch.is_whitespace());
  let kw_end = trimmed
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    .unwrap_or(trimmed.len());
  let kw = &trimmed[..kw_end];
  [
    "create", "alter", "drop", "grant", "revoke", "reassign", "truncate", "comment", "refresh",
  ]
  .iter()
  .any(|keyword| kw.eq_ignore_ascii_case(keyword))
}
