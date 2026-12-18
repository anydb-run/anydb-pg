//! Call configuration and result payloads for one routine invocation.

use std::rc::Rc;

use anydb_base::OwnedDatum;

/// Where a PL/pgSQL call was entered from.
#[derive(Debug, Clone, Copy)]
pub struct CallCfg {
  /// Direct call from the client, not nested inside another routine.
  pub top_level: bool,
  /// Inside an explicit `BEGIN` transaction block.
  pub explicit_txn: bool,
  /// Fired as a trigger body.
  pub trigger: bool,
}

impl Default for CallCfg {
  fn default() -> Self {
    Self {
      top_level: true,
      explicit_txn: false,
      trigger: false,
    }
  }
}

impl CallCfg {
  /// A function called from inside a statement.
  pub const fn nested() -> Self {
    Self {
      top_level: false,
      explicit_txn: false,
      trigger: false,
    }
  }

  /// A top-level `CALL`, optionally inside an explicit transaction.
  pub const fn top_level_call(explicit_txn: bool) -> Self {
    Self {
      top_level: true,
      explicit_txn,
      trigger: false,
    }
  }
}

/// Result of one routine call.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CallResult {
  /// Scalar return value.
  pub scalar: Option<OwnedDatum>,
  /// Trigger record return value (`NEW`/`OLD` or `None` for `RETURN NULL`).
  pub record: Option<Record>,
  /// `SETOF`, `TABLE` or `OUT` rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Result column names.
  pub col_li: Vec<String>,
}

/// Read-only trigger context exposed as `TG_*` variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriggerCtx {
  /// `TG_NAME`.
  pub name: String,
  /// `TG_WHEN` (`BEFORE`, `AFTER`, or `INSTEAD OF`).
  pub when: &'static str,
  /// `TG_LEVEL` (`ROW` or `STATEMENT`).
  pub level: &'static str,
  /// `TG_OP` (`INSERT`, `UPDATE`, `DELETE`, or `TRUNCATE`).
  pub op: &'static str,
  /// `TG_RELID`.
  pub relid: u32,
  /// `TG_TABLE_NAME`.
  pub table_name: String,
  /// `TG_TABLE_SCHEMA`.
  pub table_schema: String,
  /// `TG_ARGV` strings; `TG_NARGS` is derived from this length.
  pub arg_li: Vec<String>,
}

/// One materialized record variable.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
  /// Lowercased column names.
  pub col_li: Rc<Vec<String>>,
  /// Values aligned with [`Self::col_li`].
  pub val_li: Vec<OwnedDatum>,
}
