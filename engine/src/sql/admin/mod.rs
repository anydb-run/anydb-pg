//! Shared `<prefix>_sys` control-plane routing for the `anydb` SQL schema.

use anydb_base::SqlType;
use anydb_exec::DataRow;
use anydb_kv::KvClient;
use anydb_pg_parser::{Parsed, StmtId};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::PlanIr;
use ihash::HashMap;

use crate::sql::EmbedSqlSession;

use super::text::{ReadOnlyViolation, ast_read_only_violation, plan_read_only_violation};

mod ast;
mod dml;
mod dml_billing;
mod error;
mod func;
mod identity;
mod scan;

/// Preloaded `anydb.*` rows keyed by system relation OID.
pub(crate) type AdminRowMap = HashMap<u32, Vec<DataRow>>;

pub(crate) use dml::AdminDmlReq;
pub(crate) use error::admin_err_diag;
pub(crate) use func::AdminFuncReq;
pub(crate) use identity::admin_identity_of;
pub(crate) use scan::{has_admin_view, preload_admin_row_map};

/// Extended-protocol description of an `anydb.*` DML or recovery statement.
pub(in crate::sql) struct AdminStmtDesc {
  pub(in crate::sql) param_oid_li: Vec<u32>,
  pub(in crate::sql) col_name_li: Vec<String>,
  pub(in crate::sql) col_ty_li: Vec<SqlType>,
}

fn guc_bool_on(raw: &str) -> bool {
  matches!(
    raw.trim().to_ascii_lowercase().as_str(),
    "on" | "true" | "1" | "yes" | "t"
  )
}

impl<B: KvClient> EmbedSqlSession<B> {
  /// Whether the session default starts new transactions read-only.
  pub(in crate::sql) fn default_transaction_read_only(&self) -> bool {
    self
      .guc
      .map
      .get("default_transaction_read_only")
      .is_some_and(|value| guc_bool_on(value))
  }

  /// Whether the current transaction forbids write statements.
  pub(in crate::sql) fn admin_read_only(&self) -> bool {
    if self.txn.explicit {
      self.txn.read_only
    } else {
      self.default_transaction_read_only()
    }
  }

  /// Rejects a parsed read-only statement before execution.
  pub(in crate::sql) fn check_read_only_ast(
    &self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> PgResult<()> {
    if !self.admin_read_only() {
      return Ok(());
    }
    Self::read_only_diag(ast_read_only_violation(parsed, stmt_id))
  }

  /// Rejects a bound plan that writes, row-locks or advances a sequence while
  /// the session is read-only.
  pub(in crate::sql) fn check_read_only_plan(&self, plan: &PlanIr) -> PgResult<()> {
    if !self.admin_read_only() {
      return Ok(());
    }
    Self::read_only_diag(plan_read_only_violation(plan))
  }

  fn read_only_diag(violation: Option<ReadOnlyViolation>) -> PgResult<()> {
    let Some(violation) = violation else {
      return Ok(());
    };
    Err(match violation {
      ReadOnlyViolation::Write => pg_error(
        "25006",
        "cannot execute a write statement in a read-only transaction",
      ),
      ReadOnlyViolation::RowLock => pg_error(
        "25006",
        "cannot execute row locking in a read-only transaction",
      ),
      ReadOnlyViolation::Sequence(name) => pg_error(
        "25006",
        format!("cannot execute {name}() in a read-only transaction"),
      ),
    })
  }

  /// Describes one `anydb.*` DML or recovery statement for extended protocol
  /// `Parse`/`Describe`; returns `None` for every other statement.
  pub(in crate::sql) fn describe_admin_stmt(
    &self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> PgResult<Option<AdminStmtDesc>> {
    self.reject_admin_cte_write(parsed, stmt_id)?;
    if let Some(desc) = self.describe_admin_dml(parsed, stmt_id)? {
      return Ok(Some(desc));
    }
    func::describe_admin_func(parsed, stmt_id)
  }
}
