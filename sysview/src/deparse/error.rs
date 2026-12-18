//! PostgreSQL deparser diagnostics.
//!
//! PostgreSQL-only failure kinds live here instead of leaking through the
//! shared `anydb_gen::Error`, which only models `EXPLAIN`.

use core::result::Result as CoreResult;

use anydb_base::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_OBJECT, SqlDiag,
};
use anydb_gen::Error as GenError;
use anydb_pg_err::SQLSTATE_STATEMENT_TOO_COMPLEX;
use thiserror::Error;

/// Deparser failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Error {
  /// Shared `EXPLAIN` diagnostic.
  #[error(transparent)]
  Gen(#[from] GenError),
  /// Stored expression bytes are not valid UTF-8 SQL.
  #[error("stored expression is not valid UTF-8")]
  InvalidExpression,
  /// The parser rejected a deparse input.
  #[error("cannot deparse: {0}")]
  Parse(String),
  /// A catalog object cannot produce the requested definition.
  #[error("cannot render definition for {0}")]
  UndefinedObject(String),
  /// The AST is deeper than the deparser may walk on the fixed stack.
  #[error("stack depth limit exceeded")]
  DepthLimit,
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Gen(error) => error.sqlstate(),
      Self::InvalidExpression => SQLSTATE_INTERNAL_ERROR,
      Self::Parse(_) => SQLSTATE_SYNTAX_ERROR,
      Self::UndefinedObject(_) => SQLSTATE_UNDEFINED_OBJECT,
      Self::DepthLimit => SQLSTATE_STATEMENT_TOO_COMPLEX,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Gen(error) => error.to_diag(),
      Self::UndefinedObject(name) => {
        SqlDiag::new(self.sqlstate(), format!("object \"{name}\" does not exist"))
      }
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

/// Deparser result.
pub type Result<T> = CoreResult<T, Error>;
