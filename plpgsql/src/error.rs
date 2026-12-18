//! PL/pgSQL diagnostics and PostgreSQL SQLSTATE mapping.
//!
//! Runtime failures carry the same fields PostgreSQL puts on the wire, so an
//! `EXCEPTION` handler can rebuild `GET STACKED DIAGNOSTICS` without knowing
//! which layer raised the error. The payload is the shared
//! [`anydb_sql_vm::Diagnostic`] so the procedural VM and this front end never
//! diverge on field names.

use core::result;

use anydb_base::{
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR,
};
use anydb_pg_err::{
  SQLSTATE_DUPLICATE_COLUMN, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_TRANSACTION_TERMINATION,
  SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_UNDEFINED_COLUMN, lookup_sqlstate,
};
use anydb_pg_parser::Error as ParseError;
use anydb_sql_vm::{Diagnostic, SqlState};
use hipstr::LocalHipStr;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// One failure crossing the interpreter boundary.
#[derive(Debug, Error)]
pub enum Error {
  /// Lexical or syntactic failure from the shared SQL scanner.
  #[error(transparent)]
  Parse(#[from] ParseError),

  /// A raised condition or host error carrying PostgreSQL diagnostics.
  #[error("{}", .0.message)]
  Diag(Box<Diagnostic>),

  /// `COMMIT` or `ROLLBACK` was reached where PostgreSQL forbids it.
  #[error("invalid transaction termination")]
  InvalidTxnTermination,

  /// The compiler reached a construct this crate does not implement.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The compiler or interpreter found an inconsistent internal state.
  #[error("internal error: {0}")]
  Internal(&'static str),

  /// A variable name did not resolve in the current scope.
  #[error("variable \"{0}\" does not exist")]
  UndefinedVar(String),

  /// Two variables with the same name were declared in one scope.
  #[error("duplicate declaration of variable \"{0}\"")]
  DuplicateVar(String),

  /// An `EXIT` or `CONTINUE` label has no target.
  #[error("label \"{0}\" does not exist")]
  UndefinedLabel(String),

  /// A value did not have the shape the statement required.
  #[error("datatype mismatch: {0}")]
  TypeMismatch(String),

  /// An argument list or parameter mode is invalid.
  #[error("invalid parameter value: {0}")]
  InvalidParam(String),

  /// Integer division or modulo by zero.
  #[error("division by zero")]
  DivisionByZero,

  /// A nested block or call exceeded the configured recursion limit.
  #[error("stack depth limit exceeded")]
  DepthLimit,

  /// A compiled unit exceeded a fixed PostgreSQL program limit.
  #[error("program limit exceeded: {0}")]
  ProgramLimit(&'static str),

  /// A synchronous `nextval` needs its distributed value reserved.
  ///
  /// The asynchronous caller reserves the value and retries the routine; an
  /// `EXCEPTION` handler never observes this signal.
  #[error("sequence refill required")]
  SequenceRefill,
}

impl Error {
  /// Builds a raised condition with no extra fields.
  pub fn raise(sqlstate: impl Into<String>, message: impl Into<String>) -> Self {
    let sqlstate = sqlstate.into();
    let message = message.into();
    match Diagnostic::from_code(&sqlstate, LocalHipStr::from(message)) {
      Some(diagnostic) => Self::Diag(Box::new(diagnostic)),
      None => Self::InvalidParam(format!("invalid SQLSTATE `{sqlstate}`")),
    }
  }

  /// Builds an error carrying a complete diagnostic.
  pub fn from_diag(diag: Diagnostic) -> Self {
    Self::Diag(Box::new(diag))
  }

  /// PostgreSQL SQLSTATE for this failure.
  pub fn sqlstate(&self) -> String {
    match self {
      Self::Parse(error) => error.sqlstate().to_owned(),
      Self::Diag(diag) => diag.sqlstate.to_string(),
      Self::InvalidTxnTermination => String::from(SQLSTATE_INVALID_TRANSACTION_TERMINATION),
      Self::Unsupported(_) => String::from(SQLSTATE_FEATURE_NOT_SUPPORTED),
      Self::Internal(_) => String::from(SQLSTATE_INTERNAL_ERROR),
      Self::UndefinedVar(_) => String::from(SQLSTATE_UNDEFINED_COLUMN),
      Self::DuplicateVar(_) => String::from(SQLSTATE_DUPLICATE_COLUMN),
      Self::UndefinedLabel(_) => String::from(SQLSTATE_SYNTAX_ERROR),
      Self::TypeMismatch(_) => String::from(SQLSTATE_DATATYPE_MISMATCH),
      Self::InvalidParam(_) => String::from(SQLSTATE_INVALID_PARAMETER_VALUE),
      Self::DivisionByZero => String::from(SQLSTATE_DIVISION_BY_ZERO),
      Self::DepthLimit => String::from(SQLSTATE_STATEMENT_TOO_COMPLEX),
      Self::ProgramLimit(_) => String::from(anydb_pg_err::SQLSTATE_PROGRAM_LIMIT_EXCEEDED),
      Self::SequenceRefill => String::from(SQLSTATE_INTERNAL_ERROR),
    }
  }

  /// Copies this failure into the diagnostic shape handlers inspect.
  pub fn to_diag(&self) -> Diagnostic {
    match self {
      Self::Diag(diag) => diag.as_ref().clone(),
      other => {
        let code = other.sqlstate();
        Diagnostic::from_code(&code, LocalHipStr::from(other.to_string())).unwrap_or_else(|| {
          Diagnostic::new(
            SqlState::INVALID_PARAMETER_VALUE,
            LocalHipStr::from(format!("invalid SQLSTATE `{code}`")),
          )
        })
      }
    }
  }
}

/// Whether a SQLSTATE is a transaction-failure class (`25xxx`).
///
/// `EXCEPTION` handling must clear `25P02` before the handler runs; the host
/// uses this predicate to decide whether a savepoint rollback is required.
#[inline]
pub fn is_txn_failure(sqlstate: &str) -> bool {
  sqlstate.starts_with("25")
}

/// Maps a PL/pgSQL condition name to its SQLSTATE.
///
/// `None` means the name is not a known condition; `OTHERS` is handled by the
/// caller because it matches every class.
pub fn condition_sqlstate(name: &str) -> Option<&'static str> {
  lookup_sqlstate(name)
}

/// Whether a handled condition matches a raised SQLSTATE.
///
/// A condition may name a full SQLSTATE, a two-character class prefix, or a
/// five-character class code such as `22000` that ends in `000`.
#[inline]
pub fn sqlstate_match(condition: &str, raised: &str) -> bool {
  if condition == raised {
    return true;
  }
  if condition.len() == 5 && condition != "00000" && condition.ends_with("000") {
    return raised.len() >= 2 && raised.starts_with(&condition[..2]);
  }
  condition.len() == 2 && raised.starts_with(condition)
}
