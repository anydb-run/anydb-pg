//! Virtual catalog diagnostics.

use core::result::Result as CoreResult;

use anydb_base::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;

use crate::deparse::Error as DeparseError;

/// Virtual catalog failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
  /// The relation name is not a known system relation.
  #[error("relation {0} does not exist")]
  UnknownRelation(String),
  /// The requested object does not exist inside the caller's scope.
  #[error("object not found: {0}")]
  NotFound(String),
  /// The requested database does not exist.
  #[error("database {0} does not exist")]
  UndefinedDatabase(String),
  /// A caller tried to write a read-only virtual view.
  #[error("cannot modify {0}: virtual system relations are read-only")]
  ReadOnly(String),
  /// A NULL value was passed where PostgreSQL forbids NULL (SQLSTATE 22004).
  #[error("{0}")]
  NullNotAllowed(&'static str),
  /// A function argument has the wrong count or type.
  #[error("invalid argument for function {function}: {reason}")]
  InvalidArgument {
    /// Function name.
    function: String,
    /// Why the argument list is invalid.
    reason: &'static str,
  },
  /// An advisory lock is already held by another session.
  ///
  /// This doubles as the cooperative retry signal for the executor, so a
  /// resolved denial must use [`Self::LockTimeout`] instead.
  #[error("advisory lock is not available: {0}")]
  LockNotAvailable(String),
  /// A blocking advisory lock wait exceeded the session `lock_timeout`.
  #[error("canceling statement due to lock timeout")]
  LockTimeout,
  /// A distributed sequence has no pre-allocated value yet.
  #[error("distributed sequence refill is required")]
  SequenceRefill,
  /// The owning session was cancelled while waiting for a catalog resource.
  #[error("canceling statement")]
  Cancelled,
  /// A required capability is not wired into the current host.
  #[error("feature not supported: {0}")]
  FeatureNotSupported(&'static str),
  /// A distributed storage or coordination failure with its exact SQLSTATE.
  #[error("{message}")]
  Backend {
    /// SQLSTATE reported by the backing service.
    sqlstate: &'static str,
    /// Human-readable failure message.
    message: String,
  },
  /// A shared `EXPLAIN` or writer failure.
  #[error(transparent)]
  Gen(#[from] anydb_gen::Error),
  /// A PostgreSQL deparser failure.
  #[error(transparent)]
  PgGen(#[from] DeparseError),
  /// A catalog model failure.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::UnknownRelation(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::NotFound(_) => SQLSTATE_UNDEFINED_OBJECT,
      Self::UndefinedDatabase(_) => SQLSTATE_UNDEFINED_DATABASE,
      Self::ReadOnly(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::NullNotAllowed(_) => "22004",
      Self::InvalidArgument { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::LockNotAvailable(_) | Self::LockTimeout => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::SequenceRefill => anydb_base::SQLSTATE_INTERNAL_ERROR,
      Self::Cancelled => SQLSTATE_QUERY_CANCELED,
      Self::FeatureNotSupported(_) => anydb_base::SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::Backend { sqlstate, .. } => sqlstate,
      Self::Gen(err) => err.sqlstate(),
      Self::PgGen(err) => err.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
    }
  }
}

/// Virtual catalog result.
pub type Result<T> = CoreResult<T, Error>;
