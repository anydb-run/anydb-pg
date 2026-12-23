//! Failures of the logical replication engine.
//!
//! Every error maps to a PostgreSQL SQLSTATE so the session layer can answer
//! with the same diagnostic a standard PostgreSQL 19 server produces.

use core::result;

use anydb_base::{
  Error as BaseError, PgDiag, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_SYNTAX_ERROR,
};
use anydb_pg_err::{SQLSTATE_DATA_CORRUPTED, SQLSTATE_OBJECT_IN_USE, SQLSTATE_UNDEFINED_OBJECT};
use thiserror::Error;

/// Result alias shared by the replication engine.
pub type Result<T> = result::Result<T, Error>;

/// One replication failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
  /// Malformed replication command text.
  #[error("replication command syntax error: {0}")]
  Syntax(String),

  /// A command or option this server deliberately does not implement.
  #[error("unsupported replication feature: {0}")]
  Unsupported(&'static str),

  /// The referenced slot is not present in `SYS_REPL_SLOT`.
  #[error("replication slot \"{0}\" does not exist")]
  SlotMissing(String),

  /// Another owner still holds the slot lease.
  #[error("replication slot \"{0}\" is active for another process")]
  SlotInUse(String),

  /// A slot with the same name is already present.
  #[error("replication slot \"{0}\" already exists")]
  SlotExists(String),

  /// A persisted lease epoch is older than the fencing epoch.
  #[error("replication slot \"{0}\" lease epoch {1} is fenced by epoch {2}")]
  LeaseFenced(String, u64, u64),

  /// The referenced exported snapshot is not present.
  #[error("replication snapshot \"{0}\" does not exist")]
  SnapshotMissing(String),

  /// The session lacks the `REPLICATION` attribute.
  #[error("permission denied to start logical replication")]
  PermissionDenied,

  /// An LSN does not encode a TiKV commit timestamp.
  #[error("LSN {0} is not a TiKV commit position")]
  BadLsn(u64),

  /// A TiKV commit timestamp does not fit the 59-bit LSN window.
  #[error("TiKV commit timestamp {0} exceeds the 59-bit LSN window")]
  TsoOverflow(u64),

  /// A transaction would overrun the per-slot buffer bound.
  #[error("replication buffer exceeds the {0}-byte bound")]
  BufferOverflow(usize),

  /// Persisted state is truncated or internally inconsistent.
  #[error("corrupt replication state: {0}")]
  Corrupt(&'static str),

  /// The storage or catalog backend failed.
  #[error("replication backend failure: {0}")]
  Backend(String),

  /// A peer sent a message the negotiated protocol cannot carry.
  #[error("logical replication protocol failure: {0}")]
  Protocol(String),

  /// The subscriber-side apply hook failed.
  #[error("subscription apply hook failed: {0}")]
  Hook(String),

  /// Both the stream/copy operation and the cleanup abort failed.
  #[error("replication stream failed ({stream}); abort cleanup failed ({abort})")]
  StreamAndAbort {
    /// Primary stream or initial-copy failure.
    stream: Box<Error>,
    /// Failure returned while aborting the active sink transaction.
    abort: Box<Error>,
  },
}

impl Error {
  /// Preserves the primary failure alongside any cleanup abort failure.
  pub(crate) fn with_abort(stream: Self, abort_res: Result<()>) -> Self {
    match abort_res {
      Ok(()) => stream,
      Err(abort) => Self::StreamAndAbort {
        stream: Box::new(stream),
        abort: Box::new(abort),
      },
    }
  }
}

impl From<Error> for PgDiag {
  fn from(err: Error) -> Self {
    let sqlstate = match &err {
      Error::Syntax(_) => SQLSTATE_SYNTAX_ERROR,
      Error::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Error::SlotMissing(_) | Error::SnapshotMissing(_) => SQLSTATE_UNDEFINED_OBJECT,
      Error::SlotExists(_) => SQLSTATE_DUPLICATE_OBJECT,
      Error::SlotInUse(_) | Error::LeaseFenced(..) => SQLSTATE_OBJECT_IN_USE,
      Error::PermissionDenied => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Error::BadLsn(_) | Error::TsoOverflow(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Error::BufferOverflow(_) => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Error::Corrupt(_) => SQLSTATE_DATA_CORRUPTED,
      Error::Protocol(_) => SQLSTATE_PROTOCOL_VIOLATION,
      Error::Backend(_) | Error::Hook(_) | Error::StreamAndAbort { .. } => SQLSTATE_INTERNAL_ERROR,
    };
    PgDiag::new(sqlstate, err.to_string())
  }
}

impl From<Error> for anydb_spi_sql::SqlErr {
  fn from(err: Error) -> Self {
    Self::ReplFail(err.to_string().into())
  }
}

impl From<Error> for BaseError {
  /// Maps one replication failure onto the engine SPI error surface.
  ///
  /// The mapping keeps each category distinct instead of collapsing every
  /// failure into an opaque IO error, so an engine driver can react to a
  /// conflict or a limit correctly.
  fn from(err: Error) -> Self {
    match err {
      Error::Syntax(_) | Error::Protocol(_) | Error::BadLsn(_) => {
        Self::Protocol("logical replication protocol failure")
      }
      Error::Unsupported(_) => Self::Unsupported("logical replication feature"),
      Error::SlotMissing(_) | Error::SnapshotMissing(_) => {
        Self::Catalog("replication object is missing")
      }
      Error::SlotInUse(_) | Error::LeaseFenced(..) => Self::Internal("replication slot is in use"),
      Error::SlotExists(_) => Self::Catalog("replication slot already exists"),
      Error::PermissionDenied => Self::Permission,
      Error::TsoOverflow(_) => Self::Tso("commit timestamp exceeds the LSN window"),
      Error::BufferOverflow(_) => Self::LimitExceeded("replication buffer"),
      Error::Corrupt(_) => Self::Codec("corrupt replication state"),
      Error::Backend(_) | Error::Hook(_) | Error::StreamAndAbort { .. } => {
        Self::Internal("replication backend failure")
      }
    }
  }
}
