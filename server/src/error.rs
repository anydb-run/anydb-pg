//! Errors raised by the PostgreSQL session state machine.
//!
//! The transport and protocol layers already own their diagnostics, so they
//! enter through `#[error(transparent)]`. Server-local failures carry a stable
//! message and map to a PostgreSQL SQLSTATE where the client can observe them.

use core::{mem::size_of, result::Result as StdResult};

use anydb_base::PgDiag;
use anydb_pg_err::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_PASSWORD, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION,
};
use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{ProtoError, ScramError};

/// Result alias used throughout the crate.
pub type Result<T> = StdResult<T, Error>;

/// Failure while negotiating or serving one PostgreSQL session.
#[derive(Debug, thiserror::Error)]
pub enum Error {
  /// Network transport failure.
  ///
  /// Boxed because `NetError` is the largest payload of this enum; a session
  /// error is copied through many async frames.
  #[error(transparent)]
  Net(Box<NetError>),
  /// Wire protocol codec failure.
  #[error(transparent)]
  Proto(#[from] ProtoError),
  /// SCRAM handshake failure.
  #[error(transparent)]
  Scram(#[from] ScramError),
  /// Buffer helper failure.
  #[error(transparent)]
  Buf(#[from] hio_buf::BufError),
  /// Transport driver failure below the protocol frame layer.
  #[error(transparent)]
  Io(#[from] hio::IoError),
  /// The peer violated the startup contract.
  #[error("{0}")]
  Startup(&'static str),
  /// The login request cannot be authorized.
  #[error("{0}")]
  Login(&'static str),
  /// The session state machine reached an inconsistent state.
  #[error("{0}")]
  State(&'static str),
  /// A durable `SYS_NOTIFY_LOG` row does not follow its layout.
  #[error("corrupt notification row: {0}")]
  CorruptRow(&'static str),
  /// A `NOTIFY` payload exceeds the PostgreSQL limit.
  #[error("NOTIFY payload is {len} bytes, the maximum is {max}")]
  PayloadTooLong {
    /// Observed payload length.
    len: usize,
    /// Maximum accepted length.
    max: usize,
  },
  /// A `LISTEN`/`NOTIFY` channel name exceeds the PostgreSQL limit or is empty.
  #[error("invalid notification channel {name:?}")]
  InvalidChannel {
    /// Rejected channel name.
    name: Box<str>,
  },
  /// A channel or payload contains an embedded NUL byte.
  #[error("notification {field} contains a NUL byte")]
  EmbeddedNul {
    /// Offending field name.
    field: &'static str,
  },
  /// A savepoint name does not exist in the notification overlay.
  #[error("notification savepoint does not exist")]
  MissingSavepoint,
  /// The savepoint stack already reached its depth limit.
  #[error("notification savepoint depth limit reached")]
  SavepointDepth,
  /// The cross-core wake matrix rejected a core index.
  #[error(transparent)]
  Mesh(#[from] hio_mesh::MeshError),
  /// The reactor wake handle failed.
  #[error("worker reactor wake failed")]
  Wake,
  /// The durable notification log rejected a transaction operation.
  #[error(transparent)]
  Store(#[from] anydb_store::Error),
  /// The ordered CDC subscription failed.
  #[error(transparent)]
  Cdc(#[from] anydb_cdc::Error),
}

impl From<NetError> for Error {
  fn from(err: NetError) -> Self {
    Self::Net(Box::new(err))
  }
}

/// A session failure stays within one cache line.
const _: [(); 1] = [(); (size_of::<Error>() <= 48) as usize];

impl Error {
  /// Maps a server-local failure to a wire diagnostic.
  ///
  /// Transport and codec errors keep their own SQLSTATE so a client sees the
  /// same class PostgreSQL reports for the same condition.
  #[must_use]
  pub fn diag(&self) -> PgDiag {
    match self {
      Self::Net(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::Proto(err) => PgDiag::new(err.sqlstate(), err.to_string()),
      Self::Scram(_) => PgDiag::new(SQLSTATE_INVALID_PASSWORD, "password authentication failed"),
      Self::Buf(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::Io(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::CorruptRow(_) => PgDiag::new(SQLSTATE_INTERNAL_ERROR, self.to_string()),
      Self::PayloadTooLong { .. } | Self::SavepointDepth => {
        PgDiag::new(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, self.to_string())
      }
      Self::InvalidChannel { .. } | Self::EmbeddedNul { .. } => {
        PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, self.to_string())
      }
      Self::Store(err) => PgDiag::new(err.sqlstate(), err.to_string()),
      Self::MissingSavepoint => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, self.to_string()),
      Self::Cdc(err) => PgDiag::new(err.sqlstate(), self.to_string()),
      Self::Mesh(_) | Self::Wake => PgDiag::new(SQLSTATE_INTERNAL_ERROR, self.to_string()),
      Self::Startup(message) | Self::Login(message) | Self::State(message) => {
        let code = if matches!(self, Self::Startup(_) | Self::Login(_)) {
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
        } else {
          SQLSTATE_PROTOCOL_VIOLATION
        };
        PgDiag::new(code, *message)
      }
    }
  }
}
