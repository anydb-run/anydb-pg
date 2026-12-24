//! Failures of the per-core PostgreSQL transport.

use core::{mem::size_of, result};
use std::io;

use anydb_net::Error as NetError;
use hio::{IoError, signal::SignalError, tls::TlsError};
use thiserror::Error;

/// Result alias shared by the transport layer.
pub type Result<T> = result::Result<T, Error>;

/// One transport failure crossing the network boundary.
#[derive(Debug, Error)]
pub enum Error {
  /// Underlying socket or TLS transport failure.
  #[error(transparent)]
  Io(#[from] io::Error),

  /// TLS handshake or stream failure.
  #[error(transparent)]
  Tls(#[from] TlsError),

  /// Signal watch could not be armed.
  #[error(transparent)]
  Signal(#[from] SignalError),

  /// PostgreSQL wire protocol failure.
  #[error(transparent)]
  Proto(#[from] anydb_pg_proto::ProtoError),

  /// SCRAM-SHA-256 authentication failure.
  #[error(transparent)]
  Scram(#[from] anydb_pg_proto::ScramError),

  /// A frame is larger than the configured ceiling.
  #[error("frame of {0} bytes exceeds the {1}-byte limit")]
  FrameTooLarge(usize, usize),

  /// A frame length field is too small to hold its own header.
  #[error("frame length {0} is below the {1}-byte length field")]
  FrameLength(u32, u32),

  /// The peer closed the stream inside a frame.
  #[error("stream ended inside a frame")]
  UnexpectedEof,

  /// The first packet names a protocol this server does not speak.
  #[error("unsupported startup protocol code {0:#010x}")]
  UnsupportedProtocol(u32),

  /// A startup packet is shorter than its mandatory length and protocol code.
  #[error("startup packet of {0} bytes is too short")]
  StartupTooShort(usize),

  /// The peer kept renegotiating TLS instead of sending a startup packet.
  #[error("startup negotiation did not converge")]
  NegotiationLimit,

  /// The peer did not finish the first packet or the TLS handshake in time.
  #[error("startup negotiation timed out")]
  StartupTimeout,

  /// No frame arrived within the configured idle interval.
  #[error("idle timeout elapsed")]
  IdleTimeout,

  /// A cancelled transfer left the transport desynchronized, or shutdown
  /// already closed it.
  #[error("transport cancelled or desynchronized")]
  Cancelled,

  /// The channel still holds buffered bytes, so it cannot be dehydrated.
  #[error("channel still has buffered bytes")]
  IdleWouldBlock,

  /// The listener is bound to a local socket, not a TCP address.
  #[error("listener is not bound to a TCP address")]
  NotTcp,

  /// A direct-TLS ClientHello arrived while TLS is not configured.
  #[error("TLS ClientHello received but TLS is not configured")]
  TlsUnavailable,

  /// A `Require` listener rejected a plaintext connection.
  #[error("TLS connection is required")]
  TlsRequired,

  /// The publisher declined a TLS upgrade the replication client requires.
  #[error("server declined the required TLS upgrade")]
  TlsDeclined,

  /// The logical replication server answered a handshake step unexpectedly.
  #[error("unexpected replication message tag {0:#04x}")]
  ReplUnexpectedTag(u8),

  /// The logical replication server rejected the connection.
  #[error("logical replication rejected: {0}")]
  ReplRejected(String),

  /// Transport reached an inconsistent state.
  #[error("{0}")]
  State(&'static str),
}

const _: [(); 1] = [(); (size_of::<Error>() <= 96) as usize];

impl Error {
  /// Standard I/O kind a caller can branch on.
  fn io_kind(&self) -> io::ErrorKind {
    match self {
      Self::Io(err) => err.kind(),
      Self::Tls(_) | Self::Proto(_) | Self::Scram(_) => io::ErrorKind::InvalidData,
      Self::Signal(_) => io::ErrorKind::Other,
      Self::FrameTooLarge(..)
      | Self::FrameLength(..)
      | Self::UnexpectedEof
      | Self::UnsupportedProtocol(_)
      | Self::StartupTooShort(_)
      | Self::NegotiationLimit
      | Self::TlsUnavailable
      | Self::TlsRequired
      | Self::TlsDeclined
      | Self::ReplUnexpectedTag(_)
      | Self::ReplRejected(_)
      | Self::State(_) => io::ErrorKind::InvalidData,
      Self::NotTcp => io::ErrorKind::InvalidInput,
      Self::IdleTimeout | Self::StartupTimeout => io::ErrorKind::TimedOut,
      Self::Cancelled => io::ErrorKind::Interrupted,
      Self::IdleWouldBlock => io::ErrorKind::WouldBlock,
    }
  }

  /// PostgreSQL SQLSTATE the server layer should report, when there is one.
  #[inline]
  pub const fn sqlstate(&self) -> Option<&'static str> {
    match self {
      Self::TlsRequired => Some("28000"),
      _ => None,
    }
  }

  /// Static label used when the error crosses into the shared error type.
  const fn base_label(&self) -> &'static str {
    match self {
      Self::Io(_) => "io",
      Self::Tls(_) => "tls",
      Self::Signal(_) => "signal",
      Self::Proto(_) => "protocol",
      Self::Scram(_) => "scram",
      Self::FrameTooLarge(..) => "frame too large",
      Self::FrameLength(..) => "frame length",
      Self::UnexpectedEof => "unexpected eof",
      Self::UnsupportedProtocol(_) => "unsupported protocol",
      Self::StartupTooShort(_) => "startup too short",
      Self::NegotiationLimit => "startup negotiation",
      Self::StartupTimeout => "startup timeout",
      Self::IdleTimeout => "idle timeout",
      Self::Cancelled => "cancelled",
      Self::IdleWouldBlock => "idle buffer",
      Self::NotTcp => "not tcp",
      Self::TlsUnavailable => "tls unavailable",
      Self::TlsRequired => "tls required",
      Self::TlsDeclined => "tls declined",
      Self::ReplUnexpectedTag(_) => "replication message",
      Self::ReplRejected(_) => "replication rejected",
      Self::State(label) => label,
    }
  }
}

impl From<NetError> for Error {
  fn from(err: NetError) -> Self {
    match err {
      NetError::Io(err) => Self::Io(err),
      NetError::Tls(err) => Self::Tls(err),
      NetError::Signal(err) => Self::Signal(err),
      NetError::IdleWouldBlock => Self::IdleWouldBlock,
      NetError::NotTcp => Self::NotTcp,
      NetError::State(label) => Self::State(label),
      other => Self::Io(other.into()),
    }
  }
}

impl From<IoError> for Error {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}

impl From<Error> for io::Error {
  fn from(err: Error) -> Self {
    match err {
      Error::Io(err) => err,
      other => {
        let kind = other.io_kind();
        Self::new(kind, other)
      }
    }
  }
}

impl From<Error> for anydb_base::Error {
  fn from(err: Error) -> Self {
    match err {
      Error::Io(err) => Self::Io(err),
      other => Self::Protocol(other.base_label()),
    }
  }
}
