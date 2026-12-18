//! Errors raised while decoding or encoding PostgreSQL v3 wire messages.

use core::{result::Result as StdResult, str::Utf8Error};

use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION,
};

/// Failure while decoding or encoding a PostgreSQL v3 message.
///
/// Every decoder validates lengths and counts before touching a buffer, so a
/// malformed peer can only produce an error, never a panic or an oversized
/// allocation.
#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
  /// The frame or a fixed-width field ended before enough bytes arrived.
  #[error("unexpected end of message: need {need} bytes, got {got}")]
  Eof { need: usize, got: usize },
  /// A frame length field is below the four byte minimum.
  #[error("invalid frame length {0}")]
  BadLength(u32),
  /// A message tag byte is not part of the protocol.
  #[error("unknown message tag {0:#04x}")]
  UnknownTag(u8),
  /// A C string lacks its NUL terminator.
  #[error("unterminated C string")]
  MissingNul,
  /// A text payload is not valid UTF-8.
  #[error("invalid UTF-8: {0}")]
  Utf8(#[from] Utf8Error),
  /// A string supplied for encoding contains a NUL byte.
  #[error("{0} contains a NUL byte")]
  EmbeddedNul(&'static str),
  /// A value does not match its declared type or format.
  #[error("invalid {0}")]
  BadValue(&'static str),
  /// A numeric field is outside its protocol range.
  #[error("invalid {0} value {1}")]
  BadNumber(&'static str, i64),
  /// Bytes remain after the last field of a message.
  #[error("{0} trailing bytes in message")]
  Trailing(usize),
  /// A message does not fit the four byte wire length field.
  #[error("message exceeds the 4 GiB wire limit")]
  TooLarge,
  /// A declared length or count exceeds the configured protocol limit.
  #[error("{what} length {len} exceeds the limit")]
  LengthLimit { what: &'static str, len: usize },
  /// An authentication request code is unknown.
  #[error("unsupported authentication request code {0}")]
  AuthCode(i32),
  /// A scalar type has no representation in the requested wire format.
  #[error("type {0} has no {1} representation")]
  Unsupported(&'static str, &'static str),
}

/// Convenience alias used throughout the crate.
pub type Result<T> = StdResult<T, ProtoError>;

impl ProtoError {
  /// PostgreSQL SQLSTATE reported for this protocol failure.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Eof { .. }
      | Self::BadLength(_)
      | Self::UnknownTag(_)
      | Self::MissingNul
      | Self::Trailing(_)
      | Self::AuthCode(_) => SQLSTATE_PROTOCOL_VIOLATION,
      Self::Utf8(_) | Self::BadValue(_) | Self::BadNumber(..) => {
        SQLSTATE_INVALID_TEXT_REPRESENTATION
      }
      Self::EmbeddedNul(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::TooLarge | Self::LengthLimit { .. } => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::Unsupported(..) => SQLSTATE_FEATURE_NOT_SUPPORTED,
    }
  }
}
