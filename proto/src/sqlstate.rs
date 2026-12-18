//! PostgreSQL SQLSTATE codes carried by `ErrorResponse` and `NoticeResponse`.

use core::{
  fmt,
  str::{FromStr, from_utf8_unchecked},
};

use anydb_base::Error as BaseError;
use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_CONNECTION_EXCEPTION, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_TABLE,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
  SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_IN_FAILED_SQL_TRANSACTION,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_DATETIME_FORMAT,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_PASSWORD,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_NO_DATA, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, SQLSTATE_SUCCESSFUL_COMPLETION,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_T_R_DEADLOCK_DETECTED, SQLSTATE_T_R_SERIALIZATION_FAILURE,
  SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_TABLE, SQLSTATE_WARNING,
};

use crate::error::ProtoError;

/// Five byte PostgreSQL SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// Builds a state from one of the `anydb_pg_err::SQLSTATE_*` constants.
  ///
  /// The constant must be exactly five bytes; a mismatch fails const
  /// evaluation.
  const fn from_code(code: &str) -> Self {
    let raw = code.as_bytes();
    Self([raw[0], raw[1], raw[2], raw[3], raw[4]])
  }

  /// Five byte wire form.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; 5] {
    &self.0
  }

  /// Text form used by clients and logs.
  #[inline]
  pub fn as_str(&self) -> &str {
    // SAFETY: every constructor either takes a literal with five ASCII bytes
    // or validates the input in `FromStr`/`TryFrom`.
    unsafe { from_utf8_unchecked(&self.0) }
  }

  /// Parses a code, mapping malformed input to a protocol error.
  pub fn parse(code: &str) -> Result<Self, ProtoError> {
    Self::try_from(code)
  }

  /// `successful_completion`.
  pub const SUCCESSFUL_COMPLETION: Self = Self::from_code(SQLSTATE_SUCCESSFUL_COMPLETION);
  /// `warning`.
  pub const WARNING: Self = Self::from_code(SQLSTATE_WARNING);
  /// `no_data`.
  pub const NO_DATA: Self = Self::from_code(SQLSTATE_NO_DATA);
  /// `connection_exception`.
  pub const CONNECTION_EXCEPTION: Self = Self::from_code(SQLSTATE_CONNECTION_EXCEPTION);
  /// `protocol_violation`.
  pub const PROTOCOL_VIOLATION: Self = Self::from_code(SQLSTATE_PROTOCOL_VIOLATION);
  /// `feature_not_supported`.
  pub const FEATURE_NOT_SUPPORTED: Self = Self::from_code(SQLSTATE_FEATURE_NOT_SUPPORTED);
  /// `data_exception`.
  pub const DATA_EXCEPTION: Self = Self::from_code(SQLSTATE_DATA_EXCEPTION);
  /// `numeric_value_out_of_range`.
  pub const NUMERIC_OUT_OF_RANGE: Self = Self::from_code(SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE);
  /// `division_by_zero`.
  pub const DIVISION_BY_ZERO: Self = Self::from_code(SQLSTATE_DIVISION_BY_ZERO);
  /// `invalid_text_representation`.
  pub const INVALID_TEXT_REPRESENTATION: Self =
    Self::from_code(SQLSTATE_INVALID_TEXT_REPRESENTATION);
  /// `invalid_parameter_value`.
  pub const INVALID_PARAMETER_VALUE: Self = Self::from_code(SQLSTATE_INVALID_PARAMETER_VALUE);
  /// `invalid_datetime_format`.
  pub const INVALID_DATETIME_FORMAT: Self = Self::from_code(SQLSTATE_INVALID_DATETIME_FORMAT);
  /// `invalid_authorization_specification`.
  pub const INVALID_AUTHORIZATION: Self =
    Self::from_code(SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
  /// `invalid_password`.
  pub const INVALID_PASSWORD: Self = Self::from_code(SQLSTATE_INVALID_PASSWORD);
  /// `serialization_failure`.
  pub const SERIALIZATION_FAILURE: Self = Self::from_code(SQLSTATE_T_R_SERIALIZATION_FAILURE);
  /// `deadlock_detected`.
  pub const DEADLOCK_DETECTED: Self = Self::from_code(SQLSTATE_T_R_DEADLOCK_DETECTED);
  /// `active_sql_transaction`.
  pub const ACTIVE_SQL_TXN: Self = Self::from_code(SQLSTATE_ACTIVE_SQL_TRANSACTION);
  /// `in_failed_sql_transaction`.
  pub const IN_FAILED_TXN: Self = Self::from_code(SQLSTATE_IN_FAILED_SQL_TRANSACTION);
  /// `idle_in_transaction_session_timeout`.
  pub const IDLE_IN_TXN_TIMEOUT: Self =
    Self::from_code(SQLSTATE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT);
  /// `transaction_timeout`.
  pub const TRANSACTION_TIMEOUT: Self = Self::from_code(SQLSTATE_TRANSACTION_TIMEOUT);
  /// `lock_not_available`.
  pub const LOCK_NOT_AVAILABLE: Self = Self::from_code(SQLSTATE_LOCK_NOT_AVAILABLE);
  /// `idle_session_timeout`.
  pub const IDLE_SESSION_TIMEOUT: Self = Self::from_code(SQLSTATE_IDLE_SESSION_TIMEOUT);
  /// `syntax_error`.
  pub const SYNTAX_ERROR: Self = Self::from_code(SQLSTATE_SYNTAX_ERROR);
  /// `insufficient_privilege`.
  pub const INSUFFICIENT_PRIVILEGE: Self = Self::from_code(SQLSTATE_INSUFFICIENT_PRIVILEGE);
  /// `undefined_table`.
  pub const UNDEFINED_TABLE: Self = Self::from_code(SQLSTATE_UNDEFINED_TABLE);
  /// `duplicate_table`.
  pub const DUPLICATE_TABLE: Self = Self::from_code(SQLSTATE_DUPLICATE_TABLE);
  /// `datatype_mismatch`.
  pub const DATATYPE_MISMATCH: Self = Self::from_code(SQLSTATE_DATATYPE_MISMATCH);
  /// `query_canceled`.
  pub const QUERY_CANCELED: Self = Self::from_code(SQLSTATE_QUERY_CANCELED);
  /// `program_limit_exceeded`.
  pub const PROGRAM_LIMIT_EXCEEDED: Self = Self::from_code(SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
  /// `io_error`.
  pub const IO_ERROR: Self = Self::from_code(SQLSTATE_IO_ERROR);
  /// `internal_error`.
  pub const INTERNAL_ERROR: Self = Self::from_code(SQLSTATE_INTERNAL_ERROR);
}

impl FromStr for SqlState {
  type Err = ProtoError;

  fn from_str(code: &str) -> Result<Self, Self::Err> {
    Self::try_from(code)
  }
}

impl TryFrom<&str> for SqlState {
  type Error = ProtoError;

  fn try_from(code: &str) -> Result<Self, Self::Error> {
    Self::try_from(code.as_bytes())
  }
}

impl TryFrom<&[u8]> for SqlState {
  type Error = ProtoError;

  fn try_from(code: &[u8]) -> Result<Self, Self::Error> {
    let raw: [u8; 5] = code
      .try_into()
      .map_err(|_| ProtoError::BadValue("sqlstate"))?;
    if raw.iter().all(u8::is_ascii_alphanumeric) {
      Ok(Self(raw))
    } else {
      Err(ProtoError::BadValue("sqlstate"))
    }
  }
}

impl fmt::Display for SqlState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl From<&ProtoError> for SqlState {
  fn from(error: &ProtoError) -> Self {
    Self::try_from(error.sqlstate()).unwrap_or(Self::INTERNAL_ERROR)
  }
}

impl From<&BaseError> for SqlState {
  fn from(error: &BaseError) -> Self {
    Self::try_from(error.sqlstate()).unwrap_or(Self::INTERNAL_ERROR)
  }
}
