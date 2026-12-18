//! Client-facing notices emitted by a routine.
//!
//! The host contract itself lives in [`anydb_sql_vm::RoutineHostSpi`]; this
//! module only carries the `RAISE` payload the embedded session forwards to
//! the client.

/// Severity of a `RAISE` notice that does not abort the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeLevel {
  /// `DEBUG`.
  Debug,
  /// `LOG`.
  Log,
  /// `INFO`.
  Info,
  /// `NOTICE`.
  Notice,
  /// `WARNING`.
  Warning,
}

impl NoticeLevel {
  /// Canonical upper-case spelling.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Debug => "DEBUG",
      Self::Log => "LOG",
      Self::Info => "INFO",
      Self::Notice => "NOTICE",
      Self::Warning => "WARNING",
    }
  }
}

/// One non-fatal message emitted by `RAISE`.
#[derive(Debug, Clone, Copy)]
pub struct Notice<'a> {
  /// Severity.
  pub level: NoticeLevel,
  /// Formatted primary message.
  pub message: &'a str,
  /// Optional detail line.
  pub detail: Option<&'a str>,
  /// Optional hint line.
  pub hint: Option<&'a str>,
}

/// Maps a diagnostic SQLSTATE onto the client-visible severity.
pub fn notice_level(sqlstate: &str) -> NoticeLevel {
  match sqlstate.as_bytes().first() {
    Some(b'W') => NoticeLevel::Warning,
    Some(b'I') => NoticeLevel::Info,
    Some(b'L') => NoticeLevel::Log,
    Some(b'D') => NoticeLevel::Debug,
    _ => NoticeLevel::Notice,
  }
}
