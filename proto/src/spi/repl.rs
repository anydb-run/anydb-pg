//! Logical replication SPI boundary.

use super::*;

// ---------------------------------------------------------------------------
// Logical replication boundary
// ---------------------------------------------------------------------------

/// Replication commands accepted on a `replication=database` connection.
const REPL_CMD_LI: [&str; 7] = [
  "ALTER_REPLICATION_SLOT",
  "IDENTIFY_SYSTEM",
  "TIMELINE_HISTORY",
  "CREATE_REPLICATION_SLOT",
  "DROP_REPLICATION_SLOT",
  "START_REPLICATION",
  "READ_REPLICATION_SLOT",
];

/// Whether a simple-query string is a replication command.
#[must_use]
pub fn is_repl_cmd(sql: &str) -> bool {
  detect_repl_cmd(sql)
}

/// Shared detection used by the free function and the trait default.
///
/// Trimming and token scanning follow PostgreSQL `repl_scanner.l`: only ASCII
/// space `[ \t\n\r\x0b\x0c]` separates tokens, and `ident_cont` includes `$`
/// and every byte at or above `0x80`.
fn detect_repl_cmd(sql: &str) -> bool {
  let raw = sql.as_bytes();
  let mut start = 0;
  while start < raw.len() && is_pg_space(raw[start]) {
    start += 1;
  }
  let head = &raw[start..];
  let mut end = 0;
  while end < head.len() && is_ident_cont(head[end]) {
    end += 1;
  }
  let token = &head[..end];
  REPL_CMD_LI
    .iter()
    .any(|cmd| token.eq_ignore_ascii_case(cmd.as_bytes()))
}

/// PostgreSQL `repl_scanner.l` whitespace set.
#[inline]
const fn is_pg_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// PostgreSQL `ident_cont` predicate.
#[inline]
const fn is_ident_cont(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$') || byte >= 0x80
}

/// One frame produced by an outbound replication stream.
///
/// Payloads borrow the stream's reusable encode buffer, so a CDC message never
/// allocates at the SPI boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplFrame<'a> {
  /// The stream starts with `CopyBothResponse`.
  CopyBothStart,
  /// One borrowed `CopyData` payload.
  CopyData(&'a [u8]),
}

/// Outbound replication stream owned by one session.
pub trait ReplStreamSpi {
  /// Produces the next frame, or `None` when the stream finished.
  fn next_frame<'s>(
    &'s mut self,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<Option<ReplFrame<'s>>>>;

  /// Consumes one `StandbyStatusUpdate` payload from the subscriber.
  fn on_standby_status(
    &mut self,
    data: &[u8],
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;

  /// Flushes the slot position and releases the stream lease.
  fn finish(&mut self, abort: &AbortToken) -> impl Future<Output = PgResult<()>>;
}

/// Result of one replication command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplOutcome<'a, S> {
  /// The command started a `CopyBoth` stream.
  Stream(S),
  /// The command completed with a row set.
  RowSet {
    /// Column descriptions.
    col_li: Vec<crate::FieldDescription<'a>>,
    /// Rows in record order.
    row_li: Vec<crate::DataRowFieldList<'a>>,
    /// Command completion tag.
    tag: &'static str,
  },
  /// The command completed without a row set; `tag` feeds `CommandComplete`.
  Done {
    /// Command completion tag.
    tag: &'static str,
  },
}

/// Handles replication commands routed by the PostgreSQL session.
pub trait ReplHandlerSpi {
  /// Stream type returned by `START_REPLICATION`.
  type Stream: ReplStreamSpi;

  /// Whether a simple-query string is a replication command.
  fn is_repl_cmd(sql: &str) -> bool {
    detect_repl_cmd(sql)
  }

  /// Executes one replication command parsed from `cmd`.
  ///
  /// `timeout` bounds the catalog and slot KV work; `abort` cancels it when the
  /// client disconnects.
  fn handle_command<'s>(
    &'s mut self,
    session: &SessionIdentity,
    cmd: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ReplOutcome<'s, Self::Stream>>>;

  /// Releases connection-scoped replication state when the session ends.
  fn cleanup(&mut self) -> impl Future<Output = ()>;

  /// Whether this connection still owns a temporary replication slot.
  ///
  /// A dehydrated connection reopens its replication handler, so a temporary
  /// slot created by the old handler would be dropped during dehydration while
  /// the client still expects it to exist. The idle-park gate therefore keeps
  /// such a session hot until the slot is released or the client disconnects.
  fn has_temporary_slot(&self) -> bool {
    false
  }
}
