//! Static-dispatch boundary between the PostgreSQL front end and the engine.
//!
//! The traits and payloads here replace the former separate bridge crate. They
//! sit in the wire-protocol crate so `db/pg/repl`, `db/pg/server`, `app/embed`
//! and the integration suites share one definition without a second bridge
//! crate.
//!
//! Every future is `!Send` and borrowed from the owning session or replication
//! stream. A `Bind` reaches the executor as borrowed format codes and payload
//! slices, replication frames borrow the stream's reusable buffer, and
//! `COPY TO STDOUT` is pulled chunk by chunk instead of materializing the whole
//! result set.
//!
//! ```text
//! core/base, engine/spi, db/pg/err, db/pg/proto
//!                    |
//!            db/pg/proto::spi
//!                    |
//!   db/pg/repl, db/pg/server, app/embed, app/srv
//! ```

use core::{future::Future, mem::size_of};
use std::{borrow::Cow, result::Result as StdResult};

use anydb_base::{AuthCredential, Oid, TimeoutBudget, TimeoutCfg, Tso};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_err::{PgDiag, SQLSTATE_TOO_MANY_CONNECTIONS};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::TransactionStatus;

/// Result carrying the boxed PostgreSQL wire diagnostic.
///
/// `SqlDiag` is 216 bytes; boxing keeps every `PgResult<()>` at one pointer and
/// stops the payload from inflating each enclosing async state machine.
pub type PgResult<T> = StdResult<T, Box<PgDiag>>;

const _: () = assert!(size_of::<PgResult<()>>() == size_of::<usize>());

/// Builds one boxed PostgreSQL diagnostic.
#[inline]
pub fn pg_error(code: &'static str, message: impl Into<LocalHipStr<'static>>) -> Box<PgDiag> {
  Box::new(PgDiag::new(code, message))
}

// ---------------------------------------------------------------------------
// Authentication lookup and connection leases
// ---------------------------------------------------------------------------

/// Org, database and role facts resolved for one PostgreSQL login.
///
/// The shared [`SessionIdentity`] replaces the former duplicated `SessionAuth`;
/// the credential and every policy-layer cap ride along so the connection lease
/// no longer re-reads the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// Authenticated identity and resolved timeout ceilings.
  pub identity: SessionIdentity,
  /// Coarse Unix microsecond expiry of the role, if one was configured.
  pub valid_until_us: Option<u64>,
  /// Password verifier selected for the login.
  pub credential: AuthCredential,
  /// Row-level security bypass privilege of the authenticated role.
  pub bypass_rls: bool,
  /// Org `max_conn` cap (`0` disables the check).
  pub org_cap: u32,
  /// Engine allocation `max_conn` cap (`0` inherits the org layer).
  pub engine_cap: u32,
  /// Database `max_conn` cap (`0` disables the check).
  pub db_cap: u32,
  /// Role `conn_limit` cap copied verbatim from `pg_authid.rolconnlimit`.
  ///
  /// `None` means the role inherits the outer layers, `Some(0)` forbids every
  /// login of the role and `Some(n)` is a hard cap. The access layer must keep
  /// `Some(0)` as a denial instead of folding it into the unlimited `None`.
  pub role_cap: Option<u32>,
}

impl AuthLookup {
  /// SCRAM-SHA-256 verifier bytes, or `None` when password login is disabled.
  #[inline]
  #[must_use]
  pub fn scram_verifier(&self) -> Option<&[u8]> {
    self.credential.scram_bytes()
  }
}

/// Canonical `53300` diagnostic for a rejected connection.
#[must_use]
pub fn conn_limit_exceeded() -> Box<PgDiag> {
  pg_error(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
}

// ---------------------------------------------------------------------------
// SQL session boundary
// ---------------------------------------------------------------------------

/// Parameter OIDs and result columns of one prepared statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StmtDescription<'a> {
  /// Parameter type OIDs in bind order.
  pub param_oid_li: Vec<Oid>,
  /// Result columns in wire order.
  pub field_li: Vec<crate::FieldDescription<'a>>,
}

/// Zero-copy parameters of one `Bind` message.
///
/// The slices borrow the decoded frontend frame, so the executor never copies
/// format codes or parameter payloads before storing them.
#[derive(Debug, Clone, Copy)]
pub struct BindReq<'a> {
  /// Portal name, empty for the unnamed portal.
  pub portal: &'a str,
  /// Prepared statement name.
  pub stmt: &'a str,
  /// Parameter wire formats; empty means every parameter is text.
  pub param_format_li: &'a [crate::FormatCode],
  /// Parameter values; `None` is SQL NULL.
  pub param_val_li: &'a [Option<&'a [u8]>],
  /// Result column wire formats; empty means every column is text.
  pub result_format_li: &'a [crate::FormatCode],
}

/// One `LISTEN`/`NOTIFY` notification ready for the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationItem {
  /// Backend process id that raised the notification.
  pub process_id: i32,
  /// Channel name.
  pub channel: LocalHipStr<'static>,
  /// Payload.
  pub payload: LocalHipStr<'static>,
}

/// One row set plus its completion tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowBatch<'a> {
  /// Column descriptions in result order.
  pub col_li: Vec<crate::FieldDescription<'a>>,
  /// Rows in record order; each field is `None` for SQL NULL.
  pub row_li: Vec<crate::DataRowFieldList<'a>>,
  /// Completion tag, for example `SELECT 3`.
  pub cmd_tag: Cow<'a, str>,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// Header of one `COPY ... TO STDOUT` stream.
///
/// Chunks are pulled through [`SqlSessionSpi::next_copy_out`] so a large table
/// never materializes before the first `CopyData` frame reaches the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyOutStart<'a> {
  /// `true` for binary `PGCOPY` stream, `false` for text/CSV.
  pub binary: bool,
  /// Per-column wire format codes advertised in `CopyOutResponse`.
  pub col_format_li: Cow<'a, [crate::FormatCode]>,
}

/// One step of a `COPY ... TO STDOUT` stream.
///
/// The row count is only known once the stream ends, so the completion tag
/// travels with the final [`CopyOutStep::Done`] instead of the response header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyOutStep {
  /// The next bounded `CopyData` frame.
  Chunk(Vec<u8>),
  /// End of the stream and its `COPY <row_cnt>` completion tag.
  Done(String),
}

/// One result produced by a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecOutput<'a> {
  /// A row set, possibly suspended on a portal.
  RowSet(RowBatch<'a>),
  /// A statement that produced no row set.
  Command {
    /// Completion tag, for example `INSERT 0 1`.
    cmd_tag: Cow<'a, str>,
  },
  /// A `COPY ... TO STDOUT` byte stream.
  CopyOut(CopyOutStart<'a>),
  /// A `COPY ... FROM STDIN` stream waiting for client data.
  CopyIn {
    /// `true` for binary `PGCOPY` stream, `false` for text/CSV.
    binary: bool,
    /// Per-column wire format codes advertised in `CopyInResponse`.
    col_format_li: Cow<'a, [crate::FormatCode]>,
  },
}

include!("spi_stream.rs");

/// One session-level GUC assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GucSetting {
  /// GUC name.
  pub key: LocalHipStr<'static>,
  /// Assigned value in normalized form.
  pub val: LocalHipStr<'static>,
}

/// Session GUC overlay saved by an idle connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GucDelta {
  /// Assignments that differ from the org and database defaults.
  pub setting_li: Vec<GucSetting>,
}

/// Executes SQL for one PostgreSQL session on one core.
///
/// Every future is `!Send` and borrowed from the session: the server encodes a
/// batch to the wire and drops it before the next command. All methods that can
/// reach storage take a [`TimeoutBudget`] and an [`AbortToken`] so a timeout,
/// `CancelRequest` or broken socket interrupts the work immediately.
pub trait SqlSessionSpi {
  /// Current transaction status.
  fn txn_status(&self) -> TransactionStatus;

  /// Whether the session may be dehydrated into the idle pool.
  ///
  /// Implementations return `false` while session state would be lost: an open
  /// transaction or `COPY FROM STDIN`, session advisory locks, temporary
  /// tables, `WITH HOLD` cursors or active `LISTEN` registrations.
  fn can_dehydrate(&self) -> bool;

  /// Whether an administrator terminated this session.
  ///
  /// When it returns `true` the server reports the next aborted operation as
  /// `FATAL 57P01` (`admin_shutdown`) and closes the connection instead of
  /// keeping the session alive with the ordinary `57014` query cancellation.
  fn is_terminated(&self) -> bool;

  /// Snapshot used when this connection first passed organization admission.
  fn admitted_at(&self) -> Tso {
    Tso::ZERO
  }

  /// Reopening a parked executor must not renew the connection's admission.
  fn restore_admission(&mut self, _admitted: Tso) {}

  /// Executes one fragment produced by the server's simple-query splitter.
  ///
  /// The server splits a multi-statement `SimpleQuery` on top-level semicolons
  /// and calls this once per fragment, so every earlier fragment's output has
  /// already been sent before a later fragment can fail. The returned vector
  /// holds this fragment's outputs (normally one).
  fn execute_simple<'s>(&'s mut self, sql: &str, timeout: TimeoutBudget, abort: &AbortToken)
  -> impl Future<Output = PgResult<Vec<ExecOutput<'s>>>>;
  /// Runs one simple-query fragment, streaming large row sets in chunks.
  fn execute_simple_stream<'s>(&'s mut self, sql: &str, timeout: TimeoutBudget, abort: &AbortToken)
  -> impl Future<Output = PgResult<SimpleStreamStart<'s>>> {
    async move {
      self.execute_simple(sql, timeout, abort).await.map(SimpleStreamStart::Buffered)
    }
  }
  /// Pulls the next bounded chunk from an active simple-query stream.
  fn next_simple_chunk<'s>(&'s mut self, _timeout: TimeoutBudget, _abort: &AbortToken)
  -> impl Future<Output = PgResult<SimpleStreamChunk<'s>>> {
    async { Ok(SimpleStreamChunk::End { row_li: Vec::new(), cmd_tag: Cow::Borrowed("") }) }
  }
  /// Aborts an active simple-query stream and releases its state.
  fn abort_simple_stream(&mut self) -> impl Future<Output = ()> {
    async {}
  }

  /// Opens an implicit transaction that spans several simple-query fragments.
  ///
  /// The server calls this before executing a multi-statement `SimpleQuery`
  /// and closes it once every fragment has run, so a later failure rolls back
  /// the earlier writes instead of auto-committing them separately.
  fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;

  /// Commits or rolls back the implicit batch opened by [`Self::begin_simple_batch`].
  fn end_simple_batch(&mut self, commit: bool) -> impl Future<Output = PgResult<()>>;

  /// Ends the implicit transaction of one extended-query pipeline at `Sync`.
  ///
  /// PostgreSQL wraps every extended-query series that ends in `Sync` in one
  /// implicit transaction: a clean series commits, while a series that reported
  /// an error first rolls back. An explicit transaction block is owned by the
  /// client and is never ended here.
  fn sync(&mut self, commit: bool) -> impl Future<Output = PgResult<()>>;

  /// Parses a named prepared statement.
  ///
  /// `param_oid_li` carries the zero-copy OIDs decoded by `ParseMessage`.
  fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;

  /// Binds a portal from a prepared statement without copying the payloads.
  fn bind(&mut self, req: BindReq<'_>) -> impl Future<Output = PgResult<()>>;

  /// Describes a prepared statement's parameter OIDs and result columns.
  fn describe_stmt<'s>(&'s self, stmt: &str)
  -> impl Future<Output = PgResult<StmtDescription<'s>>>;

  /// Describes a bound portal's result columns.
  fn describe_portal<'s>(
    &'s self,
    portal: &str,
  ) -> impl Future<Output = PgResult<Vec<crate::FieldDescription<'s>>>>;

  /// Executes a portal, exposing at most `max_row` rows.
  fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ExecOutput<'s>>>;

  /// Pulls the next bounded step of the active `COPY TO STDOUT`.
  ///
  /// The final step carries the real `COPY <row_cnt>` tag, which is only known
  /// after the stream has been fully scanned.
  fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<CopyOutStep>>;

  /// Feeds one `CopyData` payload of a `COPY ... FROM STDIN` stream.
  ///
  /// A timeout or abort stops the stream without leaving a partial row set
  /// behind.
  fn copy_in_data(
    &mut self,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;

  /// Completes a `COPY ... FROM STDIN` stream and returns the row count.
  fn copy_in_finish(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<u64>>;

  /// Discards a failed `COPY ... FROM STDIN` stream.
  fn copy_in_abort(&mut self) -> impl Future<Output = PgResult<()>>;

  /// Resolves once a notification arrives for one of this session's channels.
  ///
  /// The future is signalled by the per-core TiKV CDC fan-out consumer, so an
  /// idle listener costs no timer wakeups.
  fn wait_notification(&mut self, abort: &AbortToken) -> impl Future<Output = ()>;

  /// Notifications delivered to this session and not yet consumed.
  fn take_notification_li(&mut self) -> Vec<NotificationItem>;

  /// Whether the session listens on at least one notification channel.
  fn has_listen(&self) -> bool;

  /// Publishes the wire backend process id to the session.
  fn set_backend_pid(&mut self, pid: u32);

  /// Closes a prepared statement.
  fn close_stmt(&mut self, stmt: &str) -> impl Future<Output = PgResult<()>>;

  /// Closes a portal.
  fn close_portal(&mut self, portal: &str) -> impl Future<Output = PgResult<()>>;

  /// Applies a session-level GUC assignment.
  fn set_guc(&mut self, key: &str, val: &str) -> impl Future<Output = PgResult<()>>;

  /// Reads the effective value of a session-level GUC without copying when it
  /// already lives in the session overlay.
  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>>;

  /// Session-requested timeouts before the policy layers are resolved.
  fn timeout_cfg(&self) -> TimeoutCfg;

  /// Aborts the running statement and rolls back uncommitted work.
  ///
  /// The server calls this on a timeout, a `CancelRequest` or an abrupt socket
  /// disconnect so pessimistic locks and partial writes are released at once.
  fn abort_and_rollback(&mut self) -> impl Future<Output = PgResult<()>>;

  /// Marks the current explicit transaction aborted without rolling back prior
  /// savepoint state, or rolls back an implicit statement transaction.
  ///
  /// Implementations must transition an open explicit transaction to
  /// [`TransactionStatus::FailedTransaction`] and keep its savepoints, so a
  /// later statement is rejected with `25P02` instead of being committed.
  fn mark_failed(&mut self) -> impl Future<Output = PgResult<()>>;

  /// GUC overlay for dehydrating a session into an idle connection.
  fn guc_delta(&self) -> GucDelta;

  /// Rehydrates a GUC overlay saved by [`Self::guc_delta`].
  fn restore_guc_delta(&mut self, delta: &GucDelta) -> impl Future<Output = PgResult<()>>;
}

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

// ---------------------------------------------------------------------------
// Domain views over the SQL session boundary
// ---------------------------------------------------------------------------

/// Narrow execution view of [`SqlSessionSpi`].
///
/// Consumers that only run and describe statements bound on this trait. The
/// blanket implementation delegates to the umbrella trait so the embedded
/// session and the test harnesses keep a single implementation.
pub trait SessionExecSpi {
  fn txn_status(&self) -> TransactionStatus;
  fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<Vec<ExecOutput<'s>>>>;
  fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;
  fn end_simple_batch(&mut self, commit: bool) -> impl Future<Output = PgResult<()>>;
  fn sync(&mut self, commit: bool) -> impl Future<Output = PgResult<()>>;
  fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;
  fn bind(&mut self, req: BindReq<'_>) -> impl Future<Output = PgResult<()>>;
  fn describe_stmt<'s>(&'s self, stmt: &str)
  -> impl Future<Output = PgResult<StmtDescription<'s>>>;
  fn describe_portal<'s>(
    &'s self,
    portal: &str,
  ) -> impl Future<Output = PgResult<Vec<crate::FieldDescription<'s>>>>;
  fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ExecOutput<'s>>>;
  fn close_stmt(&mut self, stmt: &str) -> impl Future<Output = PgResult<()>>;
  fn close_portal(&mut self, portal: &str) -> impl Future<Output = PgResult<()>>;
}

/// Narrow `COPY` view of [`SqlSessionSpi`].
pub trait SessionCopySpi {
  fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<CopyOutStep>>;
  fn copy_in_data(
    &mut self,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>>;
  fn copy_in_finish(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<u64>>;
  fn copy_in_abort(&mut self) -> impl Future<Output = PgResult<()>>;
}

/// Narrow GUC view of [`SqlSessionSpi`].
pub trait SessionGucSpi {
  fn set_guc(&mut self, key: &str, val: &str) -> impl Future<Output = PgResult<()>>;
  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>>;
  fn timeout_cfg(&self) -> TimeoutCfg;
  fn guc_delta(&self) -> GucDelta;
  fn restore_guc_delta(&mut self, delta: &GucDelta) -> impl Future<Output = PgResult<()>>;
}

/// Narrow `LISTEN`/`NOTIFY` view of [`SqlSessionSpi`].
pub trait SessionNotifySpi {
  fn wait_notification(&mut self, abort: &AbortToken) -> impl Future<Output = ()>;
  fn take_notification_li(&mut self) -> Vec<NotificationItem>;
  fn has_listen(&self) -> bool;
}

/// Narrow lifecycle and cancellation view of [`SqlSessionSpi`].
pub trait SessionLifecycleSpi {
  fn can_dehydrate(&self) -> bool;
  fn is_terminated(&self) -> bool;
  fn set_backend_pid(&mut self, pid: u32);
  fn abort_and_rollback(&mut self) -> impl Future<Output = PgResult<()>>;
  fn mark_failed(&mut self) -> impl Future<Output = PgResult<()>>;
}

impl<T: SqlSessionSpi> SessionExecSpi for T {
  fn txn_status(&self) -> TransactionStatus {
    SqlSessionSpi::txn_status(self)
  }
  fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<Vec<ExecOutput<'s>>>> {
    SqlSessionSpi::execute_simple(self, sql, timeout, abort)
  }
  fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::begin_simple_batch(self, timeout, abort)
  }
  fn end_simple_batch(&mut self, commit: bool) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::end_simple_batch(self, commit)
  }
  fn sync(&mut self, commit: bool) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::sync(self, commit)
  }
  fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::parse(self, name, sql, param_oid_li, timeout, abort)
  }
  fn bind(&mut self, req: BindReq<'_>) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::bind(self, req)
  }
  fn describe_stmt<'s>(
    &'s self,
    stmt: &str,
  ) -> impl Future<Output = PgResult<StmtDescription<'s>>> {
    SqlSessionSpi::describe_stmt(self, stmt)
  }
  fn describe_portal<'s>(
    &'s self,
    portal: &str,
  ) -> impl Future<Output = PgResult<Vec<crate::FieldDescription<'s>>>> {
    SqlSessionSpi::describe_portal(self, portal)
  }
  fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ExecOutput<'s>>> {
    SqlSessionSpi::execute_portal(self, portal, max_row, timeout, abort)
  }
  fn close_stmt(&mut self, stmt: &str) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::close_stmt(self, stmt)
  }
  fn close_portal(&mut self, portal: &str) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::close_portal(self, portal)
  }
}

impl<T: SqlSessionSpi> SessionCopySpi for T {
  fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<CopyOutStep>> {
    SqlSessionSpi::next_copy_out(self, timeout, abort)
  }
  fn copy_in_data(
    &mut self,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::copy_in_data(self, data, timeout, abort)
  }
  fn copy_in_finish(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<u64>> {
    SqlSessionSpi::copy_in_finish(self, timeout, abort)
  }
  fn copy_in_abort(&mut self) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::copy_in_abort(self)
  }
}

impl<T: SqlSessionSpi> SessionGucSpi for T {
  fn set_guc(&mut self, key: &str, val: &str) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::set_guc(self, key, val)
  }
  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    SqlSessionSpi::get_guc(self, key)
  }
  fn timeout_cfg(&self) -> TimeoutCfg {
    SqlSessionSpi::timeout_cfg(self)
  }
  fn guc_delta(&self) -> GucDelta {
    SqlSessionSpi::guc_delta(self)
  }
  fn restore_guc_delta(&mut self, delta: &GucDelta) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::restore_guc_delta(self, delta)
  }
}

impl<T: SqlSessionSpi> SessionNotifySpi for T {
  fn wait_notification(&mut self, abort: &AbortToken) -> impl Future<Output = ()> {
    SqlSessionSpi::wait_notification(self, abort)
  }
  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    SqlSessionSpi::take_notification_li(self)
  }
  fn has_listen(&self) -> bool {
    SqlSessionSpi::has_listen(self)
  }
}

impl<T: SqlSessionSpi> SessionLifecycleSpi for T {
  fn can_dehydrate(&self) -> bool {
    SqlSessionSpi::can_dehydrate(self)
  }
  fn is_terminated(&self) -> bool {
    SqlSessionSpi::is_terminated(self)
  }
  fn set_backend_pid(&mut self, pid: u32) {
    SqlSessionSpi::set_backend_pid(self, pid);
  }
  fn abort_and_rollback(&mut self) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::abort_and_rollback(self)
  }
  fn mark_failed(&mut self) -> impl Future<Output = PgResult<()>> {
    SqlSessionSpi::mark_failed(self)
  }
}
