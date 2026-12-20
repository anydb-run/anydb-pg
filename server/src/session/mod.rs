//! Active PostgreSQL session state machine.
//!
//! One session owns its socket, its executor handle and its replication handler.
//! It processes simple and extended query messages, routes replication commands
//! per frame, enforces the five session timeout through [`timeout::race`], and
//! dehydrates itself as soon as it reaches `ReadyForQuery('I')` with empty
//! buffers.

use core::{future::Future, mem::take, pin::pin, slice, time::Duration};
use std::{borrow::Cow, cell::Cell, rc::Rc, time::Instant};

use anydb_base::{
  Oid, SQLSTATE_ACTIVE_SQL_TXN, SqlType, TimeoutBudget, TimeoutKind, cpu::CpuMeter,
};
use anydb_engine_spi::{IdleParkReq, SessionIdentity};
use anydb_net::CancelRegistry;
use anydb_pg_err::{
  PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED,
};
use anydb_pg_net::{Conn, IdleState};
use anydb_pg_proto::{
  AuthKind, BeMessage, BindReq, CopyResponse, DataRowFieldList, ExecOutput, FeMessage,
  FieldDescription, FormatCode, PROTOCOL_VERSION_3, ReplFrame, ReplHandlerSpi, ReplOutcome,
  ReplStreamSpi, Severity, SqlSessionSpi, StatementOrPortal, TransactionStatus,
};
use anydb_sql_dialect::{PgDialect, SessionVarStore};
use hio::{
  Either,
  select,
  sync::{AbortSource, AbortToken},
  time::{sleep_until, timeout},
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use crate::{
  ADMIN_SHUTDOWN_MSG,
  cancel::{CancelSecret, reregister},
  encode,
  error::{Error, Result},
  guc::{self, GUC_OFF, GUC_ON, GucCmd, ON_CONFLICT_DEFER_AUTOID},
  idle::PgIdleSession,
  query::{self, PrepTable},
  timeout::{self, TimeoutState},
};

/// Flush the row set once the pending write buffer reaches this size.
const RESULT_FLUSH_BYTES: usize = 256 * 1024;
/// Upper bound of bound portals kept for `Describe`.
const PORTAL_LIMIT: usize = 4096;
/// Reclaim a reusable frame buffer above this capacity after one large message.
const BUF_HIGH_WATER: usize = 256 * 1024;
/// Capacity a reclaimed buffer shrinks back to.
const BUF_LOW_WATER: usize = 64 * 1024;

/// One active PostgreSQL session.
pub struct ActiveSession<S: SqlSessionSpi + WireCpuSpi, R: ReplHandlerSpi> {
  /// Negotiated transport.
  conn: Conn,
  /// Immutable authentication facts shared with the idle overlay.
  auth: Rc<SessionIdentity>,
  /// PostgreSQL row-level security bypass privilege of the role.
  bypass_rls: bool,
  /// Executor handle.
  session: S,
  /// Replication handler.
  repl: Option<R>,
  /// Backend process id.
  pid: u32,
  /// Cancellation generation.
  conn_epoch: u64,
  /// Negotiated protocol version.
  proto_ver: u32,
  /// Cancel registration.
  cancel: ActiveCancel,
  /// Cancel registry used to re-arm.
  registry: CancelRegistry,
  /// Resolved deadlines.
  timeout: TimeoutState,
  /// Protocol front-end GUCs and the server-owned auto-id policy.
  guc: SessionVarStore<PgDialect>,
  /// Prepared statements.
  prep: PrepTable,
  /// Restored statements the executor has not parsed again yet.
  pending_parse: HashSet<LocalHipStr<'static>>,
  /// Portal-to-statement bindings used when describing utility statements.
  portal_stmt: HashMap<LocalHipStr<'static>, LocalHipStr<'static>>,
  /// Current transaction state.
  txn: TransactionStatus,
  /// Front-end protocol mode.
  mode: WireMode,
  /// Last moment the client produced a message.
  last_activity: Instant,
  /// Deep-idle threshold.
  deep_idle: Duration,
  /// Whether the session parks after `ReadyForQuery('I')`.
  idle_park: bool,
  /// Hot-connection grace period served in place before dehydration.
  idle_park_delay: Duration,
  /// Shared flag set when the core enters graceful shutdown.
  shutting_down: Rc<Cell<bool>>,
  /// Whether the first read must run before the session may park again.
  resumed: bool,
  /// Abort broadcast owned by the core driver for graceful shutdown.
  driver_abort: AbortToken,
  /// Budget frozen when the current `COPY FROM STDIN` started.
  copy_budget: Option<TimeoutBudget>,
  /// Reusable scratch buffer holding the current inbound frame payload.
  read_buf: Vec<u8>,
}

mod copy;
mod extended;
mod finish;
mod frame;
pub mod meter;
mod repl;
pub(crate) mod seed;
mod simple;
pub(crate) mod text;
pub(crate) mod wire_mode;

use frame::BatchEnd;
use meter::WireCpuSpi;
use seed::{ActiveCancel, Control, LoopEnd, ReadOut, ReadWait, RunEnd, SessionSeed, pinned};
use text::{
  PREP_CAP, is_set_local, output_syncs_guc, prep_upsert, send_field_list, send_show_description,
  show_setting_key, sql_is_batchable, sql_syncs_guc,
};
use wire_mode::WireMode;

/// Runs one executor future under the frame meter, mapping clock failures.
async fn metered<T>(meter: &mut CpuMeter, future: impl Future<Output = Result<T>>) -> Result<T> {
  // Once the request budget is exhausted, error encoding and the final
  // flush still have to complete; they are no longer billed to the request.
  if meter.check().is_err() {
    return future.await;
  }
  match meter.track(future).await {
    Ok(result) => result,
    Err(_) => Err(Error::State("thread CPU clock failed")),
  }
}

/// Stop condition that interrupted an already-started frame body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyStop {
  /// The session read deadline elapsed.
  Deadline,
  /// The cancel token or the driver shutdown token fired.
  Abort,
}

/// Races an already-started frame body against its stop conditions.
async fn race_body_stop(
  abort: &AbortToken,
  driver_abort: &AbortToken,
  deadline: Option<Instant>,
) -> BodyStop {
  match deadline {
    Some(deadline) => match select(
      abort.aborted(),
      select(sleep_until(deadline), driver_abort.aborted()),
    )
    .await
    {
      Either::Left(()) | Either::Right(Either::Right(())) => BodyStop::Abort,
      Either::Right(Either::Left(())) => BodyStop::Deadline,
    },
    None => match select(abort.aborted(), driver_abort.aborted()).await {
      Either::Left(()) | Either::Right(()) => BodyStop::Abort,
    },
  }
}

/// Re-arms the cancel registration after a statement-scoped cancel signal.
fn rearm_registration(
  registry: &CancelRegistry,
  cancel: &mut ActiveCancel,
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
) {
  if !cancel.token.is_aborted() {
    return;
  }
  registry.remove(pid);
  cancel.token = reregister(registry, pid, conn_epoch, proto_ver, cancel.secret);
}

impl<S: SqlSessionSpi + WireCpuSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Builds a session after authentication.
  #[must_use]
  pub fn new(seed: SessionSeed<S, R>) -> Self {
    let SessionSeed {
      conn,
      auth,
      bypass_rls,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      registry,
      replication: _,
      deep_idle,
      idle_park,
      idle_park_delay,
      shutting_down,
      resumed,
      guc,
      prep,
      pending_parse,
      driver_abort,
    } = seed;
    let timeout = TimeoutState::resolve(
      session.timeout_cfg(),
      auth.org_ceiling,
      auth.db_ceiling,
      auth.role_ceiling,
    );
    Self {
      conn,
      auth,
      bypass_rls,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      registry,
      timeout,
      guc,
      prep,
      pending_parse,
      portal_stmt: HashMap::default(),
      txn: TransactionStatus::Idle,
      mode: WireMode::Idle,
      last_activity: Instant::now(),
      deep_idle,
      idle_park,
      idle_park_delay,
      shutting_down,
      resumed,
      driver_abort,
      copy_budget: None,
      read_buf: Vec::new(),
    }
  }

  /// Builds a session over an already negotiated connection.
  ///
  /// Hidden: harness seam used by the allocation gate to drive decoded frames
  /// directly, without the idle-park overlay owned by the core driver.
  #[doc(hidden)]
  pub fn for_gate(conn: Conn, auth: SessionIdentity, session: S) -> Result<Self> {
    let bypass_rls = auth.is_superuser;
    let registry = CancelRegistry::new().map_err(|_| Error::State("OS CSPRNG unavailable"))?;
    let guc = guc::store_from_session(&auth, &session)?;
    Ok(Self::new(SessionSeed {
      conn,
      auth: Rc::new(auth),
      bypass_rls,
      session,
      repl: None,
      pid: 1,
      conn_epoch: 0,
      proto_ver: PROTOCOL_VERSION_3 as u32,
      cancel: ActiveCancel {
        secret: CancelSecret::Mac([0; 4]),
        token: AbortSource::new().token(),
      },
      registry,
      replication: false,
      deep_idle: Duration::ZERO,
      idle_park: false,
      idle_park_delay: Duration::ZERO,
      shutting_down: Rc::new(Cell::new(false)),
      resumed: false,
      guc,
      prep: PrepTable::default(),
      pending_parse: HashSet::default(),
      driver_abort: AbortSource::new().token(),
    }))
  }

  /// Dispatches one frontend frame whose body excludes the tag and length.
  ///
  /// Hidden: harness seam for drivers that own framing. Returns `true` when
  /// the session must close the connection.
  #[doc(hidden)]
  pub async fn dispatch_frame(&mut self, tag: u8, body: &[u8]) -> Result<bool> {
    let mut meter = CpuMeter::new(None);
    Ok(matches!(
      self.handle_frame_bytes(tag, body, &mut meter).await?,
      Control::Close
    ))
  }

  /// Flushes queued backend frames to the transport.
  #[doc(hidden)]
  pub async fn flush(&mut self) -> Result<()> {
    Ok(self.conn.flush().await?)
  }

  /// Runs the session until it dehydrates or closes.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure that ends the connection.
  pub async fn run(mut self) -> Result<RunEnd> {
    match self.run_loop().await {
      Ok(LoopEnd::Idle) => pinned(|| self.finish_idle()).await,
      Ok(LoopEnd::Closed) => pinned(|| self.finish_closed()).await,
      Err(err) => {
        // Any error leaves the loop without running the normal close path;
        // clean up here so no TiKV lock or connection quota leaks.
        pinned(|| self.cleanup_closed()).await;
        Err(err)
      }
    }
  }

  /// Drives the message loop and reports how it ended.
  async fn run_loop(&mut self) -> Result<LoopEnd> {
    loop {
      if self.mode.is_idle()
        && self.txn == TransactionStatus::Idle
        && !self.conn.stream.has_buffered_input()
        && self.session.has_listen()
      {
        if self.send_notification_li()? {
          self.conn.flush().await?;
        }
        let abort = self.cancel.token.clone();
        let driver_abort = self.driver_abort.clone();
        let deadline = self.timeout.idle_session_deadline(self.last_activity);
        let waited = {
          let wait = pin!(async {
            select(
              self.conn.wait_readable(),
              select(
                self.session.wait_notification(&abort),
                driver_abort.aborted(),
              ),
            )
            .await
          });
          match deadline {
            Some(deadline) => timeout(deadline.saturating_duration_since(Instant::now()), wait)
              .await
              .ok(),
            None => Some(wait.await),
          }
        };
        match waited {
          None => {
            // An idle listener is still subject to `idle_session_timeout`.
            self.registry.abort(self.pid);
            let diag = timeout::timeout_diag(TimeoutKind::IdleSession);
            let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
            let _ = self.conn.flush().await;
            return Ok(LoopEnd::Closed);
          }
          Some(Either::Left(res)) => res?,
          Some(Either::Right(Either::Right(()))) => {
            // The driver shutdown token fired: leave through the idle exit so
            // `finish_idle` reports `FATAL 57P01` instead of dropping the
            // socket without a diagnostic.
            return Ok(LoopEnd::Idle);
          }
          Some(Either::Right(Either::Left(()))) => {
            if abort.is_aborted() {
              if self.shutting_down.get() || self.driver_abort.is_aborted() {
                return Ok(LoopEnd::Idle);
              }
              // An administrator terminate ends the connection with the
              // administrator FATAL instead of an ordinary query error.
              if self.shutdown_terminate().await? {
                return Ok(LoopEnd::Closed);
              }
              // A cancel request on an idle listener is statement-scoped, so
              // disarm it and keep the connection parked on its subscriptions.
              self.rearm_cancel();
              continue;
            }
            // A notification wake-up is not a cancellation: deliver the queued
            // frames and keep the connection parked on its subscriptions.
            if self.send_notification_li()? {
              self.conn.flush().await?;
            }
          }
        }
      }
      if self.idle_park
        && !self.resumed
        && self.txn == TransactionStatus::Idle
        && self.mode.is_idle()
        && !self.session.has_listen()
        && !self.conn.stream.has_buffered_input()
        && self.session.can_dehydrate()
        && !self
          .repl
          .as_ref()
          .is_some_and(ReplHandlerSpi::has_temporary_slot)
      {
        if self.conn.stream.pending_out() > 0 {
          self.conn.flush().await?;
        }
        if self.conn.stream.pending_out() == 0 && !self.conn.stream.is_poisoned() {
          let idle_deadline = self.timeout.idle_session_deadline(self.last_activity);
          let park_delay = idle_deadline.map_or(self.idle_park_delay, |deadline| {
            self
              .idle_park_delay
              .min(deadline.saturating_duration_since(Instant::now()))
          });
          if park_delay.is_zero() {
            return Ok(LoopEnd::Idle);
          }
          // Keep the hot session for a short grace period: a follow-up query
          // is answered in place instead of paying park/unpark and overlay
          // serialization. A plain cancel during the wait is disarmed in place.
          let abort = self.cancel.token.clone();
          let driver_abort = self.driver_abort.clone();
          match select(
            timeout(park_delay, self.conn.wait_readable()),
            select(abort.aborted(), driver_abort.aborted()),
          )
          .await
          {
            Either::Left(Ok(Ok(()))) => {}
            Either::Left(Ok(Err(err))) => return Err(err.into()),
            Either::Left(Err(_)) => {
              // A cancelled readiness poll keeps a transient driver reference on
              // the descriptor. The core driver retries the park through
              // `IdleConnPool::park_try`, so the session returns instead of
              // sleeping on a fixed settle delay.
              return Ok(LoopEnd::Idle);
            }
            Either::Right(Either::Left(())) | Either::Right(Either::Right(())) => {
              if self.shutting_down.get() || self.driver_abort.is_aborted() {
                // The session sends `FATAL 57P01` itself instead of parking.
                return Ok(LoopEnd::Idle);
              }
              if self.shutdown_terminate().await? {
                return Ok(LoopEnd::Closed);
              }
              // A cancel on an idle hot session is statement-scoped: disarm it
              // and keep the connection open.
              self.rearm_cancel();
              continue;
            }
          }
        }
      }

      match self.read_frame().await? {
        ReadOut::Frame(tag) => {
          self.resumed = false;
          // Meter frame decode, backend encoding and the real write CPU.
          // Waiting for socket readiness consumes no thread CPU, so the same
          // meter never charges network wait.
          let (batch_end, exhausted) =
            if tag == b'X' || (self.mode.skip_until_sync() && matches!(tag, b'S' | b'H')) {
              let mut meter = CpuMeter::new(None);
              let control = self.serve_frame(tag, &mut meter).await?;
              (BatchEnd::Done(control), false)
            } else if self.mode.skip_until_sync() {
              (BatchEnd::Done(Control::Continue), false)
            } else {
              match self.session.begin_wire_meter().await {
                Ok(mut meter) => {
                  let served = self.serve_wire_batch(tag, &mut meter).await;
                  let exhausted = self.session.finish_wire_meter(meter);
                  (served?, exhausted)
                }
                Err(diag) => {
                  self.sync_txn();
                  if self.txn == TransactionStatus::Idle {
                    self.portal_stmt.clear();
                  }
                  let control = if tag == b'S' {
                    let _ = self.mode.take_sync();
                    encode::send_error(&mut self.conn, &diag)?;
                    encode::send_ready(&mut self.conn, self.txn)?;
                    Control::StopBatch
                  } else {
                    self.fail_frame(tag, *diag).await?
                  };
                  if self.conn.stream.buffered_in() == 0 {
                    self.conn.flush().await?;
                  }
                  (BatchEnd::Done(control), false)
                }
              }
            };
          if exhausted {
            // Already encoded replies are flushed before this return, so
            // committed results stay visible while later writes stop.
            return Ok(LoopEnd::Closed);
          }
          // Idle-in-transaction time is measured from the end of the response,
          // not from the moment the request arrived. Skip the clock read when
          // neither idle timeout is configured.
          if self.timeout.effective.idle_in_txn_ms > 0
            || self.timeout.effective.idle_session_ms > 0
          {
            self.last_activity = Instant::now();
          }
          if self.read_buf.capacity() > BUF_HIGH_WATER {
            self.read_buf.shrink_to(BUF_LOW_WATER);
          }
          match batch_end {
            BatchEnd::Done(Control::Continue | Control::StopBatch) => {}
            BatchEnd::Done(Control::Close) | BatchEnd::Terminate | BatchEnd::Eof => {
              return Ok(LoopEnd::Closed);
            }
            BatchEnd::Abort => {
              self.shutdown_terminate().await?;
              return Ok(LoopEnd::Closed);
            }
            BatchEnd::Deadline(kind) => return Ok(self.finish_deadline(kind).await),
          }
        }
        ReadOut::Eof => return Ok(LoopEnd::Closed),
        ReadOut::Abort => {
          // An abort that escapes `read_frame` always closes the connection:
          // either an administrator terminate or the shutdown latch fired, so
          // the `FATAL 57P01` diagnostic is flushed here exactly like on the
          // batch paths before the socket is released.
          self.shutdown_terminate().await?;
          return Ok(LoopEnd::Closed);
        }
        ReadOut::Deadline(kind) => return Ok(self.finish_deadline(kind).await),
      }
    }
  }

  /// Aborts in-flight work, rolls back, sends the timeout diagnostic and closes.
  async fn finish_deadline(&mut self, kind: TimeoutKind) -> LoopEnd {
    // The deadline kills the statement before the rollback observes it,
    // so an executor waiting on the token sees the abort too.
    self.registry.abort(self.pid);
    self.rollback().await;
    // A deadline that fires while a partial frame is in flight drops the
    // pending read, which poisons the channel. The diagnostic is then
    // best effort: the connection closes either way.
    let _ = encode::send_diag(
      &mut self.conn,
      &timeout::timeout_diag(kind),
      timeout::timeout_severity(kind),
    );
    let _ = self.conn.flush().await;
    LoopEnd::Closed
  }

  /// Whether an abort wake means the connection must close.
  ///
  /// A plain `pg_cancel_backend` is a statement-scoped event: when it arrives
  /// while the backend is idle it must be disarmed instead of closing the
  /// socket. Only an administrator terminate or shutdown ends the connection.
  fn abort_closes(&self) -> bool {
    self.session.is_terminated() || self.shutting_down.get() || self.driver_abort.is_aborted()
  }

  /// Reads the next frame, applying the deadlines and the abort token.
  async fn read_frame(&mut self) -> Result<ReadOut> {
    loop {
      let abort = self.cancel.token.clone();
      if abort.is_aborted() {
        if self.abort_closes() {
          return Ok(ReadOut::Abort);
        }
        self.rearm_cancel();
        continue;
      }
      let out = if self.txn == TransactionStatus::Idle {
        let deadline = self.timeout.idle_session_deadline(self.last_activity);
        match self.read_bounded(deadline, &abort).await? {
          ReadWait::Frame(Some(tag)) => ReadOut::Frame(tag),
          ReadWait::Frame(None) => ReadOut::Eof,
          ReadWait::Deadline => ReadOut::Deadline(TimeoutKind::IdleSession),
          ReadWait::Abort => ReadOut::Abort,
        }
      } else {
        // Waiting for the next command inside a transaction.
        let (deadline, kind) = match self.timeout.wait_deadline(self.last_activity) {
          Some((deadline, kind)) => (Some(deadline), Some(kind)),
          None => (None, None),
        };
        match self.read_bounded(deadline, &abort).await? {
          ReadWait::Frame(Some(tag)) => ReadOut::Frame(tag),
          ReadWait::Frame(None) => ReadOut::Eof,
          ReadWait::Deadline => ReadOut::Deadline(kind.unwrap_or(TimeoutKind::IdleInTransaction)),
          ReadWait::Abort => ReadOut::Abort,
        }
      };
      if matches!(out, ReadOut::Abort) && !self.abort_closes() {
        // A late cancel raced the readiness wait: disarm it and keep waiting
        // so the client keeps its connection.
        self.rearm_cancel();
        continue;
      }
      return Ok(out);
    }
  }

  /// Races one frame read against an optional deadline and the abort token.
  ///
  /// Both the readiness wait and the frame body observe the stop conditions,
  /// so a peer that sends only a frame prefix cannot pin a timeout or an
  /// administrator terminate.
  async fn read_bounded(
    &mut self,
    deadline: Option<Instant>,
    abort: &AbortToken,
  ) -> Result<ReadWait> {
    let driver_abort = self.driver_abort.clone();
    match deadline {
      Some(deadline) => {
        // A deadline that already passed must not wait for another readiness
        // event before the timeout fires.
        if deadline <= Instant::now() {
          return Ok(ReadWait::Deadline);
        }
        match select(
          self.conn.wait_readable(),
          select(
            abort.aborted(),
            select(sleep_until(deadline), driver_abort.aborted()),
          ),
        )
        .await
        {
          Either::Left(res) => res?,
          Either::Right(Either::Left(())) => return Ok(ReadWait::Abort),
          Either::Right(Either::Right(Either::Left(()))) => return Ok(ReadWait::Deadline),
          Either::Right(Either::Right(Either::Right(()))) => {
            self.registry.abort(self.pid);
            return Ok(ReadWait::Abort);
          }
        }
      }
      None => {
        match select(
          self.conn.wait_readable(),
          select(abort.aborted(), driver_abort.aborted()),
        )
        .await
        {
          Either::Left(res) => res?,
          Either::Right(Either::Left(())) => return Ok(ReadWait::Abort),
          Either::Right(Either::Right(())) => {
            self.registry.abort(self.pid);
            return Ok(ReadWait::Abort);
          }
        }
      }
    }
    // The readiness wait is over; finish the frame while still observing the
    // stop conditions in case the peer stalls inside the frame.
    self.read_body_bounded(deadline, true).await
  }

  /// Completes one ready frame body while racing the stop conditions.
  ///
  /// `ignore_plain_cancel` keeps a statement-scoped cancel from dropping an
  /// in-flight transfer: the cancel token is re-armed and the same read future
  /// keeps running, so no buffered bytes are lost. Closing stops drop the read;
  /// the caller then closes the connection.
  async fn read_body_bounded(
    &mut self,
    deadline: Option<Instant>,
    ignore_plain_cancel: bool,
  ) -> Result<ReadWait> {
    let Self {
      conn,
      read_buf,
      session,
      registry,
      cancel,
      pid,
      conn_epoch,
      proto_ver,
      shutting_down,
      driver_abort,
      ..
    } = self;
    let (pid, conn_epoch, proto_ver) = (*pid, *conn_epoch, *proto_ver);
    let mut body = pin!(encode::read_payload_ready_into(conn, read_buf));
    loop {
      let token = cancel.token.clone();
      let stop = pin!(race_body_stop(&token, driver_abort, deadline));
      match select(body.as_mut(), stop).await {
        Either::Left(res) => return res.map(ReadWait::Frame),
        Either::Right(BodyStop::Deadline) => return Ok(ReadWait::Deadline),
        Either::Right(BodyStop::Abort) => {
          if driver_abort.is_aborted() {
            registry.abort(pid);
            return Ok(ReadWait::Abort);
          }
          if !ignore_plain_cancel || session.is_terminated() || shutting_down.get() {
            return Ok(ReadWait::Abort);
          }
          rearm_registration(registry, cancel, pid, conn_epoch, proto_ver);
        }
      }
    }
  }

  /// Rolls back uncommitted work and releases pessimistic locks.
  async fn rollback(&mut self) {
    if let Err(err) = self.session.abort_and_rollback().await {
      log::debug!("anydb_pg_server: rollback failed: {err:?}");
    }
  }

  /// Terminates the session with `FATAL 57P01` when shutdown already began.
  ///
  /// Returns `true` when the control flow must close the connection.
  async fn shutdown_terminate(&mut self) -> Result<bool> {
    let terminated = self.session.is_terminated();
    if !terminated && !self.shutting_down.get() && !self.driver_abort.is_aborted() {
      return Ok(false);
    }
    self.rollback().await;
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
    let _ = self.conn.flush().await;
    Ok(true)
  }

  /// Marks an active explicit transaction aborted or rolls back an implicit statement.
  async fn mark_failed(&mut self) {
    if let Err(err) = self.session.mark_failed().await {
      log::debug!("anydb_pg_server: mark_failed failed: {err:?}");
    }
  }

  /// Replaces an aborted registration so a later statement starts cleanly.
  ///
  /// A live registration is left untouched: re-arming it would drop a cancel
  /// that races the end of the previous statement.
  fn rearm_cancel(&mut self) {
    rearm_registration(
      &self.registry,
      &mut self.cancel,
      self.pid,
      self.conn_epoch,
      self.proto_ver,
    );
  }

  /// Mirrors the executor GUCs into the wire store and emits `ParameterStatus`
  /// for every tracked parameter whose advertised value changed.
  fn sync_guc_from_session(&mut self) -> Result<()> {
    let Self {
      conn,
      auth,
      session,
      guc,
      ..
    } = self;
    guc::sync_from_session_with(guc, session, auth, |wire, value| {
      encode::send_parameter(conn, wire, value)
    })
  }

  /// Refreshes the transaction state from the executor.
  fn sync_txn(&mut self) {
    let status = self.session.txn_status();
    match status {
      TransactionStatus::Idle => self.timeout.end_txn(),
      TransactionStatus::InTransaction | TransactionStatus::FailedTransaction => {
        self.timeout.begin_txn_now()
      }
    }
    self.txn = status;
  }

  /// Re-resolves the timeout policy after a GUC change.
  fn refresh_timeout(&mut self) {
    let cfg = self.session.timeout_cfg();
    self.timeout.refresh(
      cfg,
      self.auth.org_ceiling,
      self.auth.db_ceiling,
      self.auth.role_ceiling,
    );
  }
}
