//! Protocol handler and lifecycle hook driven by the generic core server.

use core::{result::Result as StdResult, time::Duration};
use std::rc::Rc;

use anydb_base::Error as BaseError;
use anydb_net::{
  CancelReq, CoreHook, IdleTls, NetTcpStream, NetUdsStream, ProtocolServerSpi, RawConn,
  ResumedConn as NetResumedConn, Result as NetLayerResult, RunOutcome,
};
use anydb_spi_net::{
  HandshakeOutcome, IdleParkReq as SpiIdleParkReq, IdleSessionSpi, IdleTls as SpiIdleTls,
  InlineOutcome, NetErr, ProtocolServerSpi as SpiProtocolServer, RawConn as SpiRawConn,
  RunOutcome as SpiRunOutcome, SpiResumedConn, SpiRunOutcome as SpiServerRunOutcome,
};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::{AuthLookup, ReplHandlerSpi, SqlSessionSpi};
use anydb_spi_tenant::EngineAuthSpi;
use hio::{Either, select, tls::TlsState};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;

use super::*;
use crate::{Incoming, cancel::CancelMatch, negotiate, session::seed::pinned};

/// Grace period a draining core still grants an in-flight startup packet so the
/// peer receives a `57P03` diagnostic instead of a silent close.
const SHUTDOWN_REJECT_GRACE: Duration = Duration::from_secs(1);

/// Negotiated connection of one active PostgreSQL session.
type PgConn<S, R> = SessionSeed<S, R>;

/// Protocol handler the generic driver drives.
pub struct PgHandler<S, R, A, H, O> {
  /// Shared server state.
  pub(super) server: Rc<Server<S, R, A, H>>,
  /// Engine-side session opener.
  pub(super) open: O,
  /// Startup negotiation tuning of the listener.
  pub(super) net: NetCfg,
}

impl<S, R, A, H, O> PgHandler<S, R, A, H, O> {
  /// Builds a protocol handler around shared server state, opener, and network config.
  #[must_use]
  pub fn new(server: Rc<Server<S, R, A, H>>, open: O, net: NetCfg) -> Self {
    Self { server, open, net }
  }
}

impl<S, R, A, H, O> PgHandler<S, R, A, H, O>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  async fn handshake_inner(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> StdResult<HandshakeOutcome<PgConn<S, R>>, BaseError> {
    // The source address is only available before `negotiate` consumes the
    // transport. A Unix-socket peer is a trusted local source.
    let source = match &raw {
      RawConn::Tcp(_, peer) => Some(peer.ip()),
      RawConn::Uds(_) => None,
    };
    // Poll the startup packet first and only then the drain latch, so a peer
    // that already sent its startup still receives the `57P03` rejection. The
    // grace period bounds a slow peer instead of letting it pin the drain.
    let incoming = match select(
      negotiate(raw, &self.net),
      reject_after_grace(&abort, SHUTDOWN_REJECT_GRACE),
    )
    .await
    {
      Either::Left(res) => res.map_err(net_to_base)?,
      Either::Right(()) => {
        return Err(BaseError::Protocol("handshake cancelled during shutdown"));
      }
    };
    if abort.is_aborted() {
      return match incoming {
        Incoming::Conn(mut conn) => Err(reject_shutdown(&mut conn).await),
        Incoming::Cancel(_) => Err(BaseError::Protocol("cancel frame during shutdown")),
      };
    }
    match incoming {
      Incoming::Cancel(req) => {
        if !self.server.route_cancel(&req)
          && let Some(target) = self.server.remote_cancel_node(&req)
          && self.server.cancel_rate_allow(source)
        {
          pinned(|| self.server.forward_cancel(target, &req))
            .await
            .map_err(to_base)?;
        }
        Ok(HandshakeOutcome::Cancel)
      }
      Incoming::Conn(mut conn) => {
        let sni = conn.take_sni();
        match pinned(|| {
          self
            .server
            .login_session(*conn, sni.as_deref(), &abort, &self.open)
        })
        .await
        {
          Ok(Some(seed)) => Ok(HandshakeOutcome::Conn(seed)),
          Ok(None) => Err(BaseError::Protocol("startup rejected")),
          Err(err) => {
            log::debug!("anydb_pg_server: login failed: {err:?}");
            Err(to_base(err))
          }
        }
      }
    }
  }

  async fn run_active_inner(
    &self,
    mut conn: PgConn<S, R>,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<PgIdleSession> {
    let pid = conn.pid;
    // The driver owns the shutdown grace timer; wiring its token and grace
    // period into the session keeps one cancellation channel instead of two
    // that can drift apart.
    conn.driver_abort = abort;
    conn.idle_park_delay = idle_park_delay;
    match pinned(|| ActiveSession::new(conn).run()).await {
      Ok(RunEnd::Idle(park)) => RunOutcome::Idle(park),
      Ok(RunEnd::Closed { .. }) => RunOutcome::Closed,
      Err(err) => {
        log::debug!("anydb_pg_server: session ended: {err:?}");
        self.server.registry.remove(pid);
        RunOutcome::Closed
      }
    }
  }

  async fn resume_inner(
    &self,
    idle: NetResumedConn<PgIdleSession>,
    abort: AbortToken,
  ) -> StdResult<PgConn<S, R>, BaseError> {
    pinned(|| {
      self
        .server
        .resume_session(idle, abort, &self.open, self.net.stream)
    })
    .await
    .map_err(to_base)
  }

  fn try_inline_idle_inner(&self, rx_buf: &[u8], tx_buf: &mut Vec<u8>) -> InlineOutcome {
    let mut off = 0usize;
    while off < rx_buf.len() {
      let Some(&tag) = rx_buf.get(off) else {
        break;
      };
      let Some(head) = rx_buf.get(off + 1..off + 5) else {
        break;
      };
      let len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
      if len < MIN_FRAME_LEN {
        break;
      }
      let Some(end) = off.checked_add(len + 1) else {
        break;
      };
      if end > rx_buf.len() {
        break;
      }
      match tag {
        // A `Sync` batch boundary is answerable without the executor: the
        // parked session is always at `ReadyForQuery('I')`. A malformed length
        // takes the unpark path so the session reports the protocol error.
        b'S' if len == MIN_FRAME_LEN => tx_buf.extend_from_slice(&READY_IDLE),
        b'H' if len == MIN_FRAME_LEN => {}
        b'X' if len == MIN_FRAME_LEN => {
          if off == 0 {
            return InlineOutcome::Close;
          }
          return InlineOutcome::Handled { consumed: off };
        }
        _ => {
          if off == 0 {
            return InlineOutcome::Unpark;
          }
          return InlineOutcome::Handled { consumed: off };
        }
      }
      off = end;
    }
    if off == 0 {
      InlineOutcome::Unpark
    } else {
      InlineOutcome::Handled { consumed: off }
    }
  }

  fn handle_cancel_inner(&self, id: u64, secret: &[u8]) -> bool {
    let Ok(pid) = u32::try_from(id) else {
      return false;
    };
    CancelReq::new(pid, secret)
      .is_some_and(|req| self.server.dispatch_cancel(&req) != CancelMatch::Miss)
  }
}

fn base_to_net_err(err: BaseError) -> NetErr {
  match err {
    BaseError::Io(io_err) => NetErr::Io(io_err.to_string().into()),
    other => NetErr::Protocol(other.to_string().into()),
  }
}

impl<S, R, A, H, O> ProtocolServerSpi for PgHandler<S, R, A, H, O>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  type Conn = PgConn<S, R>;
  type Idle = PgIdleSession;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> StdResult<HandshakeOutcome<Self::Conn>, BaseError> {
    self.handshake_inner(raw, abort).await
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    self.run_active_inner(conn, abort, idle_park_delay).await
  }

  async fn resume(
    &self,
    idle: NetResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> StdResult<Self::Conn, BaseError> {
    self.resume_inner(idle, abort).await
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    self.try_inline_idle_inner(rx_buf, tx_buf)
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    self.handle_cancel_inner(id, secret)
  }
}

impl<S, R, A, H, O> SpiProtocolServer for PgHandler<S, R, A, H, O>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = PgConn<S, R>;
  type Session = PgIdleSession;
  type UserTls = Box<TlsState>;

  async fn handshake(
    &self,
    raw: SpiRawConn<Self::TcpStream, Self::UdsStream>,
    abort: AbortToken,
  ) -> StdResult<HandshakeOutcome<Self::Conn>, NetErr> {
    let raw = match raw {
      SpiRawConn::Tcp(stream, peer) => RawConn::Tcp(stream.into_inner(), peer),
      SpiRawConn::Uds(stream) => RawConn::Uds(stream.into_inner()),
    };
    self
      .handshake_inner(raw, abort)
      .await
      .map_err(base_to_net_err)
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> SpiServerRunOutcome<Self> {
    match self.run_active_inner(conn, abort, idle_park_delay).await {
      RunOutcome::Closed => SpiRunOutcome::Closed,
      RunOutcome::Idle(park) => {
        let park = *park;
        let idle_timeout_ms = park.session.idle_timeout_ms();
        let meta = park.session.idle_meta();
        let tls = match park.tls {
          IdleTls::Plain => SpiIdleTls::Plain,
          IdleTls::Ktls => SpiIdleTls::Ktls,
          IdleTls::UserTls(state) => SpiIdleTls::UserTls(state),
        };
        SpiRunOutcome::Idle(Box::new(SpiIdleParkReq {
          io: NetTcpStream::new(park.io),
          tls,
          abort: park.abort,
          session: park.session,
          idle_timeout_ms,
          deep_delay_ms: park.deep_delay_ms,
          tenant_id: meta.map(|m| m.tenant_id),
          deadline_ms: meta.map(|m| m.deadline_ms),
        }))
      }
    }
  }

  async fn resume(
    &self,
    idle: SpiResumedConn<Self>,
    abort: AbortToken,
  ) -> StdResult<Self::Conn, NetErr> {
    let tls = match idle.tls {
      SpiIdleTls::Plain => IdleTls::Plain,
      SpiIdleTls::Ktls => IdleTls::Ktls,
      SpiIdleTls::UserTls(state) => IdleTls::UserTls(state),
    };
    let net_idle = NetResumedConn {
      id: idle.id,
      io: idle.io.into_inner(),
      tls,
      abort: idle.abort,
      rx_prefix: idle.rx_prefix,
      session: idle.session,
    };
    self
      .resume_inner(net_idle, abort)
      .await
      .map_err(base_to_net_err)
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    self.try_inline_idle_inner(rx_buf, tx_buf)
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    self.handle_cancel_inner(id, secret)
  }
}

/// Completes only after `abort` fires and the grace period elapsed.
///
/// Racing the startup packet against this future gives an in-flight handshake a
/// bounded window to finish and receive the shutdown diagnostic, while a peer
/// that never sends its startup is still dropped on time.
async fn reject_after_grace(abort: &AbortToken, grace: Duration) {
  abort.aborted().await;
  sleep(grace).await;
}

/// Sends the `57P03` shutdown diagnostic to one negotiated startup connection.
async fn reject_shutdown(conn: &mut Conn) -> BaseError {
  let diag = PgDiag::new(
    SQLSTATE_CANNOT_CONNECT_NOW,
    "the database system is shutting down",
  );
  let write = async {
    encode::send_diag(conn, &diag, Severity::Fatal)?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };
  match timeout(REJECT_TIMEOUT, write).await {
    Ok(Ok(())) => {}
    Ok(Err(err)) => return to_base(err),
    Err(_) => return BaseError::Internal("startup rejection write timed out"),
  }
  if let Err(err) = conn.shutdown().await {
    log::debug!("anydb_pg_server: shutdown rejection close failed: {err:?}");
  }
  BaseError::Protocol("startup rejected during shutdown")
}

/// Lifecycle hook that releases slots and terminates parked connections.
pub(super) struct PgHook<S, R, A, H> {
  /// Shared server state.
  pub(super) server: Rc<Server<S, R, A, H>>,
}

impl<S, R, A, H, O> CoreHook<PgHandler<S, R, A, H, O>> for PgHook<S, R, A, H>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  fn conn_accept(&self, _id: u64) -> NetLayerResult<()> {
    if self.server.shutting_down.get() {
      return Err(anydb_net::Error::State("shutting down"));
    }
    Ok(())
  }

  fn conn_started(&self, id: u64, conn: &mut PgConn<S, R>) {
    self.server.id_pid.borrow_mut().insert(id, conn.pid);
  }

  fn conn_resumed(&self, _id: u64, _conn: &mut PgConn<S, R>) {}

  async fn conn_closed(&self, id: u64) {
    let pid = self.server.id_pid.borrow_mut().remove(&id);
    if let Some(pid) = pid {
      self.server.release_pid(pid).await;
    }
  }

  fn shutdown_started(&self) {
    self.server.shutting_down.set(true);
  }

  async fn shutdown_idle(&self, conn: NetResumedConn<PgIdleSession>) {
    self
      .server
      .terminate_idle(conn, self.server.stream.get())
      .await;
  }

  async fn idle_timeout(&self, conn: NetResumedConn<PgIdleSession>) {
    self
      .server
      .timeout_idle(conn, self.server.stream.get())
      .await;
  }

  fn shutdown_abort(&self) {
    // Parked connections were already drained with their `FATAL 57P01`
    // diagnostic before the grace deadline expired, and every one of their
    // cancel entries was released with the socket, so aborting the idle table
    // here would only rescan leftover entries that own no transport. Active
    // sessions observe the abort broadcast through their registrations.
    self.server.registry.abort_all();
  }
}
