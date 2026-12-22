//! Per-core TCP and Unix-socket listener with PostgreSQL startup negotiation.

use core::time::Duration;
use std::{net::SocketAddr, path::Path, rc::Rc};

use anydb_engine_spi::RawConn;
use anydb_net::{CancelReq, NetConn, NetListener, Shutdown, TlsAcceptorSlot};
use anydb_pg_net::{
  Conn, Error, LEN_FIELD_LEN, MIN_STARTUP_LEN, NetCfg, PgStream, Result, STARTUP_HEAD_LEN,
  StreamCfg, TLS_ACCEPT, TLS_REJECT,
};
use anydb_pg_proto::{
  CANCEL_REQUEST_CODE, GSSENC_REQUEST_CODE, MAX_CANCEL_SECRET_LEN, MAX_STARTUP_PACKET_LEN,
  MAX_UNAUTH_FRAME_LEN, MIN_CANCEL_SECRET_LEN, PROTOCOL_VERSION_3, SSL_REQUEST_CODE,
};
use hio::{
  Either, PlatDriver, current_net_core,
  net::{AsDriverSock, NetCore, NetExtDriver, ToSockAddr},
  select,
  tcp::TcpStream,
  uds::UnixStream,
};
use hio_buf::{BufPool, ReadRentExt, WriteRentExt};
use hio_conn::{IoStream, ListenerCfg, TlsMode};
use hio_exec::timeout;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

/// Length of a negotiation request, which carries no payload.
const NEGOTIATION_LEN: u32 = (LEN_FIELD_LEN * 2) as u32;
/// Bytes of the pid field in a `CancelRequest` body.
const CANCEL_PID_LEN: usize = 4;
/// Smallest `CancelRequest` length field: header, pid and the smallest secret.
const MIN_CANCEL_LEN: u32 = (STARTUP_HEAD_LEN + CANCEL_PID_LEN + MIN_CANCEL_SECRET_LEN) as u32;
/// Largest `CancelRequest` length field: header, pid and the largest secret.
const MAX_CANCEL_LEN: u32 = (STARTUP_HEAD_LEN + CANCEL_PID_LEN + MAX_CANCEL_SECRET_LEN) as u32;
/// First byte of a TLS ClientHello record, used by direct TLS negotiation.
const TLS_HANDSHAKE_BYTE: u8 = 0x16;
/// Accepted negotiation hand-offs before the peer is rejected.
const MAX_NEGOTIATION_STEP: usize = 4;

/// Splits the length and code of a startup prefix.
#[inline]
fn split_head(head: [u8; STARTUP_HEAD_LEN]) -> (u32, u32) {
  let [l0, l1, l2, l3, c0, c1, c2, c3] = head;
  (
    u32::from_be_bytes([l0, l1, l2, l3]),
    u32::from_be_bytes([c0, c1, c2, c3]),
  )
}

/// First packet the peer sent after negotiation.
pub enum Incoming {
  /// A regular startup message opens a session.
  Conn(Box<Conn>),
  /// A cancel request names a running backend and closes afterwards.
  Cancel(Box<CancelReq>),
}

/// Bound TCP or Unix-socket listener for one hio core.
///
/// Every core of an `hio` `mode = "each"` runtime builds its own listener on
/// the same TCP address through [`TcpListener::bind_reused`]. The kernel spreads
/// accepted connections across the per-core queues, so a connection never
/// leaves the core that accepted it.
pub struct Listener {
  /// Protocol-agnostic per-core listener.
  inner: NetListener,
  /// Listener and session tuning.
  cfg: NetCfg,
}

/// Pieces one accepted connection needs after the accept.
#[derive(Clone)]
struct AcceptCtx {
  /// Server TLS configuration, if any.
  tls: Option<TlsAcceptorSlot>,
  /// Transport security actually enforced.
  mode: TlsMode,
  /// Startup negotiation deadline.
  deadline: Option<Duration>,
  /// Frame channel tuning.
  stream: StreamCfg,
  /// Per-core pool the frame channel leases from.
  pool: Rc<BufPool>,
}

impl Listener {
  /// Converts [`NetCfg`] socket options into [`ListenerCfg`].
  const fn listener_cfg(cfg: &NetCfg) -> ListenerCfg {
    ListenerCfg {
      nodelay: cfg.nodelay,
      tcp_defer_accept: cfg.tcp_defer_accept,
      keep_alive: cfg.keep_alive,
      tcp_user_timeout: cfg.tcp_user_timeout,
    }
  }

  /// Binds and listens on the calling core with address and port reuse.
  ///
  /// # Errors
  ///
  /// Forwards the bind, listen or address resolution failure.
  pub fn bind_tcp(core: NetCore, addr: impl ToSockAddr, cfg: NetCfg) -> Result<Self> {
    let inner = NetListener::bind_tcp(core, addr, Self::listener_cfg(&cfg))?;
    Ok(Self { inner, cfg })
  }

  /// Binds a Unix domain socket on the calling core.
  ///
  /// # Errors
  ///
  /// Forwards the bind or listen failure, including the refusal to reclaim a
  /// live endpoint at `path`.
  pub fn bind_uds(core: NetCore, path: impl AsRef<Path>, cfg: NetCfg) -> Result<Self> {
    let inner = NetListener::bind_uds(core, path, Self::listener_cfg(&cfg))?;
    Ok(Self { inner, cfg })
  }

  /// TCP address the listener is bound to.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`] for a local-socket listener and forwards the
  /// driver lookup failure.
  pub fn tcp_addr(&self) -> Result<SocketAddr> {
    Ok(self.inner.tcp_addr()?)
  }

  /// Path of a local-socket listener, or `None` for a TCP listener.
  #[inline]
  pub fn uds_path(&self) -> Option<&Path> {
    self.inner.uds_path()
  }

  /// Accepts one connection and completes startup negotiation.
  ///
  /// A plaintext `SSLRequest` is answered with `S` and upgraded through the
  /// configured [`TlsAcceptorSlot`]; without a configuration it is answered
  /// with `N` and the connection continues in plaintext. `GSSENCRequest` is
  /// always declined, and a plaintext startup message needs no extra round
  /// trip.
  ///
  /// # Errors
  ///
  /// Returns the accept failure, a protocol rejection, the TLS handshake
  /// failure, or [`Error::StartupTimeout`].
  pub async fn accept(&self) -> Result<Incoming> {
    let raw = self.inner.accept_raw().await?;
    handshake(raw, self.ctx()).await
  }

  /// Accepts connections and runs `handler` inline on this core.
  ///
  /// A handler failure or a failed startup negotiation closes only that
  /// connection and the loop keeps accepting, so a probe that connects and
  /// disconnects cannot take the listener down. After the shutdown latch is
  /// hit the loop stops accepting, and an in-flight handler always finishes
  /// before the listener returns.
  ///
  /// # Errors
  ///
  /// Returns only the accept failure.
  pub async fn serve<F>(self, stop: Shutdown, mut handler: F) -> Result<()>
  where
    F: AsyncFnMut(Conn) -> Result<()>,
  {
    loop {
      if stop.hit() {
        break;
      }
      match select(self.inner.accept_raw(), stop.wait()).await {
        Either::Right(()) => break,
        Either::Left(Ok(raw)) => {
          if stop.hit() {
            break;
          }
          match handshake(raw, self.ctx()).await {
            Ok(Incoming::Conn(conn)) => {
              let _ = handler(*conn).await;
            }
            Ok(Incoming::Cancel(req)) => self.route_cancel(req),
            Err(_) => {}
          }
        }
        Either::Left(Err(err)) => return Err(err.into()),
      }
    }
    Ok(())
  }

  /// Closes the listener and awaits the driver completion.
  ///
  /// # Errors
  ///
  /// Forwards the close failure.
  pub async fn close(self) -> Result<()> {
    Ok(self.inner.close().await?)
  }

  /// Splits the listener into its protocol-agnostic handle and tuning.
  ///
  /// A generic driver takes ownership of the handle while the protocol
  /// implementation keeps the tuning for startup negotiation.
  #[must_use]
  pub fn into_raw(self) -> (NetListener, NetCfg) {
    (self.inner, self.cfg)
  }

  /// Builds the negotiation context of one accepted connection.
  fn ctx(&self) -> AcceptCtx {
    AcceptCtx {
      tls: self.cfg.tls.clone(),
      mode: self.cfg.effective_tls_mode(),
      deadline: self.cfg.startup_timeout,
      stream: self.cfg.stream,
      pool: Rc::clone(self.inner.pool()),
    }
  }

  /// Routes one cancel request to the core that owns its pid.
  fn route_cancel(&self, req: Box<CancelReq>) {
    match &self.cfg.cancel {
      Some(hub) if hub.route(&req) => {}
      Some(_) => log::debug!(
        "anydb_pg_server: cancel inbox for pid {} is closed",
        req.pid
      ),
      None => log::debug!(
        "anydb_pg_server: cancel request for pid {} dropped",
        req.pid
      ),
    }
  }
}

/// Negotiates the first PostgreSQL packet over one raw transport.
///
/// This is the startup stage a generic core driver runs inside the per-session
/// handshake task, so acceptance, TLS upgrade, cancel classification and the
/// startup deadline keep their listener semantics.
///
/// # Errors
///
/// Returns the accept failure, a protocol rejection, the TLS handshake failure,
/// or [`Error::StartupTimeout`].
pub async fn negotiate(raw: RawConn, cfg: &NetCfg) -> Result<Incoming> {
  let ctx = AcceptCtx {
    tls: cfg.tls.clone(),
    mode: cfg.effective_tls_mode(),
    deadline: cfg.startup_timeout,
    stream: cfg.stream,
    pool: current_net_core().shared_pool(),
  };
  handshake(raw, ctx).await
}

/// Runs startup negotiation with the configured deadline.
///
/// Cancelling this future closes the fresh stream, which is safe because no
/// application bytes have been buffered yet.
async fn handshake(raw: RawConn, ctx: AcceptCtx) -> Result<Incoming> {
  match ctx.deadline {
    Some(deadline) => match timeout(deadline, negotiate_conn(raw, &ctx)).await {
      Ok(res) => res,
      Err(_) => Err(Error::StartupTimeout),
    },
    None => negotiate_conn(raw, &ctx).await,
  }
}

/// Dispatches negotiation on the accepted address family.
async fn negotiate_conn(raw: RawConn, ctx: &AcceptCtx) -> Result<Incoming> {
  match raw {
    RawConn::Tcp(stream, peer) => negotiate_tcp(stream, peer, ctx).await,
    RawConn::Uds(stream) => negotiate_uds(stream, ctx).await,
  }
}

/// Runs PostgreSQL startup negotiation over a fresh TCP stream.
async fn negotiate_tcp(
  mut stream: TcpStream,
  peer: SocketAddr,
  ctx: &AcceptCtx,
) -> Result<Incoming> {
  // A direct-TLS client sends its ClientHello before any PostgreSQL packet.
  // Peeking leaves the first byte in the socket, so the TLS layer reads it as
  // part of the handshake and no adapter has to replay it.
  let (res, peek) = stream
    .driver()
    .sock_recv_peek(stream.driver_sock(), vec![0u8; 1])
    .await;
  res?;
  if peek.is_empty() {
    // The peer closed before sending any byte.
    return Err(Error::UnexpectedEof);
  }
  if peek.first() == Some(&TLS_HANDSHAKE_BYTE) {
    let Some(slot) = ctx.tls.as_ref().filter(|_| ctx.mode != TlsMode::Disabled) else {
      return Err(Error::TlsUnavailable);
    };
    return upgrade_and_read(stream, peer, slot, ctx).await;
  }

  let mut head = read_head(&mut stream).await?;
  let mut step = 0usize;
  loop {
    let (len, code) = split_head(head);
    match code {
      SSL_REQUEST_CODE if len == NEGOTIATION_LEN => {
        if let Some(slot) = ctx.tls.as_ref().filter(|_| ctx.mode != TlsMode::Disabled) {
          write_byte(&mut stream, TLS_ACCEPT).await?;
          return upgrade_and_read(stream, peer, slot, ctx).await;
        }
        write_byte(&mut stream, TLS_REJECT).await?;
      }
      GSSENC_REQUEST_CODE if len == NEGOTIATION_LEN => {
        write_byte(&mut stream, TLS_REJECT).await?;
      }
      _ => {
        // A `Require` listener has no plaintext startup path, but a
        // `CancelRequest` is not a session: PostgreSQL still routes it over
        // plaintext so a client can cancel a query before it upgrades.
        if ctx.mode == TlsMode::Require && code != CANCEL_REQUEST_CODE {
          return Err(Error::TlsRequired);
        }
        let max_startup = ctx
          .stream
          .max_frame
          .min(MAX_STARTUP_PACKET_LEN)
          .min(MAX_UNAUTH_FRAME_LEN);
        let kind = classify(&mut stream, head, max_startup).await?;
        return Ok(build(
          IoStream::Tcp(stream),
          head,
          kind,
          Some(peer),
          None,
          ctx,
        ));
      }
    }
    step += 1;
    if step >= MAX_NEGOTIATION_STEP {
      return Err(Error::NegotiationLimit);
    }
    head = read_head(&mut stream).await?;
  }
}

/// Upgrades `stream` to TLS via [`NetConn::upgrade_tls`] and reads the first PG packet.
async fn upgrade_and_read(
  stream: TcpStream,
  peer: SocketAddr,
  slot: &TlsAcceptorSlot,
  ctx: &AcceptCtx,
) -> Result<Incoming> {
  let mut conn = NetConn::new(Some(peer), IoStream::Tcp(stream), Rc::clone(&ctx.pool))
    .upgrade_tls(slot)
    .await?;
  let head = read_head(&mut conn.io).await?;
  let max_startup = ctx.stream.max_frame.min(MAX_STARTUP_PACKET_LEN);
  let kind = classify(&mut conn.io, head, max_startup).await?;
  let sni = conn.take_sni();
  Ok(build(conn.io, head, kind, Some(peer), sni, ctx))
}

/// Runs startup negotiation over a local socket.
///
/// A local socket never upgrades to TLS, but a client may still send
/// `SSLRequest`; the request is declined and the connection stays plaintext.
async fn negotiate_uds(mut stream: UnixStream, ctx: &AcceptCtx) -> Result<Incoming> {
  let mut head = read_head(&mut stream).await?;
  let mut step = 0usize;
  loop {
    let (len, code) = split_head(head);
    if (code == SSL_REQUEST_CODE || code == GSSENC_REQUEST_CODE) && len == NEGOTIATION_LEN {
      write_byte(&mut stream, TLS_REJECT).await?;
      step += 1;
      if step >= MAX_NEGOTIATION_STEP {
        return Err(Error::NegotiationLimit);
      }
      head = read_head(&mut stream).await?;
      continue;
    }
    let max_startup = ctx
      .stream
      .max_frame
      .min(MAX_STARTUP_PACKET_LEN)
      .min(MAX_UNAUTH_FRAME_LEN);
    let kind = classify(&mut stream, head, max_startup).await?;
    return Ok(build(IoStream::Uds(stream), head, kind, None, None, ctx));
  }
}

/// Wraps a negotiated transport into an incoming packet.
fn build(
  io: IoStream<PlatDriver>,
  head: [u8; STARTUP_HEAD_LEN],
  kind: StartupKind,
  peer: Option<SocketAddr>,
  sni: Option<Box<str>>,
  ctx: &AcceptCtx,
) -> Incoming {
  match kind {
    StartupKind::Cancel(req) => Incoming::Cancel(req),
    StartupKind::Startup => {
      let mut stream = PgStream::with_prelude(io, ctx.stream, Rc::clone(&ctx.pool), &head);
      // Password and SASL frames must stay inside the pre-auth cap until the
      // server has written `AuthenticationOk`.
      stream.limit_unauth();
      Incoming::Conn(Box::new(Conn::from_parts(peer, stream, sni)))
    }
  }
}

/// Classification of the first packet that is not a negotiation request.
enum StartupKind {
  /// A startup message opens a session.
  Startup,
  /// A cancel request names a running backend.
  Cancel(Box<CancelReq>),
}

/// Classifies the first packet and consumes its body when it is a cancel.
async fn classify<S: AsyncReadRent>(
  io: &mut S,
  head: [u8; STARTUP_HEAD_LEN],
  max_startup: usize,
) -> Result<StartupKind> {
  let (len, code) = split_head(head);
  if len < MIN_STARTUP_LEN {
    return Err(Error::StartupTooShort(len as usize));
  }
  if len as usize > max_startup {
    return Err(Error::FrameTooLarge(len as usize, max_startup));
  }
  match code {
    // Any minor version of major 3 is a startup message; the server clamps a
    // newer minor and answers with `NegotiateProtocolVersion`.
    code if code >> 16 == PROTOCOL_VERSION_3 as u32 >> 16 => Ok(StartupKind::Startup),
    CANCEL_REQUEST_CODE => {
      // A truncated or oversized cancel packet would otherwise block until the
      // startup deadline or force an unbounded allocation.
      if len < MIN_CANCEL_LEN {
        return Err(Error::StartupTooShort(len as usize));
      }
      if len > MAX_CANCEL_LEN {
        return Err(Error::FrameTooLarge(len as usize, MAX_CANCEL_LEN as usize));
      }
      let body_len = len as usize - STARTUP_HEAD_LEN;
      let (res, body) = io.read_exact(vec![0u8; body_len]).await;
      res?;
      let pid = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
      let req =
        CancelReq::new(pid, &body[CANCEL_PID_LEN..]).ok_or(Error::StartupTooShort(len as usize))?;
      Ok(StartupKind::Cancel(Box::new(req)))
    }
    code => Err(Error::UnsupportedProtocol(code)),
  }
}

/// Reads the fixed eight-byte prefix every startup packet begins with.
async fn read_head<S: AsyncReadRent>(io: &mut S) -> Result<[u8; STARTUP_HEAD_LEN]> {
  let (res, buf) = io.read_exact(vec![0u8; STARTUP_HEAD_LEN]).await;
  res?;
  buf.try_into().map_err(|_| Error::UnexpectedEof)
}

/// Writes one negotiation reply byte.
async fn write_byte<S: AsyncWriteRent>(io: &mut S, byte: u8) -> Result<()> {
  io.write_all(vec![byte]).await.0?;
  Ok(())
}
