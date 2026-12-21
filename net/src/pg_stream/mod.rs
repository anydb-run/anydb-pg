//! Zero-buffer PostgreSQL frame channel over the shared framed transport.
//!
//! PostgreSQL framing is one thin [`FrameCodec`] on top of
//! [`anydb_net::FramedStream`]: a tagged frame carries one type byte and a
//! four-byte big-endian length. The startup negotiation reuses the same pooled
//! read buffer through the generic length-prefixed reader, so this crate keeps
//! no private receive or write buffer.
//!
//! The only PostgreSQL-specific state is the pre-authentication frame ceiling:
//! a peer that has not authenticated may not make the server buffer a frame
//! larger than [`MAX_UNAUTH_FRAME_LEN`]. The wrapper lowers the shared channel
//! ceiling and raises it again when `AuthenticationOk` is queued.

use anydb_net::Error as AnydbNetError;
mod out;

use core::{fmt, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::IdleTls;
use anydb_net::{
  FrameCfg, FrameCodec, FrameHead, FramedStream, IdleFramed, IoStream, ManagedFrameRead, RecvBuf,
};
use anydb_pg_proto::{MAX_STARTUP_PACKET_LEN, MAX_UNAUTH_FRAME_LEN, ProtoError, SSL_REQUEST_CODE};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRentVec, BufPool},
  current_net_core,
  net::AsyncReadable,
  tcp::TcpStream,
};

use crate::{
  cfg::{FRAME_HEADER_LEN, LEN_FIELD_LEN, MIN_STARTUP_LEN, StreamCfg},
  error::{Error, Result},
  proto::{TLS_ACCEPT, TLS_REJECT},
};

/// Backend tag shared by every authentication request.
pub(crate) const AUTH_TAG: u8 = b'R';

/// Wire layout of one PostgreSQL tagged frame.
///
/// The header is one type byte and a four-byte big-endian length that covers
/// itself and the body but not the type byte, so the total frame size is the
/// length field plus one.
pub struct PgCodec;

impl FrameCodec for PgCodec {
  const HEAD_LEN: usize = FRAME_HEADER_LEN;

  fn parse(head: &[u8], max_frame: usize) -> anydb_net::Result<FrameHead> {
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if len < LEN_FIELD_LEN {
      return Err(AnydbNetError::FrameLength {
        len,
        min: LEN_FIELD_LEN,
      });
    }
    let total = len + 1;
    if total > max_frame {
      return Err(AnydbNetError::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[0],
      total,
      body_at: FRAME_HEADER_LEN,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; anydb_net::FRAME_HEAD_MAX]) {
    head[0] = tag;
    head[1..FRAME_HEADER_LEN].copy_from_slice(&((body_len + LEN_FIELD_LEN) as u32).to_be_bytes());
  }
}

/// One typed frame borrowed from the channel's read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<'a> {
  /// Message type byte.
  pub tag: u8,
  /// Payload after the length field; the length field is not included.
  pub body: &'a [u8],
}

/// One untyped startup packet borrowed from the channel's read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupPacket<'a> {
  /// Protocol code or request code that follows the length field.
  pub code: u32,
  /// Packet payload after the code; key/value pairs for a startup message.
  pub body: &'a [u8],
}

/// A dehydrated idle channel.
///
/// The stream, its optional userspace TLS state and its tuning are everything
/// [`PgStream::from_idle`] needs to rebuild the channel.
pub struct IdleState {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Channel tuning.
  pub cfg: StreamCfg,
  /// Per-core pool the rebuilt channel leases from.
  pub pool: Rc<BufPool>,
}

/// Buffered frame reader and batched frame writer over one transport.
pub struct PgStream<S> {
  /// Shared framed channel.
  inner: FramedStream<S, PgCodec>,
  /// Channel tuning as configured, before an authentication ceiling.
  base: StreamCfg,
  /// Set while inbound frames are still limited to [`MAX_UNAUTH_FRAME_LEN`].
  unauth: bool,
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead> PgStream<S> {
  /// Builds a channel over the current core's shared pool.
  #[inline]
  pub fn new(io: S, cfg: StreamCfg) -> Self {
    Self::with_pool(io, cfg, current_net_core().shared_pool())
  }

  /// Builds a channel over an explicit per-core pool.
  ///
  /// The receive buffer is allocated on the first read, so a rehydrated idle
  /// channel holds no user-space buffer until it actually reads.
  pub fn with_pool(io: S, cfg: StreamCfg, pool: Rc<BufPool>) -> Self {
    let base = cfg.normalized();
    Self {
      inner: FramedStream::with_pool(io, base.into(), pool),
      base,
      unauth: false,
    }
  }

  /// Builds a channel that treats `prelude` as already received.
  pub fn with_prelude(io: S, cfg: StreamCfg, pool: Rc<BufPool>, prelude: &[u8]) -> Self {
    let base = cfg.normalized();
    Self {
      inner: FramedStream::with_prelude(io, base.into(), pool, prelude),
      base,
      unauth: false,
    }
  }

  /// Restricts inbound frames to [`MAX_UNAUTH_FRAME_LEN`] until the channel
  /// writes `AuthenticationOk` or the session calls [`Self::mark_authenticated`].
  ///
  /// A listener calls this on every accepted session, so the password and SASL
  /// exchange cannot make the server buffer a frame larger than 16 KiB.
  #[inline]
  pub fn limit_unauth(&mut self) {
    self.unauth = true;
    self
      .inner
      .set_max_frame(self.base.max_frame.min(MAX_UNAUTH_FRAME_LEN));
  }

  /// Lifts the pre-authentication frame cap.
  ///
  /// The server marks the session once the password exchange succeeded; a
  /// channel that writes `AuthenticationOk` does the same automatically.
  #[inline]
  pub fn mark_authenticated(&mut self) {
    self.unauth = false;
    self.inner.set_max_frame(self.base.max_frame);
  }

  /// Per-frame byte limit of the current authentication stage.
  #[inline]
  fn frame_limit(&self) -> usize {
    self.inner.cfg().max_frame
  }

  /// Borrows the underlying transport.
  #[inline]
  pub const fn io(&self) -> &S {
    self.inner.io()
  }

  /// Mutably borrows the underlying transport.
  #[inline]
  pub fn io_mut(&mut self) -> &mut S {
    self.inner.io_mut()
  }

  /// Consumes the channel and returns the transport.
  #[inline]
  pub fn into_inner(self) -> S {
    self.inner.into_inner()
  }

  /// Per-core pool the buffers are leased from.
  #[inline]
  pub fn pool(&self) -> &Rc<BufPool> {
    self.inner.pool()
  }

  /// Bytes queued for the next flush across both segments.
  #[inline]
  pub fn pending_out(&self) -> usize {
    self.inner.pending_out()
  }

  /// Whether unread input sits in the staging block, unconsumed managed
  /// window, or a non-managed transport buffer (such as decrypted TLS bytes).
  #[inline]
  pub fn has_buffered_input(&self) -> bool
  where
    S: AsyncReadable,
  {
    self.inner.has_buffered_input()
  }

  /// Write segments currently queued for the next flush.
  ///
  /// A value of two means the next flush takes the vectored path.
  #[inline]
  pub fn write_segment_cnt(&self) -> usize {
    self.inner.write_segment_cnt()
  }

  /// Channel tuning actually configured.
  #[inline]
  pub const fn cfg(&self) -> StreamCfg {
    self.base
  }

  /// Channel tuning used by the direct-encode path.
  #[inline]
  pub(crate) const fn base(&self) -> StreamCfg {
    self.base
  }

  /// Lends the pending tail write segment to a protocol encoder.
  pub(crate) fn tail_mut<R>(
    &mut self,
    need: usize,
    encode: impl FnOnce(&mut RecvBuf) -> R,
  ) -> Result<R> {
    self.inner.with_tail(need, encode).map_err(map_err)
  }

  /// Replaces the per-frame read deadline.
  #[inline]
  pub fn set_idle_timeout(&mut self, idle_timeout: Option<Duration>) {
    self.base.idle_timeout = idle_timeout;
    self.inner.set_idle_timeout(idle_timeout);
  }

  /// Bytes buffered but not yet consumed as frames.
  #[inline]
  pub fn buffered_in(&self) -> usize {
    self.inner.buffered_in()
  }

  /// Whether a cancelled transfer left this channel desynchronized.
  #[inline]
  pub fn is_poisoned(&self) -> bool {
    self.inner.is_poisoned()
  }

  /// Reads the next untyped startup packet.
  ///
  /// # Errors
  ///
  /// Returns [`Error::StartupTooShort`] for a length below eight,
  /// [`Error::FrameTooLarge`] above the configured ceiling,
  /// [`Error::UnexpectedEof`] when the peer closes inside the packet,
  /// [`Error::Cancelled`] after a prior transfer was cancelled, and any
  /// transport failure.
  pub async fn read_startup(&mut self) -> Result<StartupPacket<'_>> {
    let max_total = self.frame_limit().min(MAX_STARTUP_PACKET_LEN);
    let packet = self
      .inner
      .read_len_packet(MIN_STARTUP_LEN as usize, max_total)
      .await
      .map_err(map_startup_err)?;
    Ok(StartupPacket {
      code: packet.code,
      body: packet.body,
    })
  }

  /// Whether the underlying transport exposes a managed zero-copy receive window.
  #[inline]
  pub fn supports_managed_read(&self) -> bool {
    self.inner.supports_managed_read()
  }

  /// First unread byte in either the staging block or the managed window.
  #[inline]
  pub fn peek_buffered_tag(&self) -> Option<u8> {
    self.inner.peek_buffered_tag()
  }

  /// Whether at least one complete frame sits in the staging block or managed window.
  #[inline]
  pub fn has_complete_buffered_frame(&self) -> Result<bool> {
    self.inner.has_complete_buffered_frame().map_err(map_err)
  }

  /// Synchronously borrows one complete buffered frame without I/O or copying.
  pub fn try_read_buffered_frame(&mut self) -> Result<Option<Frame<'_>>> {
    self
      .inner
      .try_read_buffered_frame()
      .map(|frame| {
        frame.map(|frame| Frame {
          tag: frame.tag,
          body: frame.body,
        })
      })
      .map_err(map_err)
  }

  /// Advances reads until a complete frame is buffered without consuming it.
  pub async fn wait_buffered_frame(&mut self) -> Result<bool> {
    self.inner.wait_buffered_frame().await.map_err(map_err)
  }

  /// Reads the next typed frame, or `None` on a clean end of stream.
  ///
  /// The configured idle deadline wraps only the readiness wait. Once the
  /// socket is readable the frame body is read without a cancellable timeout,
  /// so a slow peer cannot poison the channel.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameLength`] for a length that cannot hold its own
  /// field, [`Error::FrameTooLarge`] above the configured ceiling,
  /// [`Error::UnexpectedEof`] when the peer closes inside a frame,
  /// [`Error::IdleTimeout`] when a configured deadline elapses,
  /// [`Error::Cancelled`] after a prior transfer was cancelled, and any
  /// transport failure.
  pub async fn read_frame(&mut self) -> Result<Option<Frame<'_>>>
  where
    S: AsyncReadable,
  {
    self
      .inner
      .read_frame()
      .await
      .map(|frame| {
        frame.map(|frame| Frame {
          tag: frame.tag,
          body: frame.body,
        })
      })
      .map_err(map_err)
  }

  /// Completes reading one frame assuming bytes are buffered or the socket is readable.
  ///
  /// Intended for callers that raced [`Self::wait_readable`] inside a `select`
  /// and now must complete the frame read without cancelling an in-flight read.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a prior cancelled transfer and any
  /// framing or transport failure of [`Self::read_frame`].
  pub async fn read_frame_ready(&mut self) -> Result<Option<Frame<'_>>> {
    self
      .inner
      .read_frame_ready()
      .await
      .map(|frame| {
        frame.map(|frame| Frame {
          tag: frame.tag,
          body: frame.body,
        })
      })
      .map_err(map_err)
  }

  /// Queues one frame without flushing.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    if self.unauth && tag == AUTH_TAG && body == [0, 0, 0, 0] {
      // Every authentication request uses tag `R`; only `AuthenticationOk`
      // carries the four-byte code zero. That message ends the password
      // exchange, so the pre-auth frame cap no longer applies.
      self.mark_authenticated();
    }
    self.inner.push_frame(tag, body).map_err(map_err)
  }

  /// Queues one frame and flushes when the batch crosses the threshold.
  ///
  /// # Errors
  ///
  /// Returns a framing failure from [`Self::push_frame`] or the transport
  /// failure of the flush.
  pub async fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    self.push_frame(tag, body)?;
    if self.pending_out() >= self.base.flush_threshold {
      self.flush().await?;
    }
    Ok(())
  }

  /// Queues raw bytes, such as a startup packet, and flushes them.
  ///
  /// The bytes still travel through the pooled write buffer and the poisoning
  /// guard, so they cannot be interleaved with queued frames.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a cancelled transfer or the transport
  /// failure of the flush.
  pub async fn write_raw(&mut self, raw: &[u8]) -> Result<()> {
    self.inner.write_raw(raw).await.map_err(map_err)
  }

  /// Writes every queued frame to the transport.
  ///
  /// A batch that overflowed the first segment drains both segments through
  /// one vectored submission; a single-segment batch keeps the plain write. A
  /// successful flush returns the pooled blocks to the pool immediately.
  ///
  /// # Errors
  ///
  /// Returns the transport failure; queued bytes are dropped because a failed
  /// flush leaves the connection unusable. Cancelling this future also poisons
  /// the channel, because a partial write may have reached the peer.
  pub async fn flush(&mut self) -> Result<()> {
    self.inner.flush().await.map_err(map_err)
  }

  /// Flushes queued frames and half-closes the transport.
  ///
  /// # Errors
  ///
  /// Returns the flush failure or the shutdown failure.
  pub async fn shutdown(&mut self) -> Result<()> {
    self.inner.shutdown().await.map_err(map_err)
  }

  /// Sends a PostgreSQL `SSLRequest` and reports whether the server accepted.
  ///
  /// Must be the first exchange of a client connection: the raw write bypasses
  /// the frame buffer, and the single reply byte is read directly.
  ///
  /// # Errors
  ///
  /// Returns the transport failure of the request or the reply.
  pub async fn request_ssl(&mut self) -> Result<bool> {
    let mut req = [0u8; LEN_FIELD_LEN * 2];
    let req_len = req.len() as u32;
    req[..LEN_FIELD_LEN].copy_from_slice(&req_len.to_be_bytes());
    req[LEN_FIELD_LEN..].copy_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
    // The request goes through the pooled write buffer so the first exchange
    // does not allocate a throwaway vector.
    self.write_raw(&req).await?;
    let reply = self.inner.read_slice(1).await.map_err(map_err)?[0];
    match reply {
      TLS_ACCEPT => Ok(true),
      TLS_REJECT => Ok(false),
      _ => Err(Error::Proto(ProtoError::BadValue("SSL reply"))),
    }
  }

  /// Waits until a read would make progress without consuming a byte.
  ///
  /// The configured idle deadline wraps only this readiness wait, so a timeout
  /// never cancels an in-flight `io.read` that already owns the buffer.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a prior cancelled transfer,
  /// [`Error::IdleTimeout`] when a configured deadline elapses, and any
  /// transport readiness failure.
  pub async fn wait_readable(&mut self) -> Result<()>
  where
    S: AsyncReadable,
  {
    self.inner.wait_readable().await.map_err(map_err)
  }
}

impl PgStream<IoStream> {
  /// Dehydrates an idle channel into its transport and TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when receive or send bytes are still
  /// buffered, [`Error::NotTcp`] for a local socket, and
  /// [`Error::IdleWouldBlock`] when a cancelled transfer poisoned the channel.
  pub fn into_idle(self) -> Result<IdleState> {
    let idle = self.inner.into_idle().map_err(map_err)?;
    Ok(IdleState {
      io: idle.io,
      tls: idle.tls,
      cfg: idle.cfg.into(),
      pool: idle.pool,
    })
  }

  /// Rebuilds an active channel from a dehydrated one.
  pub fn from_idle(idle: IdleState) -> Self {
    Self::from_idle_prefixed(idle, &[])
  }

  /// Rebuilds an active channel and treats `prefix` as already received.
  ///
  /// An inline idle attempt that fell back to unpark hands the bytes it drained
  /// back here, so the resumed session decodes the complete request before the
  /// next transport read.
  pub fn from_idle_prefixed(idle: IdleState, prefix: &[u8]) -> Self {
    let base = idle.cfg;
    Self {
      inner: FramedStream::from_idle_prefixed(
        IdleFramed {
          io: idle.io,
          tls: idle.tls,
          pool: idle.pool,
          cfg: base.into(),
        },
        prefix,
      ),
      base,
      unauth: false,
    }
  }
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead> fmt::Debug for PgStream<S> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgStream")
      .field("buffered_in", &self.buffered_in())
      .field("pending_out", &self.pending_out())
      .field("cfg", &self.base)
      .finish_non_exhaustive()
  }
}

impl From<StreamCfg> for FrameCfg {
  #[inline]
  fn from(cfg: StreamCfg) -> Self {
    Self {
      read_chunk: cfg.read_chunk,
      flush_threshold: cfg.flush_threshold,
      max_frame: cfg.max_frame,
      idle_timeout: cfg.idle_timeout,
    }
  }
}

impl From<FrameCfg> for StreamCfg {
  #[inline]
  fn from(cfg: FrameCfg) -> Self {
    Self {
      read_chunk: cfg.read_chunk,
      flush_threshold: cfg.flush_threshold,
      max_frame: cfg.max_frame,
      idle_timeout: cfg.idle_timeout,
    }
  }
}

/// Maps a shared channel failure into the PostgreSQL transport vocabulary.
fn map_err(err: anydb_net::Error) -> Error {
  match err {
    AnydbNetError::FrameLength { len, min } => Error::FrameLength(
      u32::try_from(len).unwrap_or(u32::MAX),
      u32::try_from(min).unwrap_or(0),
    ),
    AnydbNetError::FrameTooLarge { len, limit } => Error::FrameTooLarge(len, limit),
    AnydbNetError::UnexpectedEof => Error::UnexpectedEof,
    AnydbNetError::IdleTimeout => Error::IdleTimeout,
    AnydbNetError::Cancelled => Error::Cancelled,
    AnydbNetError::IdleWouldBlock => Error::IdleWouldBlock,
    other => Error::from(other),
  }
}

/// Maps a shared channel failure of the untyped startup exchange.
fn map_startup_err(err: anydb_net::Error) -> Error {
  match err {
    AnydbNetError::FrameLength { len, .. } => Error::StartupTooShort(len),
    other => map_err(other),
  }
}
