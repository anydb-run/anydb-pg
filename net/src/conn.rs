//! Accepted connection with its negotiated transport.

use std::net::SocketAddr;

use hio::PlatDriver;
use hio_conn::IoStream;

use crate::{Frame, IdleState, PgStream, StartupPacket, error::Result};

/// An accepted connection with its negotiated transport and first packet.
pub struct Conn {
  /// Peer address; `None` for a local socket.
  pub peer: Option<SocketAddr>,
  /// Buffered frame channel over the negotiated transport.
  pub stream: PgStream<IoStream<PlatDriver>>,
  /// Client SNI hostname captured during TLS negotiation, if any.
  sni: Option<Box<str>>,
}

impl Conn {
  /// Builds a connection from a negotiated channel and captured SNI.
  pub fn from_parts(
    peer: Option<SocketAddr>,
    stream: PgStream<IoStream<PlatDriver>>,
    sni: Option<Box<str>>,
  ) -> Self {
    Self { peer, stream, sni }
  }

  /// Client SNI hostname captured during the TLS handshake, if any.
  #[inline]
  pub fn sni_host(&self) -> Option<&str> {
    self.sni.as_deref()
  }

  /// Takes ownership of the captured TLS SNI hostname, if any.
  #[inline]
  pub fn take_sni(&mut self) -> Option<Box<str>> {
    self.sni.take()
  }

  /// Waits until a read would make progress without consuming socket bytes.
  ///
  /// # Errors
  ///
  /// Forwards the readiness or idle-timeout failures of [`PgStream::wait_readable`].
  pub async fn wait_readable(&mut self) -> Result<()> {
    self.stream.wait_readable().await
  }

  /// Reads the startup packet whose first eight bytes are already buffered.
  ///
  /// # Errors
  ///
  /// Forwards the framing and transport failures of the channel.
  pub async fn read_startup(&mut self) -> Result<StartupPacket<'_>> {
    self.stream.read_startup().await
  }

  /// Lifts the pre-authentication frame cap.
  ///
  /// The server calls this after the password exchange; writing
  /// `AuthenticationOk` through [`Self::write_frame`] does the same.
  #[inline]
  pub fn mark_authenticated(&mut self) {
    self.stream.mark_authenticated();
  }

  /// Synchronously borrows one complete buffered frame without I/O or copying.
  pub fn try_read_buffered_frame(&mut self) -> Result<Option<Frame<'_>>> {
    self.stream.try_read_buffered_frame()
  }

  /// Advances reads until a complete frame is buffered without consuming it.
  pub async fn wait_buffered_frame(&mut self) -> Result<bool> {
    self.stream.wait_buffered_frame().await
  }

  /// Reads the next typed frame.
  ///
  /// # Errors
  ///
  /// Forwards the framing and transport failures of the channel.
  pub async fn read_frame(&mut self) -> Result<Option<Frame<'_>>> {
    self.stream.read_frame().await
  }

  /// Completes reading one typed frame after [`Self::wait_readable`] succeeded.
  ///
  /// # Errors
  ///
  /// Forwards the framing and transport failures of the channel.
  pub async fn read_frame_ready(&mut self) -> Result<Option<Frame<'_>>> {
    self.stream.read_frame_ready().await
  }

  /// Dehydrates this idle connection into its transport and TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`crate::Error::IdleWouldBlock`] while the channel still buffers bytes.
  pub fn into_idle(self) -> Result<IdleState> {
    self.stream.into_idle()
  }

  /// Rebuilds a connection from a dehydrated channel.
  pub fn from_idle(peer: Option<SocketAddr>, idle: IdleState) -> Self {
    Self::from_idle_prefixed(peer, idle, &[])
  }

  /// Rebuilds a connection from a dehydrated channel and treats `prefix` as
  /// already received, so bytes drained by a failed inline attempt are decoded
  /// before the next transport read.
  pub fn from_idle_prefixed(peer: Option<SocketAddr>, idle: IdleState, prefix: &[u8]) -> Self {
    Self {
      peer,
      stream: PgStream::from_idle_prefixed(idle, prefix),
      sni: None,
    }
  }

  /// Queues one frame, flushing at the batch threshold.
  ///
  /// # Errors
  ///
  /// Forwards the framing and transport failures of the channel.
  pub async fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    self.stream.write_frame(tag, body).await
  }

  /// Writes every queued frame.
  ///
  /// # Errors
  ///
  /// Forwards the transport failure of the flush.
  pub async fn flush(&mut self) -> Result<()> {
    self.stream.flush().await
  }

  /// Flushes queued frames and half-closes the transport.
  ///
  /// # Errors
  ///
  /// Forwards the flush and shutdown failures.
  pub async fn shutdown(&mut self) -> Result<()> {
    self.stream.shutdown().await
  }
}
