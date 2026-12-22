//! Connection, stream and framing configuration.

use core::time::Duration;
use std::path::PathBuf;

use anydb_net::{CancelHub, TlsAcceptorSlot};
use hio::net::SockKeepAlive;
use hio_conn::TlsMode;

/// Bytes requested in one read when the buffer has no larger target.
pub const DEFAULT_READ_CHUNK: usize = 16 * 1024;
/// Pending write bytes that trigger an automatic flush.
pub const DEFAULT_FLUSH_THRESHOLD: usize = 64 * 1024;
/// Largest frame the channel accepts, including its tag and length field.
pub const DEFAULT_MAX_FRAME: usize = anydb_pg_proto::MAX_FRAME_LEN;
/// Deadline for one startup negotiation, which includes the TLS handshake.
pub const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// A typed frame header: one tag byte plus the four-byte length field.
pub const FRAME_HEADER_LEN: usize = 5;
/// Width of a frame or startup length field.
pub const LEN_FIELD_LEN: usize = 4;
/// Bytes of a startup packet prefix: its length field and protocol code.
pub const STARTUP_HEAD_LEN: usize = 8;
/// Smallest value a frame length field may carry; it covers itself.
pub const MIN_FRAME_LEN: u32 = LEN_FIELD_LEN as u32;
/// Smallest startup packet length; it covers the length field and the code.
pub const MIN_STARTUP_LEN: u32 = STARTUP_HEAD_LEN as u32;
/// Directory PostgreSQL clients probe for local sockets.
pub const DEFAULT_UDS_DIR: &str = "/tmp";

/// Tuning of one frame channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamCfg {
  /// Bytes requested per read when no larger target is known.
  pub read_chunk: usize,
  /// Pending write bytes that trigger an automatic flush.
  pub flush_threshold: usize,
  /// Largest frame or startup packet accepted.
  pub max_frame: usize,
  /// Per-frame read deadline; `None` waits forever.
  pub idle_timeout: Option<Duration>,
}

impl Default for StreamCfg {
  fn default() -> Self {
    Self {
      read_chunk: DEFAULT_READ_CHUNK,
      flush_threshold: DEFAULT_FLUSH_THRESHOLD,
      max_frame: DEFAULT_MAX_FRAME,
      idle_timeout: None,
    }
  }
}

impl StreamCfg {
  /// Normalizes zero fields to the smallest value that still makes progress.
  #[must_use]
  pub const fn normalized(self) -> Self {
    Self {
      read_chunk: if self.read_chunk == 0 {
        1
      } else {
        self.read_chunk
      },
      flush_threshold: if self.flush_threshold == 0 {
        1
      } else {
        self.flush_threshold
      },
      max_frame: if self.max_frame < FRAME_HEADER_LEN {
        FRAME_HEADER_LEN
      } else {
        self.max_frame
      },
      idle_timeout: self.idle_timeout,
    }
  }
}

/// Listener and session tuning.
#[derive(Clone)]
pub struct NetCfg {
  /// Frame channel tuning shared by every accepted connection.
  pub stream: StreamCfg,
  /// Server TLS configuration; `None` declines every `SSLRequest`.
  pub tls: Option<TlsAcceptorSlot>,
  /// Transport security policy.
  pub tls_mode: TlsMode,
  /// Cross-core cancel router; `None` drops cancel requests.
  pub cancel: Option<CancelHub>,
  /// Deadline for the first packet and a TLS handshake; `None` waits forever.
  pub startup_timeout: Option<Duration>,
  /// Disable Nagle's algorithm on accepted TCP streams.
  pub nodelay: bool,
  /// `TCP_DEFER_ACCEPT` timeout of the listening socket, in seconds.
  pub tcp_defer_accept: Option<u32>,
  /// Keep-alive probe schedule applied to accepted TCP streams.
  pub keep_alive: Option<SockKeepAlive>,
  /// `TCP_USER_TIMEOUT` bounding an unacknowledged write, per connection.
  pub tcp_user_timeout: Option<Duration>,
}

impl Default for NetCfg {
  fn default() -> Self {
    Self {
      stream: StreamCfg::default(),
      tls: None,
      tls_mode: TlsMode::Allow,
      cancel: None,
      startup_timeout: Some(DEFAULT_STARTUP_TIMEOUT),
      nodelay: true,
      tcp_defer_accept: None,
      keep_alive: None,
      tcp_user_timeout: None,
    }
  }
}

impl NetCfg {
  /// Policy actually enforced by this configuration.
  #[must_use]
  pub const fn effective_tls_mode(&self) -> TlsMode {
    match (self.tls_mode, self.tls.is_some()) {
      (TlsMode::Allow, false) => TlsMode::Disabled,
      (mode, _) => mode,
    }
  }
}

/// Default local socket path of a PostgreSQL server on `port`.
#[must_use]
pub fn uds_path(port: u16) -> PathBuf {
  PathBuf::from(format!("{DEFAULT_UDS_DIR}/.s.PGSQL.{port}"))
}
