//! Unified client dialer for TCP, Happy Eyeballs and local sockets.

use std::path::Path;

use anydb_net::IoStream;
use hio::{current_net_core, tcp::connect_host, uds::UnixStream};

use crate::{PgStream, StreamCfg, error::Result};

/// Destination of one client connection.
pub enum Endpoint<'a> {
  /// A numeric address or a host name dialed with Happy Eyeballs v2.
  Tcp {
    /// Host name or numeric address.
    host: &'a str,
    /// Destination port.
    port: u16,
  },
  /// A Unix domain socket path.
  Uds(&'a Path),
}

/// Dials any supported destination and wraps it in a frame channel.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn dial(endpoint: Endpoint<'_>, cfg: StreamCfg) -> Result<PgStream<IoStream>> {
  match endpoint {
    Endpoint::Tcp { host, port } => connect_tcp(host, port, cfg).await,
    Endpoint::Uds(path) => connect_uds(path, cfg).await,
  }
}

/// Dials a host name or numeric address on the current core.
///
/// A name is resolved for both address families and the answers are raced with
/// a per-address stagger, so a broken family or a dead address costs a fraction
/// of a round trip.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn connect_tcp(host: &str, port: u16, cfg: StreamCfg) -> Result<PgStream<IoStream>> {
  let stream = connect_host(host, port).await?;
  stream.set_nodelay(true)?;
  let pool = current_net_core().shared_pool();
  Ok(PgStream::with_pool(IoStream::Tcp(stream), cfg, pool))
}

/// Dials a Unix domain socket on the current core.
///
/// # Errors
///
/// Returns the connect failure.
pub async fn connect_uds(path: impl AsRef<Path>, cfg: StreamCfg) -> Result<PgStream<IoStream>> {
  let core = current_net_core();
  let stream = UnixStream::connect(core.clone(), path).await?;
  let pool = core.shared_pool();
  Ok(PgStream::with_pool(IoStream::Uds(stream), cfg, pool))
}
