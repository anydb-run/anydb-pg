//! Listener helpers and loopback single-connection serving.

use std::{io, net::Ipv4Addr};

use anydb_pg_net::NetCfg;
use anydb_pg_server::{CancelCfg, Incoming, Listener, Server, ServerCfg};
use hio::current_net_core;
use hio_conn::TlsMode;
use hio_sync::AbortSource;

use super::{
  ORG,
  auth::MockAuth,
  hook::NoHook,
  repl::{MockOpen, MockRepl},
  session::MockSession,
};

/// Builds the default unauthenticated-free server configuration.
pub fn cfg(idle_park: bool) -> ServerCfg {
  ServerCfg {
    // A wire pid always names a real compute node, so tests pin one.
    node_id: 1,
    tls_mode: TlsMode::Allow,
    default_org: Some(ORG.into()),
    idle_park,
    ..ServerCfg::default()
  }
}

/// Binds one loopback listener with the prepared server configuration.
pub fn bind(cfg: &ServerCfg, cancel: Option<&CancelCfg>) -> io::Result<Listener> {
  let net = NetCfg {
    cancel: cancel.map(|cfg| cfg.hub.clone()),
    ..NetCfg::default()
  };
  Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    cfg.listener_cfg(net),
  )
  .map_err(|err| io::Error::other(err.to_string()))
}

/// Accepts one connection and serves it on the current core.
///
/// # Panics
///
/// Panics when the listener or session fails; tests use it where a failure is
/// already the assertion.
pub async fn serve_one(
  listener: &Listener,
  mut server: Server<MockSession, MockRepl, MockAuth, NoHook>,
  sni: Option<&str>,
) {
  let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
    panic!("expected a startup connection");
  };
  let mut open = MockOpen;
  let abort = AbortSource::new();
  server
    .serve_conn(*conn, sni, &abort.token(), &mut open)
    .await
    .expect("serve connection");
}
