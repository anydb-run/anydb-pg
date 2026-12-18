//! Startup connections rejected by the drain latch receive `57P03`.

use core::time::Duration;

use anydb_net::Shutdown;
use anydb_pg_server::Server;
use hio::time::sleep;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::{MockOpen, MockRepl},
  session::MockSession,
};

use crate::support;

#[hio::test]
async fn startup_during_drain_receives_cannot_connect_now() {
  let mut config = cfg(false);
  // A zero grace period lets the core finish the drain as soon as the handshake
  // task reports its rejection.
  config.shutdown_grace = Duration::ZERO;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server =
    Server::<MockSession, MockRepl, MockAuth, NoHook>::new(config, MockAuth::new(), None, NoHook)
      .expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    // Let the core accept the transport and start waiting for the startup
    // packet, so the drain latch lands inside the startup window.
    sleep(Duration::from_millis(50)).await;
    stop.trigger();
    // The startup packet arrives after the drain latch, inside the grace
    // window, so it must receive a retryable `57P03` diagnostic.
    let err = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect_err("a draining core must reject the startup");
    let message = err.to_string();
    assert!(message.contains("57P03"), "expected 57P03, got: {message}");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
