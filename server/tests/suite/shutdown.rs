//! Graceful shutdown: parked `FATAL 57P01` and a grace-bounded abort.

use core::cell::RefCell;
use std::{rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_pg_server::Server;
use hio::time::sleep;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::{MockOpen, ProbeOpen},
  session::Probe,
  wire::{assert_sqlstate, frame_timeout},
};

use crate::support;

#[hio::test]
async fn shutdown_sends_fatal_to_a_parked_connection() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  config.shutdown_grace = Duration::from_millis(200);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let stat = server.stat();
  let server_task = async move {
    let open = MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    // Let the session reach `ReadyForQuery('I')` and park in the idle set.
    sleep(Duration::from_millis(50)).await;
    client_stop.trigger();

    let fatal = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("fatal frame");
    assert_sqlstate(&fatal, "57P01");

    // The server half-closes after the diagnostic.
    assert!(
      frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .is_err(),
      "the parked connection must close after FATAL"
    );
  };
  hio::join(server_task, client).await;
  assert_eq!(stat.idle(), 0, "every parked connection was drained");
  assert_eq!(stat.active(), 0, "no active session survived shutdown");
}

#[hio::test]
async fn shutdown_aborts_an_active_session_after_the_grace() {
  let mut config = cfg(false);
  config.shutdown_grace = Duration::from_millis(50);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let open = MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SLEEPABORT 5000").await.expect("send");
    sleep(Duration::from_millis(30)).await;
    client_stop.trigger();

    // A session that outlived the shutdown grace is terminated with the same
    // administrator diagnostic a parked connection receives.
    let error = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("abort error");
    assert_sqlstate(&error, "57P01");

    // After the FATAL the socket closes without a trailing ReadyForQuery.
    assert!(
      frame_timeout(&mut client, Duration::from_secs(4))
        .await
        .is_err(),
      "the active session must close after the abort"
    );
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn shutdown_wakes_a_session_blocked_on_the_next_frame() {
  let mut config = cfg(false);
  config.shutdown_grace = Duration::from_millis(20);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open_probe = Rc::clone(&probe);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let open = ProbeOpen { probe: open_probe };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    // The session stays in `read_frame` because this server never parks.
    sleep(Duration::from_millis(40)).await;
    client_stop.trigger();
    // The blocked read carries the same administrator diagnostic a parked
    // connection and a batch statement receive.
    let fatal = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("fatal frame");
    assert_sqlstate(&fatal, "57P01");
    // After the FATAL the socket closes without a trailing ReadyForQuery.
    assert!(
      frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .is_err(),
      "the blocked session must close after FATAL"
    );
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert!(probe.rollback_cnt >= 1, "the abort must roll back");
}
