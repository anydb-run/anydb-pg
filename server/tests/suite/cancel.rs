//! Cancel-request routing for active and parked sessions.

use std::{io::ErrorKind, rc::Rc, time::Duration};

use anydb_net::{CancelHub, Shutdown};
use anydb_pg_proto::FeMessage;
use anydb_pg_server::{CancelCfg, Listener, Server};
use hio_exec::sleep;
use hio_sync::Notify;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  wire::{error_response, expect_command, expect_ready, expect_tag, expect_value},
};

use crate::support;

fn cancel_cfg() -> (CancelCfg, Shutdown, Listener) {
  let (hub, port_li) = CancelHub::new(1).expect("valid core count");
  let cancel = CancelCfg {
    hub,
    port: port_li.into_iter().next(),
    core: 0,
  };
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let listener = bind(&config, Some(&cancel)).expect("bind");
  (cancel, Shutdown::new(), listener)
}

#[hio::test]
async fn cancel_aborts_a_running_statement() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SLEEP 2000").await.expect("sleep query");
    sleep(Duration::from_millis(30)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");

    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SELECT 1").await.expect("select after cancel");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn wrong_cancel_secret_is_ignored() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SLEEP 150").await.expect("sleep query");
    Client::cancel(addr, info.pid, &[0u8; 4])
      .await
      .expect("wrong cancel");
    assert_eq!(expect_command(&mut client).await, "SELECT");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn protocol_3_2_uses_a_long_secret() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0002)
      .await
      .expect("login");
    assert_eq!(info.secret.len(), 16);
    client.query("SLEEP 2000").await.expect("sleep query");
    sleep(Duration::from_millis(30)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn cancel_keeps_a_parked_session() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    // Give the core loop time to park the connection.
    sleep(Duration::from_millis(40)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    // A parked session has no running statement, so the cancel neither closes
    // the connection nor reports a statement error; the next request is served
    // normally.
    client
      .query("SELECT 1")
      .await
      .expect("select after parked cancel");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn admission_limit_rejects_with_53300() {
  let config = cfg(true);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let auth = MockAuth::new().with_max_live(1);
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, auth, None, NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let first_ready = Rc::new(Notify::new());
  let second_wait = Rc::clone(&first_ready);
  let first_stop = stop.clone();
  let client_stop = stop.clone();
  let first = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    first_ready.notify_one();
    first_stop.wait().await;
  };
  let second = async move {
    second_wait.notified().await;
    let mut client = Client::dial(addr).await.expect("dial");
    let error = client.login(USER, PASSWORD, 0x0003_0000).await;
    let message = format!("{error:?}");
    assert!(message.contains("53300"), "expected 53300, got {message}");
    client_stop.trigger();
  };
  hio::join(server_task, hio::join(first, second)).await;
}

#[hio::test]
async fn cancel_during_a_partial_frame_keeps_the_connection() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    let mut raw = Vec::new();
    FeMessage::Query { query: "SELECT 1" }
      .encode(&mut raw)
      .expect("encode query");
    // Send only the head of the frame: the backend parks inside the frame
    // body read, so the cancel lands while that read is awaiting more bytes.
    let split = 6;
    client.write(&raw[..split]).await.expect("write head");
    sleep(Duration::from_millis(20)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    sleep(Duration::from_millis(20)).await;
    client.write(&raw[split..]).await.expect("write tail");
    // The statement-scoped cancel is disarmed, so the half-read frame must
    // still complete without poisoning the channel.
    let frame_li = client.until_ready().await.expect("response frames");
    assert!(
      frame_li.iter().any(|frame| frame.tag() == b'Z'),
      "the session must recover to ReadyForQuery"
    );
    client.query("SELECT 1").await.expect("select after cancel");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn terminate_during_a_partial_frame_closes_the_connection() {
  let (cancel, stop, listener) = cancel_cfg();
  let addr = listener.tcp_addr().expect("addr");
  let config = cfg(false);
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = support::repl::TerminateOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    // Run one statement so the mock observes the token an administrator
    // terminate aborts.
    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    let mut raw = Vec::new();
    FeMessage::Query { query: "SELECT 1" }
      .encode(&mut raw)
      .expect("encode query");
    client.write(&raw[..1]).await.expect("partial frame");
    sleep(Duration::from_millis(20)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("terminate request");
    match support::wire::frame_timeout(&mut client, Duration::from_secs(2)).await {
      Ok(frame) => assert_eq!(error_response(&frame).sqlstate.as_str(), "57P01"),
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
    }
    assert!(
      support::wire::frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .is_err(),
      "the terminated session must close"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
