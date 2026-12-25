//! The five PostgreSQL session timeouts, resolved without a global cap.

use core::cell::RefCell;
use std::{io::ErrorKind, rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_pg_proto::FeMessage;
use anydb_pg_server::Server;
use hio_exec::sleep;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  repl::ProbeOpen,
  session::Probe,
  wire::{error_response, expect_command, expect_ready, expect_tag, expect_value},
};

use crate::support;

#[hio::test]
async fn statement_timeout_cancels_only_the_statement() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET statement_timeout = 50")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A statement timeout leaves the session usable.
    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn lock_timeout_does_not_abort_a_non_lock_statement() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    // `lock_timeout` only counts while a lock wait is in progress; a long
    // statement that never waits must run to completion.
    client
      .query("SET lock_timeout = 40")
      .await
      .expect("set lock");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SLEEP 200").await.expect("sleep");
    assert_eq!(expect_command(&mut client).await, "SELECT");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn transaction_timeout_is_fatal_25p04() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET transaction_timeout = 50")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    let response = error_response(&error);
    assert_eq!(response.sqlstate.as_str(), "25P04");
    assert_eq!(response.severity.as_str(), "FATAL");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn idle_in_transaction_timeout_is_fatal_25p03() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET idle_in_transaction_session_timeout = 50")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    let error = expect_tag(&mut client, b'E').await;
    let response = error_response(&error);
    assert_eq!(response.sqlstate.as_str(), "25P03");
    assert_eq!(response.severity.as_str(), "FATAL");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn org_ceiling_survives_a_zero_session_value() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let auth = MockAuth::new().with_statement_ceiling(40);
  let server = Server::new(config.clone(), auth, None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    // Zero means "this layer did not set a value"; the org ceiling still
    // applies, so there is no global hard cap but also no way around it.
    client
      .query("SET statement_timeout = 0")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SET statement_timeout = 999999999")
      .await
      .expect("set large");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn idle_session_timeout_is_fatal_57p05() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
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
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET idle_session_timeout = 100")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A partial frame makes the pending read un-cancellable without poisoning
    // the channel, so the deadline may close the socket after the diagnostic or
    // before it; both outcomes end the connection.
    match support::wire::frame_timeout(&mut client, Duration::from_secs(5)).await {
      Ok(frame) => {
        let response = error_response(&frame);
        assert_eq!(response.sqlstate.as_str(), "57P05");
        assert_eq!(response.severity.as_str(), "FATAL");
      }
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
    }
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn extended_protocol_set_updates_the_budget() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::parse_frame(
      "set_timeout",
      "SET statement_timeout = 50",
      &[],
    ));
    batch.extend_from_slice(&support::wire::bind_frame("p", "set_timeout"));
    batch.extend_from_slice(&support::wire::execute_frame("p", 0));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("set batch");
    let frame_li = client.until_ready().await.expect("set batch");
    assert_eq!(frame_li[0].tag(), b'1');
    assert_eq!(frame_li[1].tag(), b'2');

    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn idle_in_transaction_timeout_aborts_a_partial_frame() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let probe = Rc::new(RefCell::new(Probe::default()));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let probe_open = Rc::clone(&probe);
  let server_task = async move {
    let open = ProbeOpen { probe: probe_open };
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
    client
      .query("SET idle_in_transaction_session_timeout = 50")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    // Send only a frame tag and stall: the idle-in-transaction deadline must
    // still close the connection and roll the block back.
    let mut raw = Vec::new();
    FeMessage::Query { query: "SELECT 1" }
      .encode(&mut raw)
      .expect("encode query");
    client.write(&raw[..1]).await.expect("partial frame");
    match support::wire::frame_timeout(&mut client, Duration::from_secs(2)).await {
      Ok(frame) => {
        let response = error_response(&frame);
        assert_eq!(response.sqlstate.as_str(), "25P03");
        assert_eq!(response.severity.as_str(), "FATAL");
      }
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
    }
    assert!(
      support::wire::frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .is_err(),
      "the stalled connection must close"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert!(
    probe.borrow().rollback_cnt >= 1,
    "the timeout must roll back the transaction"
  );
}

#[hio::test]
async fn statement_timeout_aborts_before_rollback_and_rearm() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let probe = Rc::new(RefCell::new(Probe::default()));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_probe = Rc::clone(&probe);
  let server_task = async move {
    let open = ProbeOpen {
      probe: server_probe,
    };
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
    client
      .query("SET statement_timeout = 50")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');
    // The rollback already ran, so the probe sees the aborted token.
    assert!(
      probe.borrow().abort_before_rollback,
      "the cancel token must be aborted before rollback"
    );

    // A non-fatal timeout re-arms the registration: a second statement times
    // out on its own deadline instead of returning an immediate user cancel.
    client.query("SLEEP 400").await.expect("second sleep");
    let error = expect_tag(&mut client, b'E').await;
    let response = error_response(&error);
    assert_eq!(response.sqlstate.as_str(), "57014");
    assert_eq!(
      response.message,
      "canceling statement due to statement timeout"
    );
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn disconnect_aborts_before_rollback() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let probe = Rc::new(RefCell::new(Probe::default()));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_probe = Rc::clone(&probe);
  let server_task = async move {
    let open = ProbeOpen {
      probe: server_probe,
    };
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
    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Closing the socket drives `finish_closed`, which must abort the active
    // token before rolling back.
    drop(client);
    sleep(Duration::from_millis(100)).await;
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert!(probe.rollback_cnt > 0, "the session must roll back");
  assert!(
    probe.abort_before_rollback,
    "the cancel token must be aborted before rollback"
  );
}

#[hio::test]
async fn transaction_timeout_beats_larger_statement_timeout() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET statement_timeout = 2000")
      .await
      .expect("set stmt");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SET transaction_timeout = 40")
      .await
      .expect("set txn");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    client.query("SLEEP 400").await.expect("sleep");
    let error = expect_tag(&mut client, b'E').await;
    let response = error_response(&error);
    assert_eq!(response.sqlstate.as_str(), "25P04");
    assert_eq!(response.severity.as_str(), "FATAL");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn cancel_beats_statement_timeout_and_leaves_session_usable() {
  let (hub, port_li) = anydb_net::CancelHub::new(1).expect("hub");
  let cancel = anydb_pg_server::CancelCfg {
    hub,
    port: port_li.into_iter().next(),
    core: 0,
  };
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let listener = bind(&config, Some(&cancel)).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    server
      .run(listener, server_stop, support::repl::MockOpen)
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
    client
      .query("SET statement_timeout = 120")
      .await
      .expect("set stmt");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SLEEP 1000").await.expect("sleep");
    sleep(Duration::from_millis(15)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel");

    let error = expect_tag(&mut client, b'E').await;
    let response = error_response(&error);
    assert_eq!(response.sqlstate.as_str(), "57014");
    assert_eq!(response.message, "canceling statement due to user request");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SET statement_timeout = 0")
      .await
      .expect("clear timeout");
    assert_eq!(expect_command(&mut client).await, "SET");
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
