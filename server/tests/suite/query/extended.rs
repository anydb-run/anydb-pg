//! Extended-query pipelines, portal suspension, GUC syncing and sync boundaries.

use std::{cell::RefCell, rc::Rc};

use anydb_net::Shutdown;
use anydb_pg_proto::{FeMessage, StatementOrPortal};
use anydb_pg_server::Server;

use crate::support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  repl::ProbeOpen,
  session::Probe,
  wire::{
    bind_frame, close_frame, describe_frame, error_response, execute_frame, expect_command,
    expect_ready, expect_tag, expect_value, flush_frame, parse_frame, sync_frame, tx_status,
  },
};

#[hio::test]
async fn extended_pipeline_completes_in_order() {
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
    batch.extend_from_slice(&parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&bind_frame("p", "s"));
    batch.extend_from_slice(&describe_frame(StatementOrPortal::Portal, "p"));
    batch.extend_from_slice(&execute_frame("p", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended batch");

    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    // `Describe` answers with the portal description; `Execute` emits only the row and completion.
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn extended_error_skips_until_sync() {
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
    batch.extend_from_slice(&parse_frame("s", "this is bad", &[]));
    batch.extend_from_slice(&parse_frame("t", "SELECT 1", &[]));
    batch.extend_from_slice(&bind_frame("p", "t"));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended batch");

    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "42601");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // After `Sync` the session accepts a new pipeline.
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("u", "SELECT 1", &[]));
    batch.extend_from_slice(&bind_frame("q", "u"));
    batch.extend_from_slice(&execute_frame("q", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("second batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn portal_suspends_at_max_row() {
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
    batch.extend_from_slice(&parse_frame("s", "SELECT many", &[]));
    batch.extend_from_slice(&bind_frame("p", "s"));
    batch.extend_from_slice(&execute_frame("p", 1));
    batch.extend_from_slice(&flush_frame());
    client.write(&batch).await.expect("first execute");

    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "0");
    assert_eq!(expect_tag(&mut client, b's').await.tag(), b's');

    let mut batch = Vec::new();
    batch.extend_from_slice(&execute_frame("p", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("second execute");
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_value(&mut client).await, "2");
    assert_eq!(expect_command(&mut client).await, "SELECT 3");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn close_and_guc_command() {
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
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "on");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("RESET anydb.on_conflict_defer_autoid")
      .await
      .expect("reset");
    assert_eq!(expect_command(&mut client).await, "RESET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // `RESET` drops the session override, so `SHOW` must report the default.
    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show after reset");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "on");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&close_frame(StatementOrPortal::Statement, "s"));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("close batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'3').await.tag(), b'3');
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn set_transaction_snapshot_requires_a_transaction() {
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
      .query("SET TRANSACTION SNAPSHOT '00000003-0000001B-1'")
      .await
      .expect("snapshot outside txn");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "25001");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    client
      .query("SET TRANSACTION SNAPSHOT '00000003-0000001B-1'")
      .await
      .expect("snapshot");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'T');

    client.query("COMMIT").await.expect("commit");
    assert_eq!(expect_command(&mut client).await, "COMMIT");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn empty_query_response() {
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
    client.query("  ;;  ").await.expect("empty");
    assert_eq!(expect_tag(&mut client, b'I').await.tag(), b'I');
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn comment_only_query_emits_empty_response() {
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

    // A comment is trivia: no fragment, so PostgreSQL answers `I`.
    client.query("-- only a comment").await.expect("comment");
    assert_eq!(expect_tag(&mut client, b'I').await.tag(), b'I');
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A trailing comment after a complete statement must not add a fragment.
    client
      .query("SELECT 1; -- trailing")
      .await
      .expect("trailing comment");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn failed_transaction_rejects_server_guc_with_25p02() {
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

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    client.query("SELECT FAIL").await.expect("fail");
    assert_eq!(
      error_response(&expect_tag(&mut client, b'E').await)
        .sqlstate
        .as_str(),
      "42P01"
    );
    assert_eq!(expect_ready(&mut client).await, b'E');

    // The failed block must reach the executor, which answers `25P02`, instead
    // of the front end applying the server-owned GUC locally.
    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set in failed txn");
    assert_eq!(
      error_response(&expect_tag(&mut client, b'E').await)
        .sqlstate
        .as_str(),
      "25P02"
    );
    assert_eq!(expect_ready(&mut client).await, b'E');

    client.query("ROLLBACK").await.expect("rollback");
    assert_eq!(expect_command(&mut client).await, "ROLLBACK");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Outside the failed block the server-owned GUC is accepted again.
    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set after rollback");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn extended_set_syncs_the_server_guc_state() {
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
    batch.extend_from_slice(&parse_frame(
      "s",
      "SET anydb.on_conflict_defer_autoid = off",
      &[],
    ));
    batch.extend_from_slice(&bind_frame("p", "s"));
    batch.extend_from_slice(&execute_frame("p", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended set");
    let frame_li = client.until_ready().await.expect("extended set result");
    assert_eq!(frame_li.last().map(|frame| frame.tag()), Some(b'Z'));

    // `SHOW` is served by the front end, so it proves the extended `SET` was
    // mirrored back from the executor.
    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show off");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame(
      "t",
      "SET anydb.on_conflict_defer_autoid = on",
      &[],
    ));
    batch.extend_from_slice(&bind_frame("q", "t"));
    batch.extend_from_slice(&execute_frame("q", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended reset");
    let frame_li = client.until_ready().await.expect("extended reset result");
    assert_eq!(frame_li.last().map(|frame| frame.tag()), Some(b'Z'));

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show on");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "on");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A PostgreSQL boolean spelling other than `off` must also reach the wire
    // store through the extended protocol.
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame(
      "u",
      "SET anydb.on_conflict_defer_autoid = false",
      &[],
    ));
    batch.extend_from_slice(&bind_frame("r", "u"));
    batch.extend_from_slice(&execute_frame("r", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended false");
    let frame_li = client.until_ready().await.expect("extended false result");
    assert_eq!(frame_li.last().map(|frame| frame.tag()), Some(b'Z'));

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show false");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

/// Opens a probe-backed mock session so the test can observe pipeline
/// transaction boundaries.
#[hio::test]
async fn pipeline_sync_commits_clean_series_and_rolls_back_failed_series() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open = ProbeOpen {
    probe: Rc::clone(&probe),
  };
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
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

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&bind_frame("p", "s"));
    batch.extend_from_slice(&execute_frame("p", 0));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("clean pipeline");
    let frame_li = client.until_ready().await.expect("clean pipeline result");
    assert_eq!(frame_li.last().map(|frame| frame.tag()), Some(b'Z'));

    // A parse failure inside the series must roll the implicit transaction
    // back at `Sync`, not commit the earlier statement.
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("bad", "bad sql", &[]));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("failed pipeline");
    let frame_li = client.until_ready().await.expect("failed pipeline result");
    assert_eq!(frame_li.last().map(|frame| frame.tag()), Some(b'Z'));
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert_eq!(
    probe.begin_batch_cnt, 2,
    "each series opens one implicit batch"
  );
  assert_eq!(
    probe.sync_li,
    [true, false],
    "a clean series commits and a failed series rolls back"
  );
}

#[hio::test]
async fn pipeline_error_marks_an_explicit_block_failed() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open = ProbeOpen {
    probe: Rc::clone(&probe),
  };
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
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

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("bad", "bad sql", &[]));
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("failed extended parse");
    let frame_li = client.until_ready().await.expect("failed pipeline result");
    assert_eq!(tx_status(frame_li.last().expect("ready")), b'E');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(
    probe.borrow().failed_cnt,
    1,
    "the executor must see the explicit block fail"
  );
}

#[hio::test]
async fn unexpected_frame_marks_an_explicit_block_failed() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open = ProbeOpen {
    probe: Rc::clone(&probe),
  };
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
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

    client.query("BEGIN").await.expect("begin");
    assert_eq!(expect_command(&mut client).await, "BEGIN");
    assert_eq!(expect_ready(&mut client).await, b'T');

    let mut batch = Vec::new();
    batch.extend_from_slice(b"c\0\0\0\x04");
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("unexpected copy_done");
    let frame_li = client.until_ready().await.expect("failed pipeline result");
    assert_eq!(tx_status(frame_li.last().expect("ready")), b'E');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(
    probe.borrow().failed_cnt,
    1,
    "unexpected frame in explicit block must mark txn failed"
  );
}

#[hio::test]
async fn guc_cmd_handles_nested_block_comments() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    client
      .query("/* outer /* inner */ still outer */ SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("nested comment set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("-- leading line comment\nSHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show after nested comment set");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("/* a /* b */ c */ RESET anydb.on_conflict_defer_autoid")
      .await
      .expect("nested comment reset");
    assert_eq!(expect_command(&mut client).await, "RESET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show after reset");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "on");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}
