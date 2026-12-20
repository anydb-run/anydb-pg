//! Regression tests for wire CPU meter failures during extended pipelines.

use std::{cell::RefCell, rc::Rc};

use anydb_net::Shutdown;
use anydb_pg_server::Server;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::ProbeOpen,
  session::Probe,
  wire::{
    bind_frame, error_response, execute_frame, expect_command, expect_ready, expect_row_description,
    expect_tag, expect_value, parse_frame, sync_frame,
  },
};

use crate::support;

#[hio::test]
async fn begin_wire_meter_error_on_execute_reports_real_diag_and_recovers_on_sync() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  // Frame 1 is Parse, frame 2 is Bind, frame 3 is Execute.
  let probe = Rc::new(RefCell::new(Probe {
    wire_meter_fail_at: Some(3),
    ..Probe::default()
  }));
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

    let mut pipeline = parse_frame("s1", "SELECT 1", &[]);
    pipeline.extend_from_slice(&bind_frame("", "s1"));
    pipeline.extend_from_slice(&execute_frame("", 0));
    pipeline.extend_from_slice(&sync_frame());
    client.write(&pipeline).await.expect("send pipeline");

    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    let err_frame = expect_tag(&mut client, b'E').await;
    let err = error_response(&err_frame);
    assert!(
      err.message.contains("usage queue full"),
      "expected original wire meter error, got: {err:?}"
    );
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Sync must leave the connection usable for subsequent queries.
    client.query("SELECT 1").await.expect("follow-up query");
    assert_eq!(expect_row_description(&mut client).await, 1);
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert!(probe.borrow().rollback_cnt >= 1);
}
