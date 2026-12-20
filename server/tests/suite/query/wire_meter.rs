//! Protocol wire CPU meter budgeting, overrun handling and COPY framing tests.

use std::{cell::RefCell, rc::Rc};

use anydb_net::Shutdown;
use anydb_pg_proto::FeMessage;
use anydb_pg_server::Server;

use crate::support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::ProbeOpen,
  session::{Probe, set_wire_clock},
  wire::{
    error_response, expect_command, expect_ready, expect_row_description, expect_tag, expect_value,
  },
};

#[hio::test]
async fn protocol_wire_meter_isolates_each_frontend_frame_budget() {
  set_wire_clock(150_000);
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe {
    wire_limit_ms: Some(1),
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
    for _ in 0..2 {
      client.query("SELECT 1").await.expect("query");
      assert_eq!(expect_row_description(&mut client).await, 1);
      assert_eq!(expect_value(&mut client).await, "1");
      assert_eq!(expect_command(&mut client).await, "SELECT 1");
      assert_eq!(expect_ready(&mut client).await, b'I');
    }
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert_eq!(
    probe.wire_cpu_li.len(),
    2,
    "each frontend frame settles one wire meter"
  );
  assert!(
    probe
      .wire_cpu_li
      .iter()
      .all(|used| *used > 0 && *used < 1_000_000),
    "each frame stays within its own 1 ms budget: {:?}",
    probe.wire_cpu_li
  );
  assert_eq!(probe.wire_overrun_cnt, 0);
}

#[hio::test]
async fn protocol_wire_meter_overrun_returns_cpu_limit_reply() {
  set_wire_clock(2_000_000);
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe {
    wire_limit_ms: Some(1),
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
    client.query("SELECT 1").await.expect("query");
    let frame = expect_tag(&mut client, b'E').await;
    assert!(
      error_response(&frame)
        .message
        .contains("query CPU time limit exceeded"),
      "decode overrun must report the CPU limit"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(probe.borrow().wire_overrun_cnt, 1);
}

#[hio::test]
async fn protocol_wire_meter_covers_copy_stream_frames() {
  set_wire_clock(150_000);
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(Probe {
    wire_limit_ms: Some(1),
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
    client
      .query("COPY t FROM STDIN")
      .await
      .expect("copy from stdin");
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client
      .send(&FeMessage::CopyData(b"1\t2\n"))
      .await
      .expect("copy data");
    client.send(&FeMessage::CopyDone).await.expect("copy done");
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert_eq!(
    probe.wire_cpu_li.len(),
    3,
    "query, CopyData and CopyDone each settle a frame meter"
  );
  assert!(
    probe
      .wire_cpu_li
      .iter()
      .all(|used| *used > 0 && *used < 1_000_000),
    "COPY frames stay within their frame budgets: {:?}",
    probe.wire_cpu_li
  );
}
