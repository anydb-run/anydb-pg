//! Cancelled `COPY FROM STDIN` releases the executor stream before the
//! front-end state is cleared.

use std::{cell::RefCell, rc::Rc, time::Duration};

use anydb_engine_spi::SessionIdentity;
use anydb_net::{CancelHub, Shutdown};
use anydb_pg_proto::{FeMessage, PgResult};
use anydb_pg_server::{CancelCfg, Listener, Server, SessionOpenSpi};
use hio::time::sleep;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockRepl,
  session::{MockSession, Probe},
  wire::{
    bind_frame, error_response, execute_frame, expect_command, expect_ready, expect_tag,
    expect_value, parse_frame, sync_frame,
  },
};

use crate::support;

/// Opens the delayed-copy executor and records its abort calls.
struct CopyOpen {
  /// Observation sink shared with the test.
  probe: Rc<RefCell<Probe>>,
}

impl SessionOpenSpi for CopyOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    let mut session = MockSession::with_probe(Rc::clone(&self.probe));
    session.copy_in_sleep_ms = 5_000;
    Ok(session)
  }

  async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

/// Loopback listener with a same-core cancel inbox.
fn cancel_listener() -> (CancelCfg, Shutdown, Listener) {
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
async fn cancelled_copy_in_aborts_the_executor_stream() {
  let (cancel, stop, listener) = cancel_listener();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open_probe = Rc::clone(&probe);
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    server
      .run(listener, server_stop, CopyOpen { probe: open_probe })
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
      .query("COPY t FROM STDIN")
      .await
      .expect("copy from stdin");
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client
      .send(&FeMessage::CopyData(b"1\t2\n"))
      .await
      .expect("copy data");
    sleep(Duration::from_millis(30)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "57014");
    assert_eq!(expect_ready(&mut client).await, b'I');
    // The aborted copy leaves the connection usable.
    client.query("SELECT 1").await.expect("select after copy");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(
    probe.borrow().copy_in_abort_cnt,
    1,
    "the cancelled copy must reach the executor"
  );
}

#[hio::test]
async fn r36p14_extended_copy_in_ignores_sync() {
  let (cancel, stop, listener) = cancel_listener();
  let addr = listener.tcp_addr().expect("addr");
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let probe = Rc::new(RefCell::new(Probe::default()));
  let open_probe = Rc::clone(&probe);
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    let open = ImmediateCopyOpen { probe: open_probe };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let _info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    let mut batch = parse_frame("", "COPY t FROM STDIN", &[]);
    batch.extend_from_slice(&bind_frame("", ""));
    batch.extend_from_slice(&execute_frame("", 0));
    // Trailing Sync while in COPY FROM STDIN must be ignored instead of
    // aborting with 08P01 and hanging in skip_until_sync.
    batch.extend_from_slice(&sync_frame());
    client.write(&batch).await.expect("extended copy batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_tag(&mut client, b'G').await.tag(), b'G');
    client
      .send(&FeMessage::CopyData(b"1\t2\n"))
      .await
      .expect("copy data");
    client.send(&FeMessage::CopyDone).await.expect("copy done");
    client.send(&FeMessage::Sync).await.expect("final sync");
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(probe.borrow().copy_in_abort_cnt, 0);
}

struct ImmediateCopyOpen {
  probe: Rc<RefCell<Probe>>,
}

impl SessionOpenSpi for ImmediateCopyOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::with_probe(Rc::clone(&self.probe)))
  }

  async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}
