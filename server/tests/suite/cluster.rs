//! Node-level cluster listener construction hooks.

use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_net::{CancelHub, CancelRegistry, Shutdown};
use anydb_pg_server::{
  CancelCfg, Listener, Result, Server, ServerCfg,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi, WireCancel},
};
use hio_exec::sleep;
use hio_sync::Notify;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::{MockOpen, MockRepl, TerminateOpen},
  session::MockSession,
  wire::error_response,
};

use crate::support;

/// Listener used by the custom hook of this test.
struct TestListener;

impl NotifyListenerSpi for TestListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

impl CancelListenerSpi for TestListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    Vec::new()
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

/// Hook that wires one listener of each kind.
struct TestHook;

impl ClusterHookSpi for TestHook {
  type Notify = TestListener;
  type Cancel = TestListener;

  async fn notify_listener(&mut self) -> Result<Option<Self::Notify>> {
    Ok(Some(TestListener))
  }

  async fn cancel_listener(&mut self) -> Result<Option<Self::Cancel>> {
    Ok(Some(TestListener))
  }

  async fn forward_cancel(&self, _target_node_id: u32, _pid: u32, _secret: &[u8]) -> Result<()> {
    Ok(())
  }
}

#[hio::test]
async fn standalone_server_builds_no_cluster_listener() {
  let mut server = Server::<MockSession, MockRepl, MockAuth, NoHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    NoHook,
  )
  .expect("server");
  assert!(
    server
      .build_notify_listener()
      .await
      .expect("notify")
      .is_none()
  );
  assert!(
    server
      .build_cancel_listener()
      .await
      .expect("cancel")
      .is_none()
  );
}

#[hio::test]
async fn custom_hook_builds_both_listeners() {
  let mut server = Server::<MockSession, MockRepl, MockAuth, TestHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    TestHook,
  )
  .expect("server");
  assert!(
    server
      .build_notify_listener()
      .await
      .expect("notify")
      .is_some()
  );
  assert!(
    server
      .build_cancel_listener()
      .await
      .expect("cancel")
      .is_some()
  );
}

/// Listener that counts the polls and pid drains of one server core.
#[derive(Clone)]
struct CountingNotify {
  poll_cnt: Rc<Cell<u32>>,
}

impl NotifyListenerSpi for CountingNotify {
  async fn poll(&mut self) -> Result<()> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    Ok(())
  }
}

/// Cancel listener that also counts `take_pid_li` drains.
#[derive(Clone)]
struct CountingCancel {
  poll_cnt: Rc<Cell<u32>>,
  drain_cnt: Rc<Cell<u32>>,
}

impl CancelListenerSpi for CountingCancel {
  async fn poll(&mut self) -> Result<()> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    Ok(())
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    self.drain_cnt.set(self.drain_cnt.get().saturating_add(1));
    Vec::new()
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

/// Hook wiring the two counting listeners.
struct CountingHook {
  notify_cnt: Rc<Cell<u32>>,
  cancel_cnt: Rc<Cell<u32>>,
  drain_cnt: Rc<Cell<u32>>,
}

impl ClusterHookSpi for CountingHook {
  type Notify = CountingNotify;
  type Cancel = CountingCancel;

  async fn notify_listener(&mut self) -> Result<Option<Self::Notify>> {
    Ok(Some(CountingNotify {
      poll_cnt: Rc::clone(&self.notify_cnt),
    }))
  }

  async fn cancel_listener(&mut self) -> Result<Option<Self::Cancel>> {
    Ok(Some(CountingCancel {
      poll_cnt: Rc::clone(&self.cancel_cnt),
      drain_cnt: Rc::clone(&self.drain_cnt),
    }))
  }

  async fn forward_cancel(&self, _target_node_id: u32, _pid: u32, _secret: &[u8]) -> Result<()> {
    Ok(())
  }
}

#[hio::test]
async fn server_run_polls_cluster_listeners() {
  let stop = Shutdown::new();
  let listener = bind(&cfg(false), None).expect("bind");
  let notify_cnt = Rc::new(Cell::new(0));
  let cancel_cnt = Rc::new(Cell::new(0));
  let drain_cnt = Rc::new(Cell::new(0));
  let hook = CountingHook {
    notify_cnt: Rc::clone(&notify_cnt),
    cancel_cnt: Rc::clone(&cancel_cnt),
    drain_cnt: Rc::clone(&drain_cnt),
  };
  let server = Server::<MockSession, MockRepl, MockAuth, CountingHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    hook,
  )
  .expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };
  let monitor = async {
    sleep(Duration::from_millis(120)).await;
    assert!(
      notify_cnt.get() > 0,
      "Server::run must poll the notify listener"
    );
    assert!(
      cancel_cnt.get() > 0,
      "Server::run must poll the cancel listener"
    );
    assert!(
      drain_cnt.get() > 0,
      "Server::run must drain the cancel listener pids"
    );
    stop.trigger();
  };
  hio::join(server_task, monitor).await;
}

/// Builds one listener with a single cancel inbox.
fn cancel_listener(config: &ServerCfg) -> (CancelCfg, Listener) {
  let (hub, port_li) = CancelHub::new(1).expect("valid core count");
  let cancel = CancelCfg {
    hub,
    port: port_li.into_iter().next(),
    core: 0,
  };
  let listener = bind(config, Some(&cancel)).expect("bind");
  (cancel, listener)
}

#[hio::test]
async fn plain_cancel_while_idle_keeps_the_connection() {
  let mut config = cfg(false);
  config.idle_sweep = Duration::from_millis(10);
  let (cancel, listener) = cancel_listener(&config);
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server = Server::<MockSession, MockRepl, MockAuth, NoHook>::new(
    config,
    MockAuth::new(),
    Some(cancel),
    NoHook,
  )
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
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    // Let the session settle into a blocking frame read.
    sleep(Duration::from_millis(20)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    sleep(Duration::from_millis(50)).await;
    // A plain cancel is statement-scoped: the idle session must stay usable.
    client
      .query("SELECT 1")
      .await
      .expect("query after an idle cancel");
    let frames = client.until_ready().await.expect("response after cancel");
    assert_eq!(frames.first().expect("first frame").tag(), b'T');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn terminate_while_idle_sends_fatal_and_closes() {
  let mut config = cfg(false);
  config.idle_sweep = Duration::from_millis(10);
  let (cancel, listener) = cancel_listener(&config);
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server = Server::<MockSession, MockRepl, MockAuth, NoHook>::new(
    config,
    MockAuth::new(),
    Some(cancel),
    NoHook,
  )
  .expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    server
      .run(listener, server_stop, TerminateOpen)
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
    // The mock only reports a terminate after it observed one statement token.
    client.query("SELECT 1").await.expect("select");
    client.until_ready().await.expect("select response");
    sleep(Duration::from_millis(20)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("terminate request");
    let frame = client.frame().await.expect("fatal frame");
    assert_eq!(frame.tag(), b'E');
    assert_eq!(error_response(&frame).sqlstate.as_str(), "57P01");
    assert!(
      client.frame().await.is_err(),
      "an administrator terminate must close the connection"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

/// One shared-registry smoke check: two server instances built over the same
/// registry must see a session registered by either one.
#[test]
fn shared_cancel_registry_reaches_sibling_servers() {
  let registry = CancelRegistry::new().expect("registry");
  let first = Server::<MockSession, MockRepl, MockAuth, NoHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    NoHook,
  )
  .expect("first")
  .with_cancel_registry(registry.clone());
  let second = Server::<MockSession, MockRepl, MockAuth, NoHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    NoHook,
  )
  .expect("second")
  .with_cancel_registry(registry.clone());
  let pid = 4242;
  let registrar = first.cancel_registry();
  let watcher = second.cancel_registry();
  let token = registrar.register(pid, b"shar");
  // The second server's shared handle observes and wakes the first's session.
  assert!(watcher.contains(pid));
  watcher.abort(pid);
  assert!(token.is_aborted());
  assert!(registry.contains(pid));
}

/// Notification listener that blocks until the next change arrives.
struct GatedNotify {
  /// Number of polls entered.
  poll_cnt: Rc<Cell<u32>>,
  /// Change gate; the listener parks until a change is pushed.
  gate: Rc<Notify>,
}

impl NotifyListenerSpi for GatedNotify {
  async fn poll(&mut self) -> Result<()> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    self.gate.notified().await;
    Ok(())
  }
}

/// Hook wiring the gated notification listener and no cancel listener.
struct GatedHook {
  poll_cnt: Rc<Cell<u32>>,
  gate: Rc<Notify>,
}

impl ClusterHookSpi for GatedHook {
  type Notify = GatedNotify;
  type Cancel = TestListener;

  async fn notify_listener(&mut self) -> Result<Option<Self::Notify>> {
    Ok(Some(GatedNotify {
      poll_cnt: Rc::clone(&self.poll_cnt),
      gate: Rc::clone(&self.gate),
    }))
  }

  async fn cancel_listener(&mut self) -> Result<Option<Self::Cancel>> {
    Ok(None)
  }

  async fn forward_cancel(&self, _target_node_id: u32, _pid: u32, _secret: &[u8]) -> Result<()> {
    Ok(())
  }
}

/// A quiet node polls the notify listener once and then parks on the CDC
/// change gate instead of waking on a timer.
#[hio::test]
async fn notify_listener_is_change_gated_without_a_poll_timer() {
  let stop = Shutdown::new();
  let listener = bind(&cfg(false), None).expect("bind");
  let poll_cnt = Rc::new(Cell::new(0));
  let gate = Rc::new(Notify::new());
  let hook = GatedHook {
    poll_cnt: Rc::clone(&poll_cnt),
    gate,
  };
  let server = Server::<MockSession, MockRepl, MockAuth, GatedHook>::new(
    cfg(false),
    MockAuth::new(),
    None,
    hook,
  )
  .expect("server");
  let server_stop = stop.clone();
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };
  let monitor = async {
    sleep(Duration::from_millis(120)).await;
    assert_eq!(
      poll_cnt.get(),
      1,
      "the notify listener must park on the change gate, not re-poll on a timer"
    );
    stop.trigger();
  };
  hio::join(server_task, monitor).await;
}
