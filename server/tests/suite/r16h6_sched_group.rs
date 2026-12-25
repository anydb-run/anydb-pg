//! WFQ scheduling group isolation for PG connections and cluster listeners (`r16h6`).

use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_pg_proto::{PROTOCOL_VERSION_3, PgResult};
use anydb_pg_server::{
  Result, Server, SessionOpenSpi,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi, WireCancel},
};
use anydb_spi_tenant::SessionIdentity;
use hio::{
  rt::tuning::{DEFAULT_SHARE, SchedGroup, group_share, sched_group},
  spawn_local,
  tcp::connect,
};
use hio_exec::sleep;
use hio_sync::Notify;

use crate::support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  repl::MockRepl,
  session::MockSession,
};

/// Expected foreground group identifier (`SchedGroup::DEFAULT`).
const OLTP_GROUP_ID: u8 = 0;
/// Expected background group identifier (`1`, 1:4 ratio against `DEFAULT_SHARE`).
const BACKGROUND_GROUP_ID: u8 = 1;

/// Records the scheduling group observed by cluster notify/cancel polls.
struct RecordingListener {
  seen: Rc<Cell<Option<u8>>>,
  done: Rc<Notify>,
  gate: Rc<Notify>,
}

impl NotifyListenerSpi for RecordingListener {
  async fn poll(&mut self) -> Result<()> {
    if self.seen.get().is_none() {
      self.seen.set(Some(sched_group().as_u8()));
      self.done.notify_one();
    }
    self.gate.notified().await;
    Ok(())
  }
}

impl CancelListenerSpi for RecordingListener {
  async fn poll(&mut self) -> Result<()> {
    if self.seen.get().is_none() {
      self.seen.set(Some(sched_group().as_u8()));
      self.done.notify_one();
    }
    self.gate.notified().await;
    Ok(())
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    Vec::new()
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

struct RecordingHook {
  notify_group: Rc<Cell<Option<u8>>>,
  notify_done: Rc<Notify>,
  cancel_group: Rc<Cell<Option<u8>>>,
  cancel_done: Rc<Notify>,
  gate: Rc<Notify>,
}

impl ClusterHookSpi for RecordingHook {
  type Notify = RecordingListener;
  type Cancel = RecordingListener;

  async fn notify_listener(&mut self) -> Result<Option<Self::Notify>> {
    Ok(Some(RecordingListener {
      seen: Rc::clone(&self.notify_group),
      done: Rc::clone(&self.notify_done),
      gate: Rc::clone(&self.gate),
    }))
  }

  async fn cancel_listener(&mut self) -> Result<Option<Self::Cancel>> {
    Ok(Some(RecordingListener {
      seen: Rc::clone(&self.cancel_group),
      done: Rc::clone(&self.cancel_done),
      gate: Rc::clone(&self.gate),
    }))
  }

  async fn forward_cancel(&self, _target_node_id: u32, _pid: u32, _secret: &[u8]) -> Result<()> {
    Ok(())
  }
}

/// Records the scheduling group executing foreground session opening.
struct RecordingOpen {
  session_group: Rc<Cell<Option<u8>>>,
}

impl SessionOpenSpi for RecordingOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<MockSession> {
    self.session_group.set(Some(sched_group().as_u8()));
    Ok(MockSession::new())
  }

  async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<MockRepl> {
    Ok(MockRepl)
  }
}

#[hio::test]
async fn pg_sessions_run_in_oltp_and_cluster_listeners_run_in_background() {
  let listener = bind(&cfg(false), None).expect("bind");
  let addr = listener.tcp_addr().expect("tcp addr");
  let notify_group = Rc::new(Cell::new(None));
  let cancel_group = Rc::new(Cell::new(None));
  let session_group = Rc::new(Cell::new(None));
  let notify_done = Rc::new(Notify::new());
  let cancel_done = Rc::new(Notify::new());
  let gate = Rc::new(Notify::new());

  let server = Server::new(
    cfg(false),
    MockAuth::new(),
    None,
    RecordingHook {
      notify_group: Rc::clone(&notify_group),
      notify_done: Rc::clone(&notify_done),
      cancel_group: Rc::clone(&cancel_group),
      cancel_done: Rc::clone(&cancel_done),
      gate: Rc::clone(&gate),
    },
  )
  .expect("server");
  let stop = Shutdown::new();
  let run_stop = stop.clone();
  let open = RecordingOpen {
    session_group: Rc::clone(&session_group),
  };
  let task = spawn_local(async move { server.run(listener, run_stop, open).await });

  notify_done.notified().await;
  cancel_done.notified().await;

  let oltp = SchedGroup::from_raw(OLTP_GROUP_ID).expect("oltp group");
  let bg = SchedGroup::from_raw(BACKGROUND_GROUP_ID).expect("background group");
  assert_eq!(group_share(oltp), DEFAULT_SHARE);
  assert_eq!(group_share(bg), 250);
  assert_eq!(group_share(oltp), group_share(bg) * 4);
  for raw_id in 3_u8..=7 {
    if let Some(org_group) = SchedGroup::from_raw(raw_id) {
      assert_eq!(group_share(org_group), DEFAULT_SHARE);
    }
  }

  let io = connect(addr).await.expect("connect");
  let mut client = Client::new(io);
  client
    .login(USER, PASSWORD, PROTOCOL_VERSION_3 as u32)
    .await
    .expect("login");
  assert_eq!(session_group.get(), Some(OLTP_GROUP_ID));
  assert_eq!(notify_group.get(), Some(BACKGROUND_GROUP_ID));
  assert_eq!(cancel_group.get(), Some(BACKGROUND_GROUP_ID));

  drop(client);
  stop.trigger();
  gate.notify_waiter_li();
  sleep(Duration::from_millis(20)).await;
  let () = task
    .await
    .expect("server task")
    .expect("server run exits cleanly on shutdown");
}
