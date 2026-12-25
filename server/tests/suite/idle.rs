//! Idle parking, rehydration and deep-idle overlay serialization.

use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_base::Tso;
use anydb_net::Shutdown;
use anydb_pg_proto::{BeMessage, FeMessage, GucDelta, GucSetting, PgResult};
use anydb_pg_server::{
  CancelSecret, Incoming, OVERLAY_INITIAL_CAPACITY, PendingOverlay, PgIdleSession, Server,
  SessionOpenSpi,
};
use anydb_spi_net::IdleSessionSpi;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId, Tso as SpiTso};
use hio_exec::sleep;
use hio_sync::AbortSource;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::{MockOpen, MockRepl},
  session::MockSession,
  wire::{expect_command, expect_ready, expect_tag, expect_value},
};

use crate::support;

#[hio::test]
async fn identical_logins_share_one_interned_identity() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let mut open = MockOpen;
  let abort = AbortSource::new();
  let server_side = async {
    for _ in 0..2 {
      let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
        panic!("expected a startup connection");
      };
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .expect("serve connection");
    }
  };
  let client_side = async {
    for _ in 0..2 {
      let mut client = Client::dial(addr).await.expect("dial");
      client
        .login(USER, PASSWORD, 0x0003_0000)
        .await
        .expect("login");
      client.send(&FeMessage::Terminate).await.expect("terminate");
    }
  };
  hio::join(server_side, client_side).await;
  assert_eq!(
    server.interned_identity_cnt(),
    1,
    "equal logins must share one identity entry"
  );
}

/// Executor opener that records how many sessions were created.
struct CountingOpen {
  /// Number of `open_session` calls.
  cnt: Rc<Cell<usize>>,
}

impl SessionOpenSpi for CountingOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    self.cnt.set(self.cnt.get() + 1);
    let mut session = MockSession::new();
    session.admitted = Tso::new(u64::try_from(self.cnt.get()).expect("open count"));
    Ok(session)
  }

  async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

/// Authentication facts for a manually constructed idle session.
fn idle_auth() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    tenant_name: "org-a".into(),
    db_id: SpiDatabaseId::new(1),
    db_name: "db-a".into(),
    principal_id: PrincipalId::new(1).expect("principal"),
    principal_name: "role-a".into(),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

#[test]
fn dehydration_releases_encoder_scratch_capacity() {
  let mut session = PgIdleSession {
    pid: 11,
    conn_epoch: 11,
    proto_ver: 0x0003_0000,
    replication: false,
    secret: CancelSecret::Mac([7; 4]),
    auth: Rc::new(idle_auth()),
    bypass_rls: false,
    pending: Some(Box::new(PendingOverlay {
      guc: Some(Box::new(GucDelta {
        setting_li: vec![GucSetting {
          key: "anydb.on_conflict_defer_autoid".into(),
          val: "off".into(),
        }],
      })),
      prep: None,
    })),
    peer: None,
    idle_timeout_ms: 0,
    admitted: Tso::ZERO,
  };

  let overlay = session.dehydrate_overlay().expect("overlay");
  assert!(
    session.pending.is_none(),
    "the hot overlay box must be released"
  );
  assert!(!overlay.payload.is_empty());
  assert!(
    overlay.payload.len() < OVERLAY_INITIAL_CAPACITY,
    "encoded payload {} must stay below the {} scratch block",
    overlay.payload.len(),
    OVERLAY_INITIAL_CAPACITY
  );

  session
    .rehydrate_overlay(&overlay.payload)
    .expect("rehydrate");
  let guc = session
    .pending
    .as_deref()
    .and_then(|pending| pending.guc.as_deref())
    .expect("restored guc");
  assert_eq!(guc.setting_li.len(), 1);
  assert_eq!(guc.setting_li[0].key, "anydb.on_conflict_defer_autoid");
  assert_eq!(guc.setting_li[0].val, "off");
}

#[hio::test]
async fn idle_set_rehydrates_and_restores_guc() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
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
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Let the core loop park the connection before touching it again.
    sleep(Duration::from_millis(40)).await;

    client.query("SELECT 1").await.expect("select after park");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A value set before parking survives the overlay round trip, so the reset
    // below proves the restored session still advertises the default.
    client
      .query("SET TimeZone = 'Europe/Paris'")
      .await
      .expect("set timezone");
    let frame_li = client.until_ready().await.expect("set timezone frames");
    assert!(
      frame_li.iter().any(|frame| matches!(
        frame.be(),
        BeMessage::ParameterStatus {
          name: "TimeZone",
          value: "Europe/Paris"
        }
      )),
      "SET must advertise the new TimeZone"
    );

    sleep(Duration::from_millis(40)).await;
    client.query("SELECT 1").await.expect("select after park");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("RESET TimeZone")
      .await
      .expect("reset timezone");
    let frame_li = client.until_ready().await.expect("reset timezone frames");
    assert!(
      frame_li.iter().any(|frame| matches!(
        frame.be(),
        BeMessage::ParameterStatus {
          name: "TimeZone",
          value: "UTC"
        }
      )),
      "RESET must restore the default TimeZone ParameterStatus"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn deep_idle_serializes_the_overlay_into_a_page() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  config.deep_idle = Duration::from_millis(20);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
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
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Stay quiet long enough for the sweep to move the overlay to a cold page.
    sleep(Duration::from_millis(80)).await;

    client
      .query("SELECT 1")
      .await
      .expect("select after deep idle");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn parked_hangup_releases_the_connection_slot() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let stat = server.stat();
  let client_stat = stat.clone();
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
    let mut try_cnt = 0;
    while client_stat.idle() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(client_stat.idle(), 1, "the session must park before hangup");

    drop(client);

    let mut try_cnt = 0;
    while client_stat.idle() != 0 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(client_stat.idle(), 0, "the hangup must release the slot");
    assert_eq!(client_stat.active(), 0, "the hung-up slot was released");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(stat.active(), 0, "the hung-up slot was released");
  assert_eq!(stat.idle(), 0, "no connection stayed parked");
}

#[hio::test]
async fn parked_idle_deadline_reports_57p05_without_reopen() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  // The `SET` runs inside the hot grace period, so the session parks once the
  // shortened idle deadline elapses instead of reopening for the setup query.
  config.idle_park_delay = Duration::from_millis(500);
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let open_cnt = Rc::new(Cell::new(0));
  let server_cnt = Rc::clone(&open_cnt);
  let server_task = async move {
    let open = CountingOpen { cnt: server_cnt };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client_cnt = Rc::clone(&open_cnt);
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
    assert_eq!(client_cnt.get(), 1, "the executor must run once at login");

    // The parked deadline elapses: the protocol reports the fatal
    // `idle_session_timeout` diagnostic instead of reopening the executor.
    let frame = support::wire::frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("idle timeout frame");
    let response = support::wire::error_response(&frame);
    assert_eq!(response.sqlstate.as_str(), "57P05");
    assert_eq!(response.severity.as_str(), "FATAL");
    assert_eq!(
      client_cnt.get(),
      1,
      "an idle-expired connection must not reopen its executor session"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn prepared_stmt_survives_an_idle_cycle() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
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

    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("parse batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_ready(&mut client).await, b'I');

    sleep(Duration::from_millis(40)).await;

    // The named statement was re-parsed during rehydration.
    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::bind_frame("p", "s"));
    batch.extend_from_slice(&support::wire::execute_frame("p", 0));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("execute batch");
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A second idle cycle must persist the table again, not drop it.
    sleep(Duration::from_millis(40)).await;
    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::bind_frame("q", "s"));
    batch.extend_from_slice(&support::wire::execute_frame("q", 0));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("second execute batch");
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn hot_grace_serves_consecutive_queries_without_parking() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::from_millis(500);
  config.shutdown_grace = Duration::from_millis(100);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let stat = server.stat();
  let client_stat = stat.clone();
  let open_cnt = Rc::new(Cell::new(0));
  let server_cnt = Rc::clone(&open_cnt);
  let server_task = async move {
    let open = CountingOpen { cnt: server_cnt };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client_cnt = Rc::clone(&open_cnt);
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    for _ in 0..2 {
      client.query("SELECT 1").await.expect("select");
      assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
      assert_eq!(expect_value(&mut client).await, "1");
      assert_eq!(expect_command(&mut client).await, "SELECT 1");
      assert_eq!(expect_ready(&mut client).await, b'I');
    }
    // Both requests fit inside the grace window: the connection never parked,
    // so no idle slot and no second executor were created.
    sleep(Duration::from_millis(50)).await;
    assert_eq!(client_stat.idle(), 0, "the hot connection must not park");
    assert_eq!(client_stat.active(), 1, "the hot connection stays active");
    assert_eq!(client_cnt.get(), 1, "the executor must be reused in place");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(stat.idle(), 0);
  assert_eq!(stat.active(), 0);
  assert_eq!(open_cnt.get(), 1);
}

#[hio::test]
async fn parked_connection_answers_a_bare_sync_in_place() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let idle = server.idle_group();
  let stat = server.stat();
  let open_cnt = Rc::new(Cell::new(0));
  let server_cnt = Rc::clone(&open_cnt);
  let server_task = async move {
    let open = CountingOpen { cnt: server_cnt };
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
    sleep(Duration::from_millis(40)).await;
    assert_eq!(stat.idle(), 1, "the connection must park");
    let open_before = open_cnt.get();

    // A bare `Sync` is served on the parked socket without rehydrating it.
    client
      .write(&support::wire::sync_frame())
      .await
      .expect("bare sync");
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert_eq!(stat.idle(), 1, "the sync must be served in place");
    assert_eq!(
      open_cnt.get(),
      open_before,
      "the executor must not reopen for a bare sync"
    );

    // A real query still takes the full unpark path.
    client.query("SELECT 1").await.expect("select after sync");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    sleep(Duration::from_millis(40)).await;
    assert!(open_cnt.get() > open_before);
    let mut admitted_li = Vec::new();
    idle.for_each(|session| {
      admitted_li.push(SpiTso::from_part(
        session.admitted.physical_ms(),
        (session.admitted.get() & 0x3_ffff) as u32,
      ));
    });
    let admitted = admitted_li.first().copied().expect("parked again");
    assert_eq!(admitted, SpiTso::from_part(0, 1));
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

/// A rehydrated session re-parses a named statement on its first use, not for
/// every entry restored from the overlay.
#[hio::test]
async fn restored_statement_reparses_on_first_use_only() {
  use std::{cell::RefCell, rc::Rc};

  use support::{repl::ProbeOpen, session::Probe};

  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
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
  let client_probe = Rc::clone(&probe);
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("parse batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert_eq!(client_probe.borrow().parse_cnt, 1);

    // Park, then resume with a statement that never names the prepared one.
    sleep(Duration::from_millis(40)).await;
    client.query("SELECT 1").await.expect("resume query");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert_eq!(
      client_probe.borrow().parse_cnt,
      1,
      "resume must not re-parse restored statements"
    );

    // The first bind naming the statement performs the lazy re-parse.
    let mut batch = Vec::new();
    batch.extend_from_slice(&support::wire::bind_frame("p", "s"));
    batch.extend_from_slice(&support::wire::execute_frame("p", 0));
    batch.extend_from_slice(&support::wire::sync_frame());
    client.write(&batch).await.expect("execute batch");
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert_eq!(
      client_probe.borrow().parse_cnt,
      2,
      "the first bind re-parses the restored statement exactly once"
    );
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[test]
fn overlay_from_another_connection_generation_is_rejected() {
  let mut session = PgIdleSession {
    pid: 12,
    conn_epoch: 12,
    proto_ver: 0x0003_0000,
    replication: false,
    secret: CancelSecret::Mac([8; 4]),
    auth: Rc::new(idle_auth()),
    bypass_rls: false,
    pending: Some(Box::new(PendingOverlay {
      guc: Some(Box::new(GucDelta {
        setting_li: vec![GucSetting {
          key: "anydb.on_conflict_defer_autoid".into(),
          val: "off".into(),
        }],
      })),
      prep: None,
    })),
    peer: None,
    idle_timeout_ms: 0,
    admitted: Tso::ZERO,
  };
  let overlay = session.dehydrate_overlay().expect("overlay");
  // The same slot reused by a new connection generation must not inherit the
  // previous generation's GUC overlay.
  session.conn_epoch = 13;
  assert!(session.rehydrate_overlay(&overlay.payload).is_err());
  assert!(session.pending.is_none());
  session.conn_epoch = 12;
  session
    .rehydrate_overlay(&overlay.payload)
    .expect("same epoch");
  assert!(session.pending.is_some());
}

#[hio::test]
async fn idle_pool_group_attach_tenant_scope_abort_and_slot_reuse() {
  use anydb_base::{AuthCredential, OrgId};
  use anydb_pg_proto::{AuthLookup, ServerSecret};
  use anydb_pg_server::IdlePoolGroup;
  use anydb_spi_tenant::{ConnLease, EngineAuthSpi, EngineLoginReq, Result as TenantResult};
  use hio_sync::AbortToken;

  struct MultiTenantAuth {
    cred: AuthCredential,
    seq: Cell<u64>,
  }

  impl EngineAuthSpi for MultiTenantAuth {
    type Lookup = AuthLookup;

    async fn resolve_auth(
      &self,
      req: &EngineLoginReq<'_>,
      _deadline: Option<anydb_spi_type::DeadlineMs>,
      _abort: &AbortToken,
    ) -> TenantResult<Self::Lookup> {
      let org_name = req.resolve().tenant_name.unwrap_or("acme");
      let tenant_id = match org_name {
        "org_a" => TenantId::new(10).expect("tenant 10"),
        "org_b" => TenantId::new(20).expect("tenant 20"),
        _ => return Err(anydb_spi_tenant::Error::InvalidCredential),
      };
      Ok(AuthLookup {
        identity: SessionIdentity {
          engine_id: EngineId::PG,
          tenant_id,
          tenant_name: org_name.into(),
          db_id: SpiDatabaseId::new(1),
          db_name: "appdb".into(),
          principal_id: PrincipalId::new(3).expect("principal"),
          principal_name: USER.into(),
          is_superuser: false,
          is_system: false,
          can_replicate: false,
          require_tls: false,
          timeout_ceiling_ms: u64::MAX,
        },
        valid_until_us: None,
        credential: self.cred.clone(),
        bypass_rls: false,
        org_cap: 0,
        engine_cap: 0,
        db_cap: 0,
        role_cap: None,
      })
    }

    async fn acquire_conn_lease(
      &self,
      lookup: &Self::Lookup,
      _deadline: Option<anydb_spi_type::DeadlineMs>,
      _abort: &AbortToken,
    ) -> TenantResult<ConnLease> {
      let next = self.seq.get() + 1;
      self.seq.set(next);
      Ok(ConnLease::new(
        lookup.identity.tenant_id,
        lookup.identity.principal_id,
        EngineId::PG,
        next,
      ))
    }

    async fn release_conn_lease(&self, _lease: ConnLease) -> TenantResult<()> {
      Ok(())
    }
  }

  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let idle_group = IdlePoolGroup::default();
  let secret =
    ServerSecret::from_password(PASSWORD.as_bytes(), b"0123456789abcdef", 4_096).expect("secret");
  let auth = MultiTenantAuth {
    cred: AuthCredential::ScramSha256(secret.encode().into_bytes()),
    seq: Cell::new(0),
  };
  let server = Server::new(config, auth, None, NoHook)
    .expect("server")
    .with_idle_group(idle_group.clone());
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };

  let client_stop = stop.clone();
  let client = async move {
    let org_a = OrgId::new(10);
    let org_b = OrgId::new(20);
    let org_c = OrgId::new(30);

    let mut a1 = Client::dial(addr).await.expect("dial a1");
    a1.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a1");
    let mut a2 = Client::dial(addr).await.expect("dial a2");
    a2.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a2");
    let mut b1 = Client::dial(addr).await.expect("dial b1");
    b1.login_with(
      &[("user", "alice@org_b"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login b1");

    // Wait until all three idle connections park under the listener's attached tenant index.
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 2
        && idle_group.count_scope(org_b, None, None) == 1
      {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 2);
    assert_eq!(idle_group.count_scope(org_b, None, None), 1);

    // Unknown tenant abort affects zero slots and leaves `org_b` parked cleanly.
    assert_eq!(idle_group.abort_scope(org_c, None, None), 0);

    // Abort only `org_a` via the attached tenant index (`wake.is_some()`).
    assert_eq!(idle_group.abort_scope(org_a, None, None), 2);
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 0 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 0);
    assert_eq!(idle_group.count_scope(org_b, None, None), 1);

    // Duplicate abort for `org_a` touches zero slots; `b1` remains usable.
    assert_eq!(idle_group.abort_scope(org_a, None, None), 0);
    b1.query("SELECT 1").await.expect("b1 survives");
    assert_eq!(expect_tag(&mut b1, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut b1).await, "1");
    assert_eq!(expect_command(&mut b1).await, "SELECT 1");
    assert_eq!(expect_ready(&mut b1).await, b'I');

    // Reusing a slot for `org_a` keeps tenant isolation intact.
    let mut a3 = Client::dial(addr).await.expect("dial a3");
    a3.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a3");
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 1 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 1);
    assert_eq!(idle_group.abort_scope(org_c, None, None), 0);
    assert_eq!(idle_group.abort_scope(org_a, None, None), 1);

    drop((a1, a2, a3));
    b1.send(&FeMessage::Terminate).await.expect("terminate b1");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
