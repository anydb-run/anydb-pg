//! r11k2: autocommit statements hold durable table locks bound to the node
//! lease, keep rejecting exclusive locks across long execution, and abort
//! without publishing writes once the lease is lost.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, MeshLockWake, NodeLease};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::{BlockingHandle, MockRuntime, spawn_blocking};
use hio_chan::{MRx, MTx, Rx, mpmc, mpsc};
use hio_exec::sleep;
use hio_sync::AbortSource;

use crate::{
  shared_mock::{GateHandle, GatePoint, SharedMockClient},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SharedSession = EmbedSqlSession<SharedMockClient>;
type SqlResult = Result<(), (String, String)>;

/// Node id of the worker session.
const WORKER_NODE: u32 = 2;
/// Node lease TTL used by the engine heartbeat.
const NODE_LEASE_TTL_MS: u64 = 30_000;

/// Capacity-1 blocking sender.
type OneTx<T> = MTx<mpmc::Ring<T>>;
/// Capacity-1 blocking receiver.
type OneRx<T> = MRx<mpmc::Ring<T>>;
/// Command sender.
type CmdTx<T> = MTx<mpsc::Ring<T>>;
/// Command receiver.
type CmdRx<T> = Rx<mpsc::Ring<T>>;

fn one_channel<T: Send>() -> (OneTx<T>, OneRx<T>) {
  mpmc::bounded_block(1)
}

fn cmd_channel<T: Send>() -> (CmdTx<T>, CmdRx<T>) {
  mpsc::bounded_block(8)
}

/// One command sent to the worker-thread session.
enum WorkerCmd {
  /// Arm a gate on the worker thread and return its handle.
  ArmGate(GatePoint, usize, OneTx<GateHandle>),
  /// Execute one SQL string and return its result.
  Exec(String, OneTx<SqlResult>),
}

/// Worker-thread session and its command channel.
struct WorkerPeer {
  tx: Option<CmdTx<WorkerCmd>>,
  done_rx: Option<OneRx<()>>,
  _handle: Option<BlockingHandle<()>>,
}

impl WorkerPeer {
  fn exec(&self, sql: &str) -> SqlResult {
    self
      .start_exec(sql)
      .recv_timeout(Duration::from_secs(10))
      .expect("worker command timed out")
  }

  fn start_exec(&self, sql: &str) -> OneRx<SqlResult> {
    let (tx, rx) = one_channel();
    self
      .tx
      .as_ref()
      .expect("worker closed")
      .send(WorkerCmd::Exec(sql.to_owned(), tx))
      .expect("worker send failed");
    rx
  }

  fn arm_gate(&self, point: GatePoint, skip: usize) -> GateHandle {
    let (tx, rx) = one_channel();
    self
      .tx
      .as_ref()
      .expect("worker closed")
      .send(WorkerCmd::ArmGate(point, skip, tx))
      .expect("worker send failed");
    rx.recv_timeout(Duration::from_secs(5))
      .expect("worker gate ack timed out")
  }
}

impl Drop for WorkerPeer {
  fn drop(&mut self) {
    self.tx.take();
    if let Some(rx) = self.done_rx.take() {
      let _ = rx.recv_timeout(Duration::from_secs(10));
    }
  }
}

/// Main-thread session plus one independent worker-thread node on one cluster.
struct ThreadFixture {
  session: SharedSession,
  client: SharedMockClient,
  worker: WorkerPeer,
}

async fn exec_shared(session: &mut SharedSession, sql: &str) -> SqlResult {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Ok(()),
    Err(diag) => Err((diag.sqlstate.to_string(), diag.message.to_string())),
  }
}

async fn query_cell(
  session: &mut SharedSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{sql}: {} {}", diag.sqlstate, diag.message))?;
  let Some(ExecOutput::RowSet(batch)) = out.into_iter().last() else {
    return Err(format!("{sql}: missing row set").into());
  };
  let cell = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| *cell)
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_else(|| String::from("NULL"));
  Ok(cell)
}

fn expect_ok(res: SqlResult, label: &str) {
  if let Err((code, message)) = res {
    panic!("expected success for {label}: {code} {message}");
  }
}

fn expect_sqlstate(res: SqlResult, sqlstate: &str, label: &str) {
  match res {
    Err((code, message)) => assert_eq!(code, sqlstate, "{label}: {message}"),
    Ok(()) => panic!("expected {sqlstate} for {label}"),
  }
}

fn spawn_worker(client: SharedMockClient, cfg: AnyDbConfig, publish_lease: bool) -> WorkerPeer {
  let (cmd_tx, cmd_rx) = cmd_channel::<WorkerCmd>();
  let (ready_tx, ready_rx) = one_channel::<Result<(), String>>();
  let (done_tx, done_rx) = one_channel::<()>();
  let handle = spawn_blocking(move || {
    let rt = match MockRuntime::new() {
      Ok(rt) => rt,
      Err(err) => {
        let _ = ready_tx.send(Err(err.to_string()));
        return;
      }
    };
    rt.block_on(async move {
      let setup: Result<SharedSession, String> = async {
        let wake = MeshLockWake::new().map_err(|err| err.to_string())?;
        let engine =
          EngineCtx::from_backend_with_wake(client.clone(), &cfg, WORKER_NODE, Rc::new(wake))
            .map_err(|err| err.to_string())?;
        let engine = Rc::new(engine);
        let (org, db, role) = engine
          .seed("r11k2_org", "r11k2_db", "alice", TimeoutCeiling::default())
          .await
          .map_err(|err| err.to_string())?;
        if publish_lease {
          engine
            .publish_node_lease(TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?;
        }
        let auth = try_auth_lookup(org, db, role)
          .expect("auth lookup requires non-zero tenant and role ids")
          .identity
          .clone();
        Ok(EmbedSqlSession::new(engine, auth))
      }
      .await;
      let mut session = match setup {
        Ok(session) => {
          if ready_tx.send(Ok(())).is_err() {
            return;
          }
          session
        }
        Err(err) => {
          let _ = ready_tx.send(Err(err));
          return;
        }
      };
      while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
          WorkerCmd::ArmGate(point, skip, tx) => {
            let _ = tx.send(client.arm_gate_current(point, skip));
          }
          WorkerCmd::Exec(sql, tx) => {
            let _ = tx.send(exec_shared(&mut session, &sql).await);
          }
        }
      }
    });
    let _ = done_tx.send(());
  });
  match ready_rx.recv_timeout(Duration::from_secs(10)) {
    Ok(Ok(())) => {}
    Ok(Err(err)) => panic!("worker setup failed: {err}"),
    Err(err) => panic!("worker setup timed out: {err}"),
  }
  WorkerPeer {
    tx: Some(cmd_tx),
    done_rx: Some(done_rx),
    _handle: Some(handle),
  }
}

async fn thread_fixture_with_lease(
  publish_lease: bool,
) -> Result<ThreadFixture, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let client = SharedMockClient::new(cluster, keyspace);
  let wake = Rc::new(MeshLockWake::new()?);
  let engine = Rc::new(EngineCtx::from_backend_with_wake(
    client.clone(),
    &cfg,
    1,
    wake,
  )?);
  let (org, db, role) = engine
    .seed("r11k2_org", "r11k2_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(engine, auth);
  let worker = spawn_worker(client.clone(), cfg, publish_lease);
  Ok(ThreadFixture {
    session,
    client,
    worker,
  })
}

async fn thread_fixture() -> Result<ThreadFixture, Box<dyn error::Error>> {
  thread_fixture_with_lease(true).await
}

/// Renews the worker node's lease as its heartbeat would during a long statement.
async fn renew_worker_lease(client: &SharedMockClient) -> TestResult {
  let catalog = Catalog::new(client.clone())?;
  let mut owner = [0_u8; 16];
  owner[..4].copy_from_slice(&WORKER_NODE.to_be_bytes());
  let node_id = NodeId::new(u64::from(WORKER_NODE)).ok_or("missing worker node id")?;
  let template = NodeLease {
    node_id,
    owner_id: LeaseOwnerId::new(owner),
    expire_ts_ms: 0,
    applied_control_ts: 0,
    oldest_active_start_ts: 0,
  };
  if catalog
    .renew_node_lease(template, NODE_LEASE_TTL_MS, TimeoutBudget::empty())
    .await?
    .is_none()
  {
    return Err("worker node lease renewal was refused".into());
  }
  Ok(())
}

#[test]
fn long_autocommit_update_keeps_rejecting_exclusive_after_old_ttl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4, v int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO t VALUES (1, 10)").await,
      "seed t",
    );
    expect_ok(fx.worker.exec("SET lock_timeout = '50ms'"), "worker warmup");

    // Pause the worker during row processing after it acquired its lock.
    let gate = fx.worker.arm_gate(GatePoint::Scan, 1);
    let rx = fx.worker.start_exec("UPDATE t SET v = v + 1");
    if !gate.wait_entered(Duration::from_secs(5)) {
      gate.release();
      return Err("autocommit UPDATE never reached row scan".into());
    }
    // Keep the node alive with heartbeats past the old 60s active-lock TTL.
    for _ in 0..4 {
      fx.client.advance_physical_ms(20_000);
      renew_worker_lease(&fx.client).await?;
    }
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin lock");
    let lock_res = exec_shared(
      &mut fx.session,
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    )
    .await;
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback lock",
    );
    gate.release();
    let update_res = rx
      .recv_timeout(Duration::from_secs(10))
      .map_err(|err| format!("gated update timed out: {err}"))?;
    expect_sqlstate(
      lock_res,
      "55P03",
      "long autocommit update still holds its table lock",
    );
    expect_ok(update_res, "gated update");

    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM t WHERE id = 1").await?,
      "11"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lost_lease_aborts_old_holder_and_publishes_no_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4, v int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO t VALUES (1, 10)").await,
      "seed t",
    );
    expect_ok(fx.worker.exec("SET lock_timeout = '50ms'"), "worker warmup");

    let gate = fx.worker.arm_gate(GatePoint::Scan, 1);
    let rx = fx.worker.start_exec("UPDATE t SET v = v + 1");
    if !gate.wait_entered(Duration::from_secs(5)) {
      gate.release();
      return Err("autocommit UPDATE never reached row scan".into());
    }
    // Stop the worker heartbeat and let its node lease expire.
    fx.client.advance_physical_ms(60_001);
    // A peer node reclaims the stale holder and takes the exclusive lock.
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin peer");
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "peer reclaims expired holder",
    );
    // The old holder resumes and must abort without publishing its write.
    gate.release();
    let update_res = rx
      .recv_timeout(Duration::from_secs(10))
      .map_err(|err| format!("gated update timed out: {err}"))?;
    assert!(
      update_res.is_err(),
      "old holder must abort after losing its table lock lease"
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "peer release",
    );
    // After release the exclusive lock is available and the stale write is absent.
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin after");
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "exclusive available after release",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback after",
    );
    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM t WHERE id = 1").await?,
      "10"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_autocommit_update_releases_its_table_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture_with_lease(false).await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4, v int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO t VALUES (1, 10)").await,
      "seed t",
    );

    let abort = AbortSource::new();
    let token = abort.token();
    let session = &mut fx.session;
    let query = async {
      session
        .execute_simple(
          "UPDATE t SET v = v + 1 WHERE id = (SELECT 1 FROM pg_sleep(5))",
          TimeoutBudget::empty(),
          &token,
        )
        .await
        .map(|_| ())
    };
    let cancel = async {
      sleep(Duration::from_millis(50)).await;
      abort.abort();
    };
    let (query_res, ()) = hio::join(query, cancel).await;
    let diag = query_res.expect_err("cancel must abort the running autocommit update");
    assert_eq!(diag.sqlstate, "57014", "{diag:?}");

    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM t WHERE id = 1").await?,
      "10"
    );
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin after cancel",
    );
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "cancelled update releases its table lock",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback after cancel",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn autocommit_select_skips_durable_lock_writes_and_blocks_on_exclusive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture_with_lease(false).await?;
    expect_ok(
      exec_shared(
        &mut fx.session,
        "CREATE TABLE ro_t (id int4 PRIMARY KEY, v int4)",
      )
      .await,
      "create ro_t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO ro_t VALUES (1, 42)").await,
      "seed ro_t",
    );
    expect_ok(
      fx.worker.exec("SET lock_timeout = '50ms'"),
      "worker timeout",
    );
    expect_ok(
      exec_shared(&mut fx.session, "SET lock_timeout = '50ms'").await,
      "main timeout",
    );

    // First autocommit SELECT writes zero durable lock rows (zero commits).
    let commit_before = fx.client.commit_call_cnt();
    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM ro_t WHERE id = 1").await?,
      "42"
    );
    assert_eq!(fx.client.commit_call_cnt(), commit_before);

    // Warm empty-scope cache avoids both durable writes and lock prefix scans.
    let commit_before = fx.client.commit_call_cnt();
    let scan_before = fx.client.scan_call_cnt();
    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM ro_t WHERE id = 1").await?,
      "42"
    );
    assert_eq!(fx.client.commit_call_cnt(), commit_before);
    assert_eq!(fx.client.scan_call_cnt(), scan_before);

    // Concurrent ACCESS EXCLUSIVE held by the main session still blocks worker SELECT.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin exclusive",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE ro_t IN ACCESS EXCLUSIVE MODE").await,
      "lock exclusive",
    );
    expect_sqlstate(
      fx.worker.exec("SELECT v FROM ro_t WHERE id = 1"),
      "55P03",
      "autocommit SELECT must conflict with ACCESS EXCLUSIVE",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback exclusive",
    );

    // After release, autocommit SELECT succeeds with zero lock writes again.
    let commit_before = fx.client.commit_call_cnt();
    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM ro_t WHERE id = 1").await?,
      "42"
    );
    assert_eq!(fx.client.commit_call_cnt(), commit_before);

    // Explicit transaction SELECT still acquires durable ACCESS SHARE blocking DDL/exclusive.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin explicit ro",
    );
    assert_eq!(
      query_cell(&mut fx.session, "SELECT v FROM ro_t WHERE id = 1").await?,
      "42"
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin");
    expect_sqlstate(
      fx.worker
        .exec("LOCK TABLE ro_t IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "55P03",
      "explicit SELECT must still hold durable ACCESS SHARE",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback");
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback explicit ro",
    );

    // SELECT ... FOR UPDATE still writes durable lock rows.
    let commit_before = fx.client.commit_call_cnt();
    assert_eq!(
      query_cell(
        &mut fx.session,
        "SELECT v FROM ro_t WHERE id = 1 FOR UPDATE",
      )
      .await?,
      "42"
    );
    assert!(fx.client.commit_call_cnt() > commit_before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
