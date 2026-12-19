//! Regression coverage for `r7e11`: cross-core `LOCK TABLE` coordination,
//! the eight-mode compatibility matrix, NOWAIT, savepoints, DML and DDL
//! conflict detection and lock waits.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::MeshLockWake;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use ddl_error::run_err;
use ddl_query::run;
use hio::{
  BlockingHandle, MockRuntime,
  chan::{MRx, MTx, Rx, mpmc, mpsc},
  spawn_blocking,
  time::sleep,
};
use hio_sync::AbortSource;
use support::SimEngine;

use crate::{
  ddl_error, ddl_query,
  shared_mock::{GateHandle, GatePoint, SharedMockClient},
  support,
};

/// Capacity-1 blocking sender.
type OneTx<T> = MTx<mpmc::Ring<T>>;
/// Capacity-1 blocking receiver.
type OneRx<T> = MRx<mpmc::Ring<T>>;
/// Single-producer command sender.
type CmdTx<T> = MTx<mpsc::Ring<T>>;
/// Single-producer command receiver.
type CmdRx<T> = Rx<mpsc::Ring<T>>;

/// Builds a capacity-1 blocking channel.
fn one_channel<T: Send>() -> (OneTx<T>, OneRx<T>) {
  mpmc::bounded_block(1)
}

/// Builds a blocking single-producer command channel.
fn cmd_channel<T: Send>() -> (CmdTx<T>, CmdRx<T>) {
  mpsc::bounded_block(8)
}

type TestResult = Result<(), Box<dyn error::Error>>;
type Session = EmbedSqlSession<MockTiKvClient>;
type SharedSession = EmbedSqlSession<SharedMockClient>;
type SqlResult = Result<(), (String, String)>;

/// One command sent to the worker-thread session.
enum WorkerCmd {
  /// Arm a gate on the worker thread and return its handle.
  ArmGate(GatePoint, usize, OneTx<GateHandle>),
  /// Execute one SQL string and return its result.
  Exec(String, OneTx<SqlResult>),
}

/// Worker-thread session and its command channel.
struct WorkerPeer {
  /// Command sender; dropping it stops the worker loop.
  tx: Option<CmdTx<WorkerCmd>>,
  /// Signalled after the worker loop exits.
  done_rx: Option<OneRx<()>>,
  /// Blocking job handle kept until the worker exits.
  _handle: Option<BlockingHandle<()>>,
}

impl WorkerPeer {
  /// Runs one SQL string on the worker thread and waits for its result.
  fn exec(&self, sql: &str) -> SqlResult {
    self
      .start_exec(sql)
      .recv_timeout(Duration::from_secs(10))
      .expect("worker command timed out")
  }

  /// Starts one SQL string on the worker thread without waiting.
  fn start_exec(&self, sql: &str) -> OneRx<SqlResult> {
    let (tx, rx) = one_channel();
    if self
      .tx
      .as_ref()
      .expect("worker closed")
      .send(WorkerCmd::Exec(sql.to_owned(), tx))
      .is_err()
    {
      panic!("worker send failed");
    }
    rx
  }

  /// Arms a gate on the worker thread for the next matching call.
  fn arm_gate(&self, point: GatePoint, skip: usize) -> GateHandle {
    let (tx, rx) = one_channel();
    if self
      .tx
      .as_ref()
      .expect("worker closed")
      .send(WorkerCmd::ArmGate(point, skip, tx))
      .is_err()
    {
      panic!("worker send failed");
    }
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

/// Main-thread session plus the independent worker-thread session sharing one cluster.
struct ThreadFixture {
  /// Session on the test thread (node 1).
  session: SharedSession,
  /// Client shared by both threads.
  client: SharedMockClient,
  /// Independent worker thread (node 2).
  worker: WorkerPeer,
}

/// Executes one SQL statement and flattens any diagnostic to owned strings.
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

/// Asserts that a SQL result failed with `sqlstate`.
fn expect_sqlstate(res: SqlResult, sqlstate: &str, label: &str) {
  match res {
    Err((code, message)) => assert_eq!(code, sqlstate, "{label}: {message}"),
    Ok(()) => panic!("expected {sqlstate} for {label}"),
  }
}

/// Asserts that a SQL result succeeded.
fn expect_ok(res: SqlResult, label: &str) {
  if let Err((code, message)) = res {
    panic!("expected success for {label}: {code} {message}");
  }
}

/// Spawns the worker thread with its own engine node over the shared cluster.
fn spawn_worker(client: SharedMockClient, cfg: AnyDbConfig) -> WorkerPeer {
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
        let engine = EngineCtx::from_backend_with_wake(client.clone(), &cfg, 2, Rc::new(wake))
          .map_err(|err| err.to_string())?;
        let engine = Rc::new(engine);
        let (org, db, role) = engine
          .seed("r7e22_org", "r7e22_db", "alice", TimeoutCeiling::default())
          .await
          .map_err(|err| err.to_string())?;
        let auth = auth_lookup(org, db, role).identity.clone();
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

/// Builds the main-thread engine/session and spawns the worker thread.
async fn thread_fixture() -> Result<ThreadFixture, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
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
    .seed("r7e22_org", "r7e22_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity.clone();
  let session = EmbedSqlSession::new(engine, auth);
  let worker = spawn_worker(client.clone(), cfg);
  Ok(ThreadFixture {
    session,
    client,
    worker,
  })
}

const MODES: [&str; 8] = [
  "ACCESS SHARE",
  "ROW SHARE",
  "ROW EXCLUSIVE",
  "SHARE UPDATE EXCLUSIVE",
  "SHARE",
  "SHARE ROW EXCLUSIVE",
  "EXCLUSIVE",
  "ACCESS EXCLUSIVE",
];

const CONFLICT: [[bool; 8]; 8] = [
  [false, false, false, false, false, false, false, true],
  [false, false, false, false, false, false, true, true],
  [false, false, false, false, true, true, true, true],
  [false, false, false, true, true, true, true, true],
  [false, false, true, true, false, true, true, true],
  [false, false, true, true, true, true, true, true],
  [false, true, true, true, true, true, true, true],
  [true, true, true, true, true, true, true, true],
];

async fn cross_core_pair() -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    Rc<EngineCtx<MockTiKvClient>>,
    Session,
    Session,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let core_a = Rc::new(support::mock_engine(&cfg)?);
  let core_b = Rc::new(core_a.clone_core(&cfg)?);
  let (org, db, role) = core_a
    .seed("r7e11_org", "r7e11_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity.clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&core_a), auth.clone());
  let s2 = EmbedSqlSession::new(Rc::clone(&core_b), auth);
  Ok((core_a, core_b, s1, s2))
}

#[test]
fn cross_core_lock_matrix_blocks_nowait_for_every_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    for (held_rank, held) in MODES.iter().enumerate() {
      run(&mut s1, "BEGIN").await?;
      run(&mut s1, &format!("LOCK TABLE t IN {held} MODE")).await?;
      for (want_rank, want) in MODES.iter().enumerate() {
        run(&mut s2, "BEGIN").await?;
        let sql = format!("LOCK TABLE t IN {want} MODE NOWAIT");
        if CONFLICT[held_rank][want_rank] {
          let err = run_err(&mut s2, &sql).await?;
          assert_eq!(err.sqlstate, "55P03", "held {held}, want {want}");
        } else {
          run(&mut s2, &sql).await?;
        }
        run(&mut s2, "ROLLBACK").await?;
      }
      run(&mut s1, "ROLLBACK").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_mode_holder_union_blocks_third_party_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    for (first_rank, second_rank) in [(2_usize, 4_usize), (4_usize, 2_usize)] {
      run(&mut s1, "BEGIN").await?;
      run(
        &mut s1,
        &format!("LOCK TABLE t IN {} MODE", MODES[first_rank]),
      )
      .await?;
      run(
        &mut s1,
        &format!("LOCK TABLE t IN {} MODE", MODES[second_rank]),
      )
      .await?;
      for (want_rank, want) in MODES.iter().enumerate() {
        run(&mut s2, "BEGIN").await?;
        let sql = format!("LOCK TABLE t IN {want} MODE NOWAIT");
        let expected = CONFLICT[first_rank][want_rank] || CONFLICT[second_rank][want_rank];
        if expected {
          let err = run_err(&mut s2, &sql).await?;
          assert_eq!(
            err.sqlstate, "55P03",
            "first={first_rank} second={second_rank} want={want}"
          );
        } else {
          run(&mut s2, &sql).await?;
        }
        run(&mut s2, "ROLLBACK").await?;
      }
      run(&mut s1, "COMMIT").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn savepoint_rollback_removes_only_new_modes_from_holder_bitset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN ROW EXCLUSIVE MODE").await?;
    run(&mut s1, "LOCK TABLE t IN SHARE MODE").await?;
    run(&mut s1, "SAVEPOINT s").await?;
    run(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE").await?;
    run(&mut s1, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await?;
    run(&mut s1, "ROLLBACK TO SAVEPOINT s").await?;

    run(&mut s2, "BEGIN").await?;
    // ACCESS SHARE succeeds only after ACCESS EXCLUSIVE was dropped.
    run(&mut s2, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT").await?;
    // ROW SHARE succeeds only after EXCLUSIVE was dropped.
    run(&mut s2, "LOCK TABLE t IN ROW SHARE MODE NOWAIT").await?;
    // SHARE still conflicts with the outer ROW EXCLUSIVE and SHARE modes.
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN SHARE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN ROW EXCLUSIVE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "COMMIT").await?;

    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run(&mut s2, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_lock_wait_wakes_on_release() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE").await?;
    run(&mut s2, "BEGIN").await?;

    let release = async {
      sleep(Duration::from_millis(10)).await;
      run(&mut s1, "COMMIT").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let acquire = async {
      run(&mut s2, "LOCK TABLE t IN ACCESS SHARE MODE").await?;
      run(&mut s2, "ROLLBACK").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let (release_res, acquire_res) = hio::join(release, acquire).await;
    release_res?;
    acquire_res?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn savepoint_rollback_releases_and_downgrades_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    run(&mut s1, "CREATE TABLE u (id int4)").await?;
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN SHARE MODE").await?;
    run(&mut s1, "SAVEPOINT s").await?;
    run(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE").await?;
    run(&mut s1, "LOCK TABLE u IN EXCLUSIVE MODE").await?;
    run(&mut s1, "ROLLBACK TO SAVEPOINT s").await?;

    run(&mut s2, "BEGIN").await?;
    // u's lock was acquired only inside the rolled-back savepoint.
    run(&mut s2, "LOCK TABLE u IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run(&mut s2, "ROLLBACK").await?;
    // t keeps its outer SHARE, so ACCESS SHARE succeeds and EXCLUSIVE blocks.
    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT").await?;
    let err = run_err(&mut s2, "LOCK TABLE t IN EXCLUSIVE MODE NOWAIT").await?;
    assert_eq!(err.sqlstate, "55P03");
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "COMMIT").await?;

    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run(&mut s2, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dml_and_ddl_conflict_with_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    run(&mut s2, "SET lock_timeout = '50ms'").await?;

    // LOCK TABLE blocks DML and DDL on the other core.
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await?;
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "INSERT INTO t VALUES (1)").await?.sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    // The autocommit path checks the same conflict without writing a holder row.
    assert_eq!(
      run_err(&mut s2, "INSERT INTO t VALUES (1)").await?.sqlstate,
      "55P03"
    );
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "ALTER TABLE t ADD COLUMN c int4")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "ROLLBACK").await?;

    // DML holds its implicit table lock until the transaction ends.
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "INSERT INTO t VALUES (2)").await?;
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN SHARE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "COMMIT").await?;

    // A read holds ACCESS SHARE until commit and blocks ALTER TABLE.
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "SELECT * FROM t").await?;
    run(&mut s2, "BEGIN").await?;
    assert_eq!(
      run_err(&mut s2, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT")
        .await?
        .sqlstate,
      "55P03"
    );
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "COMMIT").await?;

    // Without a holder the same statements succeed.
    run(&mut s2, "BEGIN").await?;
    run(&mut s2, "INSERT INTO t VALUES (3)").await?;
    run(&mut s2, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lock_timeout_reports_lock_not_available() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_core_a, _core_b, mut s1, mut s2) = cross_core_pair().await?;
    run(&mut s1, "CREATE TABLE t (id int4)").await?;
    run(&mut s1, "BEGIN").await?;
    run(&mut s1, "LOCK TABLE t IN EXCLUSIVE MODE").await?;
    run(&mut s2, "SET lock_timeout = '30ms'").await?;
    run(&mut s2, "BEGIN").await?;
    let err = run_err(&mut s2, "LOCK TABLE t IN SHARE MODE").await?;
    assert_eq!(err.sqlstate, "55P03");
    run(&mut s2, "ROLLBACK").await?;
    run(&mut s1, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_lock_blocks_autocommit_statements() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE u (id int4)").await,
      "create u",
    );
    expect_ok(
      fx.worker.exec("SET lock_timeout = '50ms'"),
      "worker timeout",
    );

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await,
      "lock t",
    );
    for sql in [
      "INSERT INTO t VALUES (1)",
      "UPDATE t SET id = 2",
      "DELETE FROM t",
      "SELECT * FROM t",
      "ALTER TABLE t ADD COLUMN c int4",
    ] {
      expect_sqlstate(fx.worker.exec(sql), "55P03", sql);
    }
    expect_ok(exec_shared(&mut fx.session, "ROLLBACK").await, "rollback t");

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin u");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE u IN ACCESS EXCLUSIVE MODE").await,
      "lock u",
    );
    for sql in [
      "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)",
      "SELECT (SELECT count(*) FROM u)",
      "UPDATE t SET id = id + 1 WHERE EXISTS (SELECT 1 FROM u)",
      "DELETE FROM t WHERE id IN (SELECT id FROM u)",
    ] {
      expect_sqlstate(fx.worker.exec(sql), "55P03", sql);
    }
    expect_ok(exec_shared(&mut fx.session, "ROLLBACK").await, "rollback u");

    expect_ok(
      fx.worker.exec("SELECT * FROM t"),
      "worker select after release",
    );
    expect_ok(
      fx.worker.exec("INSERT INTO t VALUES (1)"),
      "worker insert after release",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_partition_only_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    for sql in [
      "CREATE TABLE p (k int8, v int8) PARTITION BY RANGE (k)",
      "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
      "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
    ] {
      expect_ok(exec_shared(&mut fx.session, sql).await, sql);
    }
    expect_ok(
      fx.worker.exec("SET lock_timeout = '50ms'"),
      "worker timeout",
    );

    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin only");
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE ONLY p IN ACCESS EXCLUSIVE MODE",
      )
      .await,
      "lock only p",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin only");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE p1 IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker p1 under only",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback only");
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback only",
    );

    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin propagate",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE p IN ACCESS EXCLUSIVE MODE").await,
      "lock propagate p",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin p1 propagate");
    expect_sqlstate(
      fx.worker.exec("LOCK TABLE p1 IN ACCESS SHARE MODE NOWAIT"),
      "55P03",
      "worker p1 propagated",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback p1 propagate");
    expect_ok(fx.worker.exec("BEGIN"), "worker begin p2 propagate");
    expect_sqlstate(
      fx.worker.exec("LOCK TABLE p2 IN ACCESS SHARE MODE NOWAIT"),
      "55P03",
      "worker p2 propagated",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback p2 propagate");
    expect_sqlstate(
      fx.worker.exec("INSERT INTO p1 VALUES (1, 1)"),
      "55P03",
      "worker insert partition child",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback propagate",
    );

    expect_ok(fx.worker.exec("BEGIN"), "worker begin after");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE p1 IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker p1 after release",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback after");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_autocommit_holder_blocks_lock_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );
    expect_ok(
      exec_shared(&mut fx.session, "INSERT INTO t VALUES (1)").await,
      "seed t",
    );
    // Warm the worker catalog so the gate only sees the data scan.
    expect_ok(fx.worker.exec("SET lock_timeout = '50ms'"), "worker warmup");

    // A running autocommit SELECT must register its ACCESS SHARE holder row.
    let gate = fx.worker.arm_gate(GatePoint::Scan, 1);
    let rx = fx.worker.start_exec("SELECT * FROM t");
    if !gate.wait_entered(Duration::from_secs(5)) {
      gate.release();
      return Err("autocommit SELECT never reached scan".into());
    }
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin select");
    let lock_res = exec_shared(
      &mut fx.session,
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    )
    .await;
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback select",
    );
    gate.release();
    let select_res = rx
      .recv_timeout(Duration::from_secs(10))
      .map_err(|err| format!("gated select timed out: {err}"))?;
    expect_sqlstate(lock_res, "55P03", "lock blocks running autocommit select");
    expect_ok(select_res, "gated select");
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin select released",
    );
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "select holder released",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback select released",
    );

    // A running autocommit INSERT must also hold its ROW EXCLUSIVE row.
    let gate = fx.worker.arm_gate(GatePoint::Prewrite, 1);
    let rx = fx.worker.start_exec("INSERT INTO t VALUES (2)");
    if !gate.wait_entered(Duration::from_secs(5)) {
      gate.release();
      let res = rx
        .recv_timeout(Duration::from_secs(10))
        .map_err(|err| format!("gated insert timed out: {err}"))?;
      return Err(format!("autocommit INSERT never reached gated write: {res:?}").into());
    }
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin insert");
    let lock_res = exec_shared(
      &mut fx.session,
      "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
    )
    .await;
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback insert",
    );
    gate.release();
    let insert_res = rx
      .recv_timeout(Duration::from_secs(10))
      .map_err(|err| format!("gated insert timed out: {err}"))?;
    expect_sqlstate(lock_res, "55P03", "lock blocks running autocommit insert");
    expect_ok(insert_res, "gated insert");
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin insert released",
    );
    expect_ok(
      exec_shared(
        &mut fx.session,
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT",
      )
      .await,
      "insert holder released",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback insert released",
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_thread_savepoint_and_release_failure_cleanup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = thread_fixture().await?;
    expect_ok(
      exec_shared(&mut fx.session, "CREATE TABLE t (id int4)").await,
      "create t",
    );

    // Normal savepoint rollback downgrades the durable row seen by the peer.
    expect_ok(exec_shared(&mut fx.session, "BEGIN").await, "begin sp");
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN SHARE MODE").await,
      "lock share",
    );
    expect_ok(
      exec_shared(&mut fx.session, "SAVEPOINT s").await,
      "savepoint s",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN EXCLUSIVE MODE").await,
      "lock exclusive",
    );
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK TO SAVEPOINT s").await,
      "rollback to s",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin sp");
    expect_ok(
      fx.worker.exec("LOCK TABLE t IN ACCESS SHARE MODE NOWAIT"),
      "worker access share after downgrade",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback sp");
    expect_ok(
      exec_shared(&mut fx.session, "ROLLBACK").await,
      "rollback sp",
    );

    // A failed savepoint downgrade still restores local state and retries the
    // durable downgrade on the next statement.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin sp fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS SHARE MODE").await,
      "lock access share",
    );
    expect_ok(
      exec_shared(&mut fx.session, "SAVEPOINT s").await,
      "savepoint fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN SHARE MODE").await,
      "lock share fault",
    );
    fx.client.arm_fault_current(GatePoint::Prewrite);
    let rollback_res = exec_shared(&mut fx.session, "ROLLBACK TO SAVEPOINT s").await;
    assert!(
      rollback_res.is_err(),
      "injected downgrade failure must surface"
    );
    expect_ok(
      exec_shared(&mut fx.session, "SELECT 1").await,
      "retry downgrade flush",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin downgraded");
    expect_ok(
      fx.worker.exec("LOCK TABLE t IN ROW EXCLUSIVE MODE NOWAIT"),
      "worker row exclusive after failed downgrade retry",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback downgraded");
    expect_ok(
      exec_shared(&mut fx.session, "COMMIT").await,
      "commit sp fault",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin committed");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker after savepoint commit",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback committed");

    // A release that fails at commit and again at the next flush must stay
    // staged instead of being dropped on the failed flush.
    expect_ok(
      exec_shared(&mut fx.session, "BEGIN").await,
      "begin release fault",
    );
    expect_ok(
      exec_shared(&mut fx.session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await,
      "lock release fault",
    );
    fx.client.arm_fault_current(GatePoint::Prewrite);
    fx.client.arm_fault_current(GatePoint::Prewrite);
    let commit_res = exec_shared(&mut fx.session, "COMMIT").await;
    assert!(
      commit_res.is_err(),
      "injected release failure at commit must surface"
    );
    let flush_res = exec_shared(&mut fx.session, "SELECT 1").await;
    assert!(flush_res.is_err(), "injected retry failure must surface");
    expect_ok(
      exec_shared(&mut fx.session, "SELECT 1").await,
      "second retry succeeds",
    );
    expect_ok(fx.worker.exec("BEGIN"), "worker begin release retry");
    expect_ok(
      fx.worker
        .exec("LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT"),
      "worker after release retry",
    );
    expect_ok(fx.worker.exec("ROLLBACK"), "worker rollback release retry");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
