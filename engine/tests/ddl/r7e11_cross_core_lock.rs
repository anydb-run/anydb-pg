//! Regression coverage for `r7e11`: cross-core `LOCK TABLE` coordination,
//! the eight-mode compatibility matrix, NOWAIT, savepoints, DML and DDL
//! conflict detection and lock waits.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use ddl_error::run_err;
use ddl_query::run;
use hio::{BlockingHandle, MockRuntime, spawn_blocking};
use hio_chan::{MRx, MTx, Rx, mpmc, mpsc};
use hio_exec::sleep;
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
type Session = EmbedSqlSession<ScopedMemKvStore>;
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

/// Builds the main-thread engine/session and spawns the worker thread.
async fn thread_fixture() -> Result<ThreadFixture, Box<dyn error::Error>> {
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
    .seed("r7e22_org", "r7e22_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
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
    Rc<EngineCtx<ScopedMemKvStore>>,
    Rc<EngineCtx<ScopedMemKvStore>>,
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
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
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
    let (_core_a, core_b, mut s1, mut s2) = cross_core_pair().await?;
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
    // `cross_core_pair` has no CDC loop; sync `core_b` after `ACCESS EXCLUSIVE`
    // bumped `t`'s descriptor `table_version`.
    let auth_b = s2.auth().clone();
    let org_b = OrgId::new(auth_b.tenant_id.get());
    let db_b = DatabaseId::new(auth_b.db_id.get());
    core_b.mark_db_stale(org_b, db_b, 0, None);
    core_b
      .ensure_db_loaded(org_b, db_b, TimeoutBudget::empty())
      .await?;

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

#[path = "r7e11_cross_core_lock/cross_thread.rs"]
mod cross_thread;
