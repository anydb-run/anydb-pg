//! Point read/write fast paths: statement snapshots and single-key updates.

use std::{cell::RefCell, collections::VecDeque, error, mem, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EngineCtx, QueryOutcome, SessionHandle, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use support::SimEngine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Phase of one prewrite reaching the forwarding client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrewritePhase {
  /// Catalog mutation, including durable table-lock acquire and release.
  TableLock,
  /// Data transaction prewrite.
  Data,
}

/// Fault injection and phase trace state shared by all clones of one client.
#[derive(Default)]
struct PrewriteProbe {
  /// Prewrite phases observed in call order.
  phase_li: Vec<PrewritePhase>,
  /// One-shot failures consumed by the next data prewrites.
  error_li: VecDeque<KvError>,
}

/// Forwarding simulator client with request-source-filtered prewrite faults.
#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  probe: Rc<RefCell<PrewriteProbe>>,
}

impl FaultClient {
  /// Arms one failure for the next data prewrite.
  fn arm_data_prewrite_error(&self, err: KvError) {
    self.probe.borrow_mut().error_li.push_back(err);
  }

  /// Returns and clears the recorded prewrite phase sequence.
  fn take_phase_li(&self) -> Vec<PrewritePhase> {
    mem::take(&mut self.probe.borrow_mut().phase_li)
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let phase = if req.request_source.as_deref() == Some("internal_catalog") {
      PrewritePhase::TableLock
    } else {
      PrewritePhase::Data
    };
    let fault = {
      let mut probe = self.probe.borrow_mut();
      probe.phase_li.push(phase);
      (phase == PrewritePhase::Data)
        .then(|| probe.error_li.pop_front())
        .flatten()
    };
    if let Some(err) = fault {
      return Err(err);
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_byte(req, byte_max).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

/// Builds one single-core engine over the forwarding simulator client so a
/// test can fail data prewrites without consuming durable table-lock retries.
async fn shared_retry_session()
-> Result<(FaultClient, MockCluster, SessionHandle<FaultClient>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let client = FaultClient {
    inner: MockTiKvClient::new(cluster.clone(), keyspace),
    probe: Rc::new(RefCell::new(PrewriteProbe::default())),
  };
  let engine = Rc::new(EngineCtx::from_backend(client.clone(), &cfg)?);
  let (org, db, role) = engine
    .seed("r7e28_org", "r7e28_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let bypass_rls = auth.is_superuser;
  let session = SessionHandle::new(engine, auth, bypass_rls);
  Ok((client, cluster, session))
}

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn autocommit_read_committed_sees_the_latest_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE snap_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO snap_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let first = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE snap_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // Each autocommit statement pins the timestamp of the transaction it just
    // opened, so the next statement observes the concurrent commit.
    let second = sql(
      reader
        .execute("SELECT v FROM snap_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn explicit_read_committed_refreshes_at_each_statement_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut reader = instance.session()?;
    let mut writer = instance.session()?;

    sql(
      reader
        .execute("CREATE TABLE stmt_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      reader
        .execute("INSERT INTO stmt_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(reader.execute("BEGIN").await)?;
    let first = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&first, 0, 0), "alpha");

    sql(
      writer
        .execute("UPDATE stmt_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;

    // The statement snapshot ends with the previous statement, so the next
    // one reads the latest commit inside the same transaction.
    let second = sql(
      reader
        .execute("SELECT v FROM stmt_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&second, 0, 0), "beta");
    sql(reader.execute("COMMIT").await)?;
    Ok(())
  })
}

#[test]
fn point_select_applies_the_full_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE point_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO point_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let hit = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'alpha'")
        .await,
    )?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");
    assert_eq!(cell(&hit, 0, 1), "alpha");

    let miss = sql(
      session
        .execute("SELECT id, v FROM point_probe WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert!(miss.row_li.is_empty());
    Ok(())
  })
}

#[test]
fn point_select_in_list_limit_and_projection_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE multi_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO multi_probe VALUES (1, 10), (2, 20), (3, 30)")
        .await,
    )?;

    // An `IN` list resolves to several points, `LIMIT 1` truncates the result
    // and the arithmetic projection is evaluated against each decoded row.
    let limited = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 2) LIMIT 1")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 1);
    assert_eq!(cell(&limited, 0, 0), "11");

    let all = sql(
      session
        .execute("SELECT id + v FROM multi_probe WHERE id IN (1, 3)")
        .await,
    )?;
    assert_eq!(all.row_li.len(), 2);
    assert_eq!(cell(&all, 0, 0), "11");
    assert_eq!(cell(&all, 1, 0), "33");
    Ok(())
  })
}

#[test]
fn composite_primary_key_point_update_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE comp_probe (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_probe VALUES (1, 1, 'alpha'), (2, 2, 'other')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE comp_probe SET v = 'beta' WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM comp_probe WHERE a = 1 AND b = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn duplicate_insert_in_one_transaction_reports_unique_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE dupe_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("INSERT INTO dupe_probe VALUES (1, 'alpha')")
        .await,
    )?;
    // The second insert collides with this transaction's own overlay, so the
    // fast path rejects it without a remote conflict probe.
    let err = session
      .execute("INSERT INTO dupe_probe VALUES (1, 'beta')")
      .await
      .err()
      .ok_or_else(|| String::from("duplicate insert must fail"))?;
    assert_eq!(err.sqlstate, "23505");
    sql(session.execute("ROLLBACK").await)?;
    Ok(())
  })
}

#[test]
fn point_select_and_update_use_durable_table_lock_protocol() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE lock_io_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_io_probe VALUES (1, 'alpha')")
        .await,
    )?;
    let cluster = instance.engine().sim_cluster().expect("mock engine");

    let prewrite_before = cluster.prewrite_call_cnt();
    let scan_before = cluster.scan_call_cnt();
    let selected = sql(
      session
        .execute("SELECT v FROM lock_io_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&selected, 0, 0), "alpha");
    // An autocommit point read now acquires and releases one durable holder
    // row through the table-lock protocol.
    assert_eq!(cluster.prewrite_call_cnt() - prewrite_before, 2);
    assert_eq!(cluster.scan_call_cnt() - scan_before, 3);

    let prewrite_before = cluster.prewrite_call_cnt();
    let scan_before = cluster.scan_call_cnt();
    let updated = sql(
      session
        .execute("UPDATE lock_io_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // Durable lock acquire, the single data prewrite, and durable lock release.
    assert_eq!(cluster.prewrite_call_cnt() - prewrite_before, 3);
    assert_eq!(cluster.scan_call_cnt() - scan_before, 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_update_autocommit_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE fast_update (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO fast_update VALUES (1, 'alpha')")
        .await,
    )?;

    let prewrite_before = instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .prewrite_call_cnt();
    let commit_before = instance
      .engine()
      .sim_cluster()
      .expect("mock engine")
      .commit_call_cnt();
    let updated = sql(
      session
        .execute("UPDATE fast_update SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // The durable table lock acquires and releases one holder row around the
    // single one-phase data commit.
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .prewrite_call_cnt()
        - prewrite_before,
      3
    );
    assert_eq!(
      instance
        .engine()
        .sim_cluster()
        .expect("mock engine")
        .commit_call_cnt()
        - commit_before,
      0
    );

    let row = sql(
      session
        .execute("SELECT v FROM fast_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_rejects_a_not_null_violation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE not_null_probe (id int4 PRIMARY KEY, v text NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO not_null_probe VALUES (1, 'alpha')")
        .await,
    )?;

    let err = session
      .execute("UPDATE not_null_probe SET v = NULL WHERE id = 1")
      .await
      .err()
      .ok_or_else(|| String::from("UPDATE NULL should fail"))?;
    assert_eq!(err.sqlstate, "23502");
    let row = sql(
      session
        .execute("SELECT v FROM not_null_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "alpha");
    Ok(())
  })
}

#[test]
fn point_update_predicate_mismatch_updates_zero_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE update_miss (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO update_miss VALUES (1, 'keep')")
        .await,
    )?;

    let skipped = sql(
      session
        .execute("UPDATE update_miss SET v = 'ignored' WHERE id = 1 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let row = sql(
      session
        .execute("SELECT v FROM update_miss WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "keep");
    Ok(())
  })
}

#[test]
fn point_update_with_scalar_subquery_uses_the_generic_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE subquery_update (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO subquery_update VALUES (1, 1)")
        .await,
    )?;

    // A scalar subquery in SET must be evaluated by the generic executor
    // instead of being written as the unevaluated slot NULL.
    let set_updated = sql(
      session
        .execute("UPDATE subquery_update SET v = (SELECT 99) WHERE id = 1")
        .await,
    )?;
    assert_eq!(set_updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "99");

    // A scalar subquery in WHERE must be evaluated rather than treated as a
    // false predicate that silently skips the row.
    let where_updated = sql(
      session
        .execute("UPDATE subquery_update SET v = 7 WHERE id = 1 AND v = (SELECT 99)")
        .await,
    )?;
    assert_eq!(where_updated.tag, "UPDATE 1");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "7");

    let skipped = sql(
      session
        .execute("UPDATE subquery_update SET v = 8 WHERE id = 1 AND v = (SELECT 10)")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let row = sql(
      session
        .execute("SELECT v FROM subquery_update WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "7");
    Ok(())
  })
}

#[test]
fn point_update_explicit_transaction_locks_and_commits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE explicit_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO explicit_probe VALUES (1, 'alpha')")
        .await,
    )?;

    sql(session.execute("BEGIN").await)?;
    let updated = sql(
      session
        .execute("UPDATE explicit_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let inside = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&inside, 0, 0), "beta");
    sql(session.execute("COMMIT").await)?;

    let after = sql(
      session
        .execute("SELECT v FROM explicit_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&after, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_a_prewrite_conflict_pessimistically() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, cluster, mut session) = shared_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE conflict_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO conflict_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The first optimistic prewrite conflicts; the pessimistic retry then
    // locks the row and commits, so the statement still reports one row.
    let _ = client.take_phase_li();
    let lock_call_before = cluster.lock_call_cnt();
    client.arm_data_prewrite_error(KvError::Conflict);
    let updated = sql(
      session
        .execute("UPDATE conflict_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    // Durable lock acquire brackets the optimistic data conflict and the
    // pessimistic retry, then durable lock release follows the commit.
    assert_eq!(
      client.take_phase_li(),
      vec![
        PrewritePhase::TableLock,
        PrewritePhase::Data,
        PrewritePhase::Data,
        PrewritePhase::TableLock,
      ]
    );
    // One pessimistic row lock for the retry; the table lock is durable.
    assert_eq!(cluster.lock_call_cnt() - lock_call_before, 1);

    let row = sql(
      session
        .execute("SELECT v FROM conflict_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");
    Ok(())
  })
}

#[test]
fn point_update_retries_transient_conflicts_without_losing_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, cluster, mut session) = shared_retry_session().await?;

    sql(
      session
        .execute("CREATE TABLE retry_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO retry_probe VALUES (1, 'alpha')")
        .await,
    )?;

    // The optimistic attempt and the first two pessimistic attempts fail, so
    // the bounded retry loop must recover and still apply exactly one update.
    run_data_prewrite_retry(
      &client,
      &cluster,
      &mut session,
      "deadlock",
      [KvError::Deadlock, KvError::Deadlock, KvError::Deadlock],
    )
    .await?;
    run_data_prewrite_retry(
      &client,
      &cluster,
      &mut session,
      "expired",
      [
        KvError::CommitTsExpired,
        KvError::CommitTsExpired,
        KvError::CommitTsExpired,
      ],
    )
    .await?;
    // A conflict surfaces as `Serialization` from the optimistic commit.
    run_data_prewrite_retry(
      &client,
      &cluster,
      &mut session,
      "serialization",
      [KvError::Conflict, KvError::Conflict, KvError::Conflict],
    )
    .await?;

    let row = sql(
      session
        .execute("SELECT v FROM retry_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "serialization");
    Ok(())
  })
}

/// Applies one update whose first three data prewrites fail and checks that
/// the optimistic-to-pessimistic fallback retried only the data phase.
async fn run_data_prewrite_retry(
  client: &FaultClient,
  cluster: &MockCluster,
  session: &mut SessionHandle<FaultClient>,
  value: &str,
  error_li: [KvError; 3],
) -> Result<(), Box<dyn error::Error>> {
  let _ = client.take_phase_li();
  let lock_call_before = cluster.lock_call_cnt();
  for error in error_li {
    client.arm_data_prewrite_error(error);
  }
  let updated = sql(
    session
      .execute(&format!(
        "UPDATE retry_probe SET v = '{value}' WHERE id = 1"
      ))
      .await,
  )?;
  assert_eq!(updated.tag, "UPDATE 1");
  // Durable table-lock acquire and release bracket one failed optimistic data
  // prewrite and three pessimistic data prewrites.
  assert_eq!(
    client.take_phase_li(),
    vec![
      PrewritePhase::TableLock,
      PrewritePhase::Data,
      PrewritePhase::Data,
      PrewritePhase::Data,
      PrewritePhase::Data,
      PrewritePhase::TableLock,
    ]
  );
  // Three pessimistic row locks; the table lock is durable.
  assert_eq!(cluster.lock_call_cnt() - lock_call_before, 3);
  assert_eq!(cluster.lock_cnt(), 0);
  Ok(())
}

#[test]
fn point_update_lock_and_refresh_keeps_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE lock_probe (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO lock_probe VALUES (1, 'alpha'), (2, 'keep')")
        .await,
    )?;

    let updated = sql(
      session
        .execute("UPDATE lock_probe SET v = 'beta' WHERE id = 1")
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");

    let row = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 1")
        .await,
    )?;
    assert_eq!(cell(&row, 0, 0), "beta");

    // A predicate that does not hold on the locked row must update nothing.
    let skipped = sql(
      session
        .execute("UPDATE lock_probe SET v = 'gamma' WHERE id = 2 AND v = 'missing'")
        .await,
    )?;
    assert_eq!(skipped.tag, "UPDATE 0");
    let kept = sql(
      session
        .execute("SELECT v FROM lock_probe WHERE id = 2")
        .await,
    )?;
    assert_eq!(cell(&kept, 0, 0), "keep");
    Ok(())
  })
}
