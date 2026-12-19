//! r11k3: transaction rollback drains a queued unconfirmed table-lock
//! application so the node stays online and another session takes the lock.

use std::{cell::Cell, error, rc::Rc, time::{Duration, Instant}};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Catalog, SYS_ADVISORY_LOCK, table_boundary, table_prefix_with,
};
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
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, time::sleep};
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Fault injected into one table-lock application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
  /// No fault armed.
  None,
  /// Commit response is lost and the first cancel cleanup fails.
  CommitLostCleanupFail,
}

/// Mock client that loses one commit response and one cleanup read.
#[derive(Clone)]
struct HookClient {
  inner: MockTiKvClient,
  fault: Rc<Cell<Fault>>,
  fail_probe: Rc<Cell<bool>>,
  fail_release_get: Rc<Cell<bool>>,
}

impl HookClient {
  fn new(cluster: &MockCluster, keyspace: KeyspaceCodec) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster.clone(), keyspace),
      fault: Rc::new(Cell::new(Fault::None)),
      fail_probe: Rc::new(Cell::new(false)),
      fail_release_get: Rc::new(Cell::new(false)),
    }
  }

  fn on_committed(&self) -> KvResult<()> {
    match self.fault.replace(Fault::None) {
      Fault::None => Ok(()),
      Fault::CommitLostCleanupFail => {
        self.fail_probe.set(true);
        self.fail_release_get.set(true);
        Err(KvError::Undetermined)
      }
    }
  }
}

impl KvIdentity for HookClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for HookClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_release_get.replace(false) {
      return Err(KvError::InvalidKeyspace(
        "injected table-lock cleanup failure",
      ));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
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

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for HookClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let resp = self.inner.prewrite(req).await?;
    if resp.one_pc_commit_ts != 0 {
      self.on_committed()?;
    }
    Ok(resp)
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    let resp = self.inner.commit(req).await?;
    self.on_committed()?;
    Ok(resp)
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
    if self.fail_probe.replace(false) {
      return Err(KvError::Undetermined);
    }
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

async fn run_sql(session: &mut EmbedSqlSession<HookClient>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| diag.message.to_string())
}

async fn table_lock_row_cnt(catalog: &Catalog<HookClient>) -> Result<usize, Box<dyn error::Error>> {
  let begin = table_prefix_with(SYS_ADVISORY_LOCK, 0);
  let end = table_boundary(SYS_ADVISORY_LOCK + 1);
  let ts = catalog.backend().tso().await?;
  let (rows, _) = catalog
    .scan_page_at(begin, end, ts, 16, TimeoutBudget::empty())
    .await?;
  Ok(rows.len())
}

#[test]
fn r11k3_rollback_cleans_pending_table_lock_for_new_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = HookClient::new(&cluster, keyspace);
    let probe = client.clone();
    let fault = Rc::clone(&client.fault);
    let engine = Rc::new(EngineCtx::from_backend(client, &cfg)?);
    let (org, database, role) = engine
      .seed("r11k3_org", "r11k3_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(engine, auth);
    run_sql(&mut session, "CREATE TABLE t (id int4)").await?;
    run_sql(&mut session, "BEGIN").await?;
    fault.set(Fault::CommitLostCleanupFail);
    assert!(
      run_sql(&mut session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
        .await
        .is_err(),
      "the injected post-commit failure must fail LOCK TABLE"
    );
    let probe_catalog = Catalog::new(probe)?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog).await?,
      2,
      "holder row and guard row remain queued before rollback"
    );
    run_sql(&mut session, "ROLLBACK").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog).await?,
      0,
      "rollback must clean the queued holder and guard rows"
    );
    run_sql(&mut other, "BEGIN").await?;
    run_sql(&mut other, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run_sql(&mut other, "ROLLBACK").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog).await?,
      0,
      "the new session must not leave residual rows"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn r11k3_disconnect_cleans_pending_table_lock_for_new_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = HookClient::new(&cluster, keyspace);
    let probe = client.clone();
    let fault = Rc::clone(&client.fault);
    let engine = Rc::new(EngineCtx::from_backend(client, &cfg)?);
    let (org, database, role) = engine
      .seed("r11k3_disc_org", "r11k3_disc_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity;
    {
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      run_sql(&mut session, "CREATE TABLE t (id int4)").await?;
      run_sql(&mut session, "BEGIN").await?;
      fault.set(Fault::CommitLostCleanupFail);
      assert!(
        run_sql(&mut session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
          .await
          .is_err(),
        "the injected post-commit failure must fail LOCK TABLE"
      );
    }
    // The disconnect cleanup task is scheduled on the live reactor.
    sleep(Duration::from_millis(50)).await;
    let probe_catalog = Catalog::new(probe)?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog).await?,
      0,
      "disconnect must clean the queued holder and guard rows"
    );
    let mut other = EmbedSqlSession::new(engine, auth);
    run_sql(&mut other, "BEGIN").await?;
    run_sql(&mut other, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run_sql(&mut other, "ROLLBACK").await?;
    assert_eq!(table_lock_row_cnt(&probe_catalog).await?, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })
}
