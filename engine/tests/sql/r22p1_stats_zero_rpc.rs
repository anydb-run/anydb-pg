//! End-to-end verification that warm `SYS_STATS` reads emit zero RPCs when the
//! node lease is live, while CDC `InvalidationKey::Stats` invalidations force
//! a reload and still surface corrupt payloads explicitly.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_exec::{AnalyzeColumnResp, AnalyzeResp, TABLE_STAT_COL, encode_analyze_resp, stats_key};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct StatsRpcLog {
  stats_get_cnt: Cell<usize>,
  tso_cnt: Cell<usize>,
}

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  log: Rc<StatsRpcLog>,
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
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

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.log.tso_cnt.set(self.log.tso_cnt.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if req.request_source.as_deref() == Some("internal_stats") {
      self.log.stats_get_cnt.set(self.log.stats_get_cnt.get() + 1);
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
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
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn warm_stats_and_invalidation_zero_rpc_under_live_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let base = MockTiKvClient::new(cluster, keyspace);
    let log = Rc::new(StatsRpcLog::default());
    let mut engine = EngineCtx::from_backend(
      CountingClient {
        inner: base.clone(),
        log: Rc::clone(&log),
      },
      &cfg,
    )?;
    engine.install_copr_client(Rc::new(CoprClient::new(CountingClient {
      inner: base,
      log: Rc::clone(&log),
    })));
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, database, role).identity,
    );
    let abort = AbortSource::new();
    session
      .execute_simple(
        "CREATE TABLE t (id int4 PRIMARY KEY, v int4)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    session
      .execute_simple(
        "CREATE INDEX idx_v ON t (v)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    session
      .execute_simple(
        "INSERT INTO t VALUES (1, 10), (2, 20)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;

    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "t")
      .map(|entry| entry.meta.clone())
      .ok_or("missing table t")?;
    let key = stats_key(org_id, db_id, meta.phys_table_id, TABLE_STAT_COL);
    let resp = AnalyzeResp {
      table_id: meta.phys_table_id,
      row_cnt: 2,
      column_li: vec![
        AnalyzeColumnResp {
          column_id: 1,
          row_cnt: 2,
          null_cnt: 0,
          ndv: 2,
          histogram: None,
          sketch: None,
          mcv_li: Vec::new(),
        },
        AnalyzeColumnResp {
          column_id: 2,
          row_cnt: 2,
          null_cnt: 0,
          ndv: 2,
          histogram: None,
          sketch: None,
          mcv_li: Vec::new(),
        },
      ],
    };
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(&key, &encode_analyze_resp(&resp))?;
    txn.commit().await?;

    engine.publish_node_lease(TimeoutBudget::empty()).await?;

    let sql = "SELECT COUNT(*) FROM t WHERE v > 5";
    // Cold load populates the cache once.
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    assert_eq!(
      log.stats_get_cnt.get(),
      1,
      "cold query loads SYS_STATS once"
    );

    // Repeated warm query under live lease emits zero internal_stats RPCs.
    log.stats_get_cnt.set(0);
    session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|e| format!("{} ({})", e.message, e.sqlstate))?;
    assert_eq!(
      log.stats_get_cnt.get(),
      0,
      "warm query under live lease must not fetch SYS_STATS"
    );

    // Overwriting SYS_STATS with corrupt bytes + CDC invalidation forces reload
    // and surfaces the decode error explicitly instead of serving stale cache.
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    txn.put(&key, b"CORRUPT_STATS_FRAME")?;
    txn.commit().await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Stats {
        org_id,
        db_id,
        phys_table_id: meta.phys_table_id,
      },
      Tso::new(100),
    ));
    let err = session
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .expect_err("corrupt SYS_STATS after invalidation must fail");
    assert!(
      err.message.contains("SYS_STATS"),
      "unexpected diagnostic: {} ({})",
      err.message,
      err.sqlstate
    );
    assert_eq!(log.stats_get_cnt.get(), 1, "invalidated table reloads once");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
