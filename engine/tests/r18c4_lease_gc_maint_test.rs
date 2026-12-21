//! Engine integration tests for node lease expiry recovery, generation caching,
//! GC lease epoch preservation, and Infra dead-holder cleanup (r18c4).

mod support;

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, NodeId, OrgId, TimeoutBudget, Tso, tso_physical_ms};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, LockMode, LockReq, MeshLockWake,
  advisory_owner_raw,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{AnyDbBuilder, EngineCtx};
use anydb_pg_server::notify::{
  NOTIFY_BUCKET_MS, Notification, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_runtime::AnyDbConfig;
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct CountingKv {
  inner: MockTiKvClient,
  tso_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  prewrite_cnt: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      tso_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      prewrite_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_cnt.set(0);
    self.prewrite_cnt.set(0);
  }
}

impl KvIdentity for CountingKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingKv {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_cnt.set(self.prewrite_cnt.get() + 1);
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

impl KvClient for CountingKv {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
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
fn publish_node_lease_recovers_after_expiry_with_cached_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(31),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let counting = CountingKv::new(MockTiKvClient::new(cluster.clone(), codec));
    let engine =
      EngineCtx::from_backend_with_wake(counting.clone(), &cfg, 31, Rc::new(MeshLockWake::new()?))?;
    let budget = TimeoutBudget::empty();

    // First publish initializes node generation + inserts node lease.
    engine.publish_node_lease(budget).await?;

    // Advance well beyond the 30s node lease TTL.
    cluster.advance_physical_ms(45_000);
    counting.reset();

    // Next heartbeat must reuse cached generation and atomically recover in
    // 1 TSO + 1 Get + 1 CAS Put (single-key 1PC commit).
    engine.publish_node_lease(budget).await?;
    assert_eq!(counting.get_cnt.get(), 1, "expected single Get");
    assert_eq!(counting.prewrite_cnt.get(), 1, "expected single CAS Put");
    assert_eq!(
      counting.tso_cnt.get(),
      1,
      "expected exactly 1 TSO (cached generation must not hit TiKV)"
    );

    let now_ms = tso_physical_ms(cluster.tso_one());
    let stored = engine
      .probe()
      .kv
      .get_node_lease(31, budget)
      .await?
      .ok_or("recovered node lease must exist")?;
    assert!(stored.is_live(now_ms));
    Ok(())
  })
}

#[test]
fn infra_tick_reclaims_dead_advisory_lock_and_expired_notify_bucket() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(41),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let (engine, cluster) = support::engine_parts(&cfg)?;
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let check_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let catalog = Catalog::new(check_client.clone())?;
    let budget = TimeoutBudget::empty();

    // Seed an advisory lock owned by a dead node (no SYS_NODE_LEASE row).
    let dead_node = NodeId::new(999).ok_or("invalid dead node")?;
    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(check_client.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 0),
      30_000,
    );
    let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 777);
    assert!(
      dead_mgr
        .try_acquire(LockReq::new(1, 2, lock_id, LockMode::Session, 1), budget)
        .await?
    );

    // Advance clock past GC_LIFE_TIME_MS (10 min) + 2 notify buckets so the
    // expired notification row falls strictly below `gc_safe_point`'s bucket.
    let expired_ts = cluster.tso_one();
    let expired_key = notify_log_key(OrgId::new(1), DatabaseId::new(2), expired_ts, 0);
    let note = Notification::new("ev", "old")?;
    let sender = NotifySender {
      node_id: 1,
      core_id: 0,
      pid: 1,
    };
    let mut txn = SqlTxn::begin(check_client.clone(), SqlTxnCfg::new().with_budget(budget)).await?;
    txn.put(&expired_key, &encode_notification_tagged(sender, &note))?;
    txn.commit().await?;

    cluster.advance_physical_ms(900_000 + NOTIFY_BUCKET_MS * 2);
    let live_ts = cluster.tso_one();
    let live_key = notify_log_key(OrgId::new(1), DatabaseId::new(2), live_ts, 0);
    let mut txn = SqlTxn::begin(check_client.clone(), SqlTxnCfg::new().with_budget(budget)).await?;
    txn.put(&live_key, &encode_notification_tagged(sender, &note))?;
    txn.commit().await?;

    let mut instance: support::MockInstance = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster.clone()))
      .await?;

    let _ = instance.infra_tick().await?;

    assert!(
      catalog
        .get_advisory_lock(1, 2, lock_id, budget)
        .await?
        .is_none(),
      "infra_tick must reclaim advisory lock from dead node"
    );
    let mut read_txn =
      SqlTxn::begin(check_client.clone(), SqlTxnCfg::new().with_budget(budget)).await?;
    assert!(
      read_txn.get(&expired_key).await?.is_none(),
      "infra_tick must purge expired SYS_NOTIFY_LOG bucket"
    );
    assert!(
      read_txn.get(&live_key).await?.is_some(),
      "infra_tick must preserve live SYS_NOTIFY_LOG bucket"
    );
    Ok(())
  })
}
