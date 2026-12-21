//! HNSW graph connection and storage byte metering helpers.

use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, OrgId, RawUsageDelta, TimeoutBudget};
use anydb_index::{KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};

use crate::engine::EngineCtx;

/// Connection adapter for internal HNSW graph transactions.
///
/// Graph writes run in short internal transactions that must not register with
/// the background transaction heartbeat hub, so `heartbeat_hub` deliberately
/// stays `None`.
#[derive(Clone)]
pub(crate) struct HnswGraphConn<B: KvClient> {
  inner: B,
}

impl<B: KvClient> HnswGraphConn<B> {
  /// Wraps one backend for internal HNSW graph transactions.
  pub(crate) fn new(inner: B) -> Self {
    Self { inner }
  }
}

/// Moves one index's buffered graph byte delta into the database usage ledger.
pub(crate) fn record_hnsw_index_usage<B: KvClient, I: KvClient>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  index: &KvHnswIndex<I>,
) {
  let (delta, commit_ts) = index.take_usage_delta();
  if delta == 0 {
    return;
  }
  engine.record_sidecar_usage(org_id, db_id, &RawUsageDelta::new(0, 0, delta), commit_ts);
}

/// Reports whether the mock backend exposes a heartbeat hub while the internal
/// graph connection hides it, as observed by the migrated integration tests.
#[doc(hidden)]
#[must_use]
pub fn graph_conn_hides_heartbeat_hub_for_test<B: KvClient>(backend: B) -> (bool, bool) {
  let backend_has_hub = backend.heartbeat_hub().is_some();
  let conn = HnswGraphConn::new(backend);
  (backend_has_hub, conn.heartbeat_hub().is_none())
}

/// Minimal graph index wrapper used by the HNSW usage metering integration test.
#[doc(hidden)]
pub struct HnswUsageIndexForTest<B: KvClient> {
  index: KvHnswIndex<HnswGraphConn<B>>,
}

impl<B: KvClient> HnswUsageIndexForTest<B> {
  /// Creates an index connected through the internal graph adapter.
  pub fn new(
    backend: B,
    spec: KvHnsw,
    metric: VectorMetric,
    max_conn: usize,
  ) -> anydb_index::Result<Self> {
    let index = KvHnswIndex::new(HnswGraphConn::new(backend), spec, metric, max_conn)?;
    Ok(Self { index })
  }

  /// Persists and queues a batch of nodes.
  pub async fn put_and_enqueue_batch(
    &mut self,
    node_li: &[NodeWrite<'_>],
    budget: TimeoutBudget,
  ) -> anydb_index::Result<()> {
    self.index.put_and_enqueue_batch(node_li, budget).await
  }

  /// Drains up to `limit` queued nodes into the graph.
  pub async fn flush_delta(
    &mut self,
    limit: usize,
    budget: TimeoutBudget,
  ) -> anydb_index::Result<usize> {
    self.index.flush_delta(limit, budget).await
  }

  /// Marks one graph node as a tombstone.
  pub async fn mark_tombstone(
    &mut self,
    node: u64,
    budget: TimeoutBudget,
  ) -> anydb_index::Result<()> {
    self.index.mark_tombstone(node, budget).await
  }

  /// Moves the buffered graph delta into the engine usage ledger.
  pub fn record_usage(&self, engine: &EngineCtx<B>, org_id: OrgId, db_id: DatabaseId) {
    record_hnsw_index_usage(engine, org_id, db_id, &self.index);
  }

  /// Takes the pending graph usage delta and its commit timestamp.
  #[must_use]
  pub fn take_usage_delta(&self) -> (i64, u64) {
    self.index.take_usage_delta()
  }
}

impl<B: KvClient> KvIdentity for HnswGraphConn<B> {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl<B: KvClient> KvTxnRpc for HnswGraphConn<B> {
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

impl<B: KvClient> KvClient for HnswGraphConn<B> {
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

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    None
  }
}
