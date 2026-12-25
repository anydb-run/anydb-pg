//! HNSW graph connection and storage byte metering helpers.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget};
use anydb_index::{KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use crate::engine::EngineCtx;

/// Connection adapter for internal HNSW graph transactions.
#[derive(Clone)]
pub(crate) struct HnswGraphConn<B: KvStore> {
  inner: B,
}

impl<B: KvStore> HnswGraphConn<B> {
  /// Wraps one backend for internal HNSW graph transactions.
  pub(crate) fn new(inner: B) -> Self {
    Self { inner }
  }
}

/// Moves one index's buffered graph byte delta into the database usage ledger.
pub(crate) fn record_hnsw_index_usage<B: KvStore + Clone + 'static, I: KvStore>(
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

/// Minimal graph index wrapper used by the HNSW usage metering integration test.
#[doc(hidden)]
pub struct HnswUsageIndexForTest<B: KvStore + Clone + 'static> {
  index: KvHnswIndex<HnswGraphConn<B>>,
}

impl<B: KvStore + Clone + 'static> HnswUsageIndexForTest<B> {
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

impl<B: KvStore> KvStore for HnswGraphConn<B> {
  type Txn = B::Txn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
}
