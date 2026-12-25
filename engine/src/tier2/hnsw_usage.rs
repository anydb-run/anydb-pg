//! HNSW graph connection and storage byte metering helpers.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta};
use anydb_index::KvHnswIndex;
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
