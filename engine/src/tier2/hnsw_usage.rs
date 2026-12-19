//! KV wrapper recording the physical HNSW sidecar keys touched by one core.

use std::{cell::RefCell, mem::take, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult,
  MutationEntry, Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};

/// Physical sidecar keys recorded since the last flush reconcile.
#[derive(Clone, Default)]
pub(crate) struct HnswKeyRecorder {
  key_li: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl HnswKeyRecorder {
  /// Appends the mutated keys of one committed graph transaction.
  fn extend(&self, key_li: &[Vec<u8>]) {
    self.key_li.borrow_mut().extend_from_slice(key_li);
  }

  /// Takes every recorded key, leaving the recorder empty.
  pub(crate) fn drain(&self) -> Vec<Vec<u8>> {
    take(&mut *self.key_li.borrow_mut())
  }
}

/// KV client wrapper recording every key prewritten by one HNSW index.
#[derive(Clone)]
pub(crate) struct HnswUsageKv<B: KvClient> {
  inner: B,
  recorder: HnswKeyRecorder,
}

impl<B: KvClient> HnswUsageKv<B> {
  /// Wraps one backend with a fresh per-index recorder.
  pub(crate) fn new(inner: B) -> Self {
    Self {
      inner,
      recorder: HnswKeyRecorder::default(),
    }
  }

  /// Takes the keys recorded since the last successful flush.
  pub(crate) fn drain_recorded(&self) -> Vec<Vec<u8>> {
    self.recorder.drain()
  }

  /// Keys of one transaction's buffered mutations.
  fn mutation_keys(mutation_li: &[MutationEntry]) -> Vec<Vec<u8>> {
    mutation_li
      .iter()
      .map(|mutation| mutation.key.clone())
      .collect()
  }
}

impl<B: KvClient> KvIdentity for HnswUsageKv<B> {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl<B: KvClient> KvTxnRpc for HnswUsageKv<B> {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let key_li = Self::mutation_keys(&req.mutation_li);
    let resp = self.inner.prewrite(req).await?;
    self.recorder.extend(&key_li);
    Ok(resp)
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
    let key_li = Self::mutation_keys(&req.mutation_li);
    self.inner.flush(req).await?;
    self.recorder.extend(&key_li);
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl<B: KvClient> KvClient for HnswUsageKv<B> {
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

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    None
  }
}
