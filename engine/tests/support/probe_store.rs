//! Counting and fault-injecting [`KvStore`] wrapper shared by engine tests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{TSO_LOGICAL_BIT, Tso};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  Result as RuntimeResult,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec};
use hio_sync::Notify;
use hlc_clock::HlcTs;

/// Fault injected into the next matching operation of [`ProbeStore`].
#[derive(Clone, Debug)]
pub enum ProbeFault {
  /// Rolls back the transaction and returns this error from `commit`.
  CommitErr(KvErr),
  /// Commits the transaction durably, then returns this error from `commit`.
  CommitReplyLoss(KvErr),
  /// Commits durably, arms one `GetErr` on the next read, then returns `commit` error.
  CommitReplyLossThenGetErr(KvErr, KvErr),
  /// Returns this error from the next `scan` (store or txn).
  ScanErr(KvErr),
  /// Returns this error from the next `get` or `batch_get`.
  GetErr(KvErr),
  /// Returns this error from the next `lock_keys`.
  LockErr(KvErr),
}

type ReadTsEntry = (usize, Option<u64>);
type ScanGatePair = (Rc<Notify>, Rc<Notify>);
type ScanRangeSpan = (Vec<u8>, Vec<u8>);
type RollbackEventLog = Rc<RefCell<Vec<&'static str>>>;
pub type StatsReadHook = Box<dyn FnOnce()>;

/// Counters and scripted fault queue recorded by [`ProbeStore`].
#[derive(Default)]
pub struct ProbeMetric {
  pub begin_cnt: Cell<u64>,
  pub get_req_cnt: Cell<u64>,
  pub get_key_cnt: Cell<u64>,
  pub batch_get_req_cnt: Cell<u64>,
  pub lock_req_cnt: Cell<u64>,
  pub scan_req_cnt: Cell<u64>,
  pub user_scan_req_cnt: Cell<u64>,
  pub base_get_key_cnt: Cell<usize>,
  pub base_scan_cnt: Cell<usize>,
  pub index_scan_cnt: Cell<usize>,
  pub stats_get_cnt: Cell<u64>,
  pub on_stats_read: Cell<Option<StatsReadHook>>,
  pub meta_obj_get_cnt: Cell<u64>,
  pub node_lease_get_cnt: Cell<u64>,
  pub node_lease_commit_cnt: Cell<u64>,
  pub lock_get_cnt: Cell<u64>,
  pub lock_scan_cnt: Cell<u64>,
  pub max_tso: Cell<u64>,
  pub last_user_read_ts: Cell<u64>,
  pub user_read_cnt: Cell<u64>,
  pub scan_row_cnt: Cell<u64>,
  pub read_byte_cnt: Cell<u64>,
  pub scan_limit_li: RefCell<Vec<u32>>,
  pub base_scan_limit_li: RefCell<Vec<u32>>,
  pub get_read_ts_li: RefCell<Vec<ReadTsEntry>>,
  pub scripted_tso_q: RefCell<VecDeque<u64>>,
  pub last_hlc: Cell<Option<HlcTs>>,
  pub scan_gate: RefCell<Option<ScanGatePair>>,
  pub pause_gate: RefCell<Option<Rc<Notify>>>,
  pub write_commit_cnt: Cell<u64>,
  pub rollback_cnt: Cell<u64>,
  pub delete_range_cnt: Cell<u64>,
  pub fault_q: RefCell<VecDeque<ProbeFault>>,
  pub fail_delete_prefix: RefCell<Option<Vec<u8>>>,
  pub fail_any_delete: Cell<bool>,
  pub fail_delete_msg: RefCell<String>,
  pub delete_prefix_fail_cnt: Cell<u32>,
  pub scan_prefix_filter: RefCell<Option<Vec<u8>>>,
  pub filtered_scan_limit_li: RefCell<Vec<u32>>,
  pub filtered_scan_byte_li: RefCell<Vec<usize>>,
  pub scan_start_li: RefCell<Vec<Vec<u8>>>,
  pub scan_range_li: RefCell<Vec<ScanRangeSpan>>,
  pub get_key_li: RefCell<Vec<Vec<u8>>>,
  pub yield_each_call: Cell<bool>,
  pub data_commit_fault_q: RefCell<VecDeque<KvErr>>,
  pub commit_is_table_lock_li: RefCell<Vec<bool>>,
  pub fail_rollback: Cell<bool>,
  pub fail_lock_always: Cell<bool>,
  pub rollback_event_li: RefCell<Option<RollbackEventLog>>,
  pub ts_offset_ms: Cell<u64>,
}

impl ProbeMetric {
  pub(crate) async fn wait_yield_or_pause(&self) {
    if self.yield_each_call.get() {
      hio::yield_now().await;
    }
    loop {
      let gate = self.pause_gate.borrow().clone();
      let Some(gate) = gate else {
        break;
      };
      gate.notified().await;
    }
  }

  /// Resets every counter and clears recorded scan vectors.
  pub fn reset(&self) {
    self.begin_cnt.set(0);
    self.get_req_cnt.set(0);
    self.get_key_cnt.set(0);
    self.batch_get_req_cnt.set(0);
    self.lock_req_cnt.set(0);
    self.scan_req_cnt.set(0);
    self.user_scan_req_cnt.set(0);
    self.base_get_key_cnt.set(0);
    self.base_scan_cnt.set(0);
    self.index_scan_cnt.set(0);
    self.stats_get_cnt.set(0);
    self.meta_obj_get_cnt.set(0);
    self.node_lease_get_cnt.set(0);
    self.node_lease_commit_cnt.set(0);
    self.lock_get_cnt.set(0);
    self.lock_scan_cnt.set(0);
    self.last_user_read_ts.set(0);
    self.user_read_cnt.set(0);
    self.scan_row_cnt.set(0);
    self.read_byte_cnt.set(0);
    self.scan_limit_li.borrow_mut().clear();
    self.base_scan_limit_li.borrow_mut().clear();
    self.get_read_ts_li.borrow_mut().clear();
    self.write_commit_cnt.set(0);
    self.rollback_cnt.set(0);
    self.delete_range_cnt.set(0);
    self.filtered_scan_limit_li.borrow_mut().clear();
    self.filtered_scan_byte_li.borrow_mut().clear();
    self.scan_start_li.borrow_mut().clear();
    self.scan_range_li.borrow_mut().clear();
    self.get_key_li.borrow_mut().clear();
    self.commit_is_table_lock_li.borrow_mut().clear();
  }

  /// Pushes one scripted fault into the queue.
  pub fn push_fault(&self, fault: ProbeFault) {
    self.fault_q.borrow_mut().push_back(fault);
  }

  fn pop_matching(&self, pred: impl Fn(&ProbeFault) -> bool) -> Option<ProbeFault> {
    let mut q = self.fault_q.borrow_mut();
    let pos = q.iter().position(pred)?;
    q.remove(pos)
  }

  fn record_get_keys(&self, key_li: &[&[u8]], read_ts: Option<HlcTs>, byte_cnt: u64) {
    let tso_opt = read_ts.and_then(|ts| anydb_cdc::hlc_to_tso(ts).ok().map(Tso::get));
    self
      .get_read_ts_li
      .borrow_mut()
      .push((key_li.len(), tso_opt));
    self
      .get_req_cnt
      .set(self.get_req_cnt.get().saturating_add(1));
    self
      .get_key_cnt
      .set(self.get_key_cnt.get().saturating_add(key_li.len() as u64));
    self
      .read_byte_cnt
      .set(self.read_byte_cnt.get().saturating_add(byte_cnt));
    for key in key_li {
      self.get_key_li.borrow_mut().push((*key).to_vec());
      if anydb_catalog::table_id_of(key) == Some(anydb_catalog::SYS_STATS) {
        self
          .stats_get_cnt
          .set(self.stats_get_cnt.get().saturating_add(1));
        if let Some(hook) = self.on_stats_read.take() {
          hook();
        }
      }
      if anydb_catalog::table_id_of(key) == Some(anydb_catalog::SYS_META_OBJ) {
        self
          .meta_obj_get_cnt
          .set(self.meta_obj_get_cnt.get().saturating_add(1));
      }
      if anydb_catalog::table_id_of(key) == Some(anydb_catalog::SYS_NODE_LEASE) {
        self
          .node_lease_get_cnt
          .set(self.node_lease_get_cnt.get().saturating_add(1));
      }
      if anydb_catalog::is_table_lock_key(key) {
        self
          .lock_get_cnt
          .set(self.lock_get_cnt.get().saturating_add(1));
      }
      if !anydb_catalog::is_system_key(key)
        && key.starts_with(b"t")
        && !key.windows(2).any(|w| w == b"_i")
      {
        self
          .base_get_key_cnt
          .set(self.base_get_key_cnt.get().saturating_add(1));
      }
      if !anydb_catalog::is_system_key(key)
        && let Some(ts) = read_ts
        && let Ok(tso) = anydb_cdc::hlc_to_tso(ts)
      {
        self.last_user_read_ts.set(tso.get());
        self
          .user_read_cnt
          .set(self.user_read_cnt.get().saturating_add(1));
      }
    }
  }

  fn record_scan(&self, range: &KeyRange, read_ts: Option<HlcTs>, pair_li: &[KvPair]) {
    let bytes: usize = pair_li
      .iter()
      .map(|pair| pair.key.len().saturating_add(pair.val.len()))
      .sum();
    self.record_scan_stats(range, read_ts, pair_li.len(), bytes);
  }

  fn record_scan_stats(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    row_cnt: usize,
    bytes: usize,
  ) {
    let limit = u32::try_from(range.limit).unwrap_or(u32::MAX);
    self
      .scan_req_cnt
      .set(self.scan_req_cnt.get().saturating_add(1));
    if anydb_catalog::is_table_lock_key(&range.start) || range.start.starts_with(b"a") {
      self
        .lock_scan_cnt
        .set(self.lock_scan_cnt.get().saturating_add(1));
    }
    if !anydb_catalog::is_system_key(&range.start) {
      self
        .user_scan_req_cnt
        .set(self.user_scan_req_cnt.get().saturating_add(1));
      if range.start.windows(2).any(|w| w == b"_i") {
        self
          .index_scan_cnt
          .set(self.index_scan_cnt.get().saturating_add(1));
      } else if range.start.starts_with(b"t") {
        self
          .base_scan_cnt
          .set(self.base_scan_cnt.get().saturating_add(1));
        self.base_scan_limit_li.borrow_mut().push(limit);
      }
      if let Some(ts) = read_ts
        && let Ok(tso) = anydb_cdc::hlc_to_tso(ts)
      {
        self.last_user_read_ts.set(tso.get());
        self
          .user_read_cnt
          .set(self.user_read_cnt.get().saturating_add(1));
      }
    }
    self
      .scan_row_cnt
      .set(self.scan_row_cnt.get().saturating_add(row_cnt as u64));
    self
      .read_byte_cnt
      .set(self.read_byte_cnt.get().saturating_add(bytes as u64));
    self.scan_limit_li.borrow_mut().push(limit);
    self.scan_start_li.borrow_mut().push(range.start.clone());
    self
      .scan_range_li
      .borrow_mut()
      .push((range.start.clone(), range.end.clone()));
    let prefix = self.scan_prefix_filter.borrow();
    if let Some(pref) = prefix.as_deref()
      && !pref.is_empty()
      && range.start.starts_with(pref)
    {
      self.filtered_scan_limit_li.borrow_mut().push(limit);
      self.filtered_scan_byte_li.borrow_mut().push(bytes);
    }
  }
}

/// Transparent wrapper over [`ScopedMemKvStore`] for instrumentation and fault tests.
#[derive(Clone)]
pub struct ProbeStore {
  pub inner: ScopedMemKvStore,
  pub metric: Rc<ProbeMetric>,
}

impl ProbeStore {
  /// Wraps `inner` with fresh zeroed metrics.
  pub fn new(inner: ScopedMemKvStore) -> (Self, Rc<ProbeMetric>) {
    let metric = Rc::new(ProbeMetric::default());
    (Self::with_metric(inner, Rc::clone(&metric)), metric)
  }

  /// Wraps `inner` sharing an existing [`ProbeMetric`].
  pub fn with_metric(inner: ScopedMemKvStore, metric: Rc<ProbeMetric>) -> Self {
    Self { inner, metric }
  }
}

/// CDC feed wrapper opening [`BackgroundCdcFeed`] over [`ProbeStore`].
pub struct ProbeCdcFeed(BackgroundCdcFeed);

impl CdcFeedSpi for ProbeCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.0.next().await
  }

  fn abort(&mut self) {
    self.0.abort();
  }
}

impl CdcOpen<ProbeStore> for ProbeCdcFeed {
  fn open(
    store: &ProbeStore,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self(BackgroundCdcFeed::from_source(
      store.inner.clone(),
      keyspace.clone(),
      cfg,
    ))))
  }
}

/// Transaction handle returned by [`ProbeStore`].
pub struct ProbeTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  metric: Rc<ProbeMetric>,
  has_delete_prefix_hit: bool,
  has_table_lock_key: bool,
  has_node_lease_key: bool,
  assigned_ts: HlcTs,
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.assigned_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.metric.wait_yield_or_pause().await;
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get(key, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.len() as u64);
    self
      .metric
      .record_get_keys(&[key], Some(self.start_ts()), byte);
    Ok(out)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.batch_get(key_li, deadline).await?;
    let byte: u64 = out
      .iter()
      .filter_map(|v| v.as_ref().map(|b| b.len() as u64))
      .sum();
    self
      .metric
      .batch_get_req_cnt
      .set(self.metric.batch_get_req_cnt.get().saturating_add(1));
    self
      .metric
      .record_get_keys(key_li, Some(self.start_ts()), byte);
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.scan(range, deadline).await?;
    self.metric.record_scan(range, Some(self.start_ts()), &out);
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let before_len = out.len();
    let before_byte = out.byte_len();
    let status = self.inner.scan_into(range, out, deadline).await?;
    self.metric.record_scan_stats(
      range,
      Some(self.start_ts()),
      out.len().saturating_sub(before_len),
      out.byte_len().saturating_sub(before_byte),
    );
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if anydb_catalog::table_id_of(&key) == Some(anydb_catalog::SYS_NODE_LEASE) {
      self.has_node_lease_key = true;
    }
    if self.metric.fail_any_delete.get() {
      self.has_delete_prefix_hit = true;
    } else if let Some(pref) = self.metric.fail_delete_prefix.borrow().as_deref()
      && !pref.is_empty()
      && key.starts_with(pref)
    {
      self.has_delete_prefix_hit = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if anydb_catalog::is_table_lock_key(&key) {
      self.has_table_lock_key = true;
    }
    if self.metric.fail_any_delete.get() {
      self.has_delete_prefix_hit = true;
    } else if let Some(pref) = self.metric.fail_delete_prefix.borrow().as_deref()
      && !pref.is_empty()
      && key.starts_with(pref)
    {
      self.has_delete_prefix_hit = true;
    }
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .metric
      .lock_req_cnt
      .set(self.metric.lock_req_cnt.get().saturating_add(1));
    if self.metric.fail_lock_always.get() {
      return Err(KvErr::KeyLocked);
    }
    if let Some(ProbeFault::LockErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::LockErr(_)))
    {
      return Err(err);
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.metric.wait_yield_or_pause().await;
    self
      .metric
      .commit_is_table_lock_li
      .borrow_mut()
      .push(self.has_table_lock_key);
    let data_fault = if self.has_table_lock_key {
      None
    } else {
      self.metric.data_commit_fault_q.borrow_mut().pop_front()
    };
    if let Some(err) = data_fault {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    if self.has_delete_prefix_hit {
      let _ = self.inner.rollback().await;
      self
        .metric
        .delete_prefix_fail_cnt
        .set(self.metric.delete_prefix_fail_cnt.get().saturating_add(1));
      let msg = self.metric.fail_delete_msg.borrow().clone();
      if msg.is_empty() {
        return Err(KvErr::Unavailable(
          "injected hnsw intent cleanup failure".into(),
        ));
      }
      return Err(KvErr::Internal(msg.into_boxed_str()));
    }
    if let Some(fault) = self.metric.pop_matching(|f| {
      matches!(
        f,
        ProbeFault::CommitErr(_)
          | ProbeFault::CommitReplyLoss(_)
          | ProbeFault::CommitReplyLossThenGetErr(_, _)
      )
    }) {
      match fault {
        ProbeFault::CommitErr(err) => {
          let _ = self.inner.rollback().await;
          return Err(err);
        }
        ProbeFault::CommitReplyLoss(err) => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          return Err(err);
        }
        ProbeFault::CommitReplyLossThenGetErr(commit_err, get_err) => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          self.metric.push_fault(ProbeFault::GetErr(get_err));
          return Err(commit_err);
        }
        _ => {}
      }
    }
    if self.has_node_lease_key {
      self
        .metric
        .node_lease_commit_cnt
        .set(self.metric.node_lease_commit_cnt.get().saturating_add(1));
    }
    self
      .metric
      .write_commit_cnt
      .set(self.metric.write_commit_cnt.get().saturating_add(1));
    let res = self.inner.commit(fence_li, deadline).await?;
    if let Ok(tso) = anydb_cdc::hlc_to_tso(res.commit_ts) {
      self
        .metric
        .max_tso
        .set(self.metric.max_tso.get().max(tso.get()));
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self
      .metric
      .rollback_cnt
      .set(self.metric.rollback_cnt.get().saturating_add(1));
    if self.metric.fail_rollback.get() {
      if let Some(ev) = self.metric.rollback_event_li.borrow().as_ref() {
        ev.borrow_mut().push("rollback_err");
      }
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable("injected rollback failure".into()));
    }
    let res = self.inner.rollback().await;
    if let Some(ev) = self.metric.rollback_event_li.borrow().as_ref() {
      ev.borrow_mut().push("rollback_ok");
    }
    res
  }
}

impl KvStore for ProbeStore {
  type Txn = ProbeTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get(key, read_ts, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.len() as u64);
    self.metric.record_get_keys(&[key], read_ts, byte);
    Ok(out)
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.get_versioned(key, read_ts, deadline).await?;
    let byte = out.as_ref().map_or(0_u64, |v| v.val.len() as u64);
    self.metric.record_get_keys(&[key], read_ts, byte);
    Ok(out)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if let Some(ProbeFault::GetErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::GetErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.batch_get(key_li, read_ts, deadline).await?;
    let byte: u64 = out
      .iter()
      .filter_map(|v| v.as_ref().map(|b| b.len() as u64))
      .sum();
    self
      .metric
      .batch_get_req_cnt
      .set(self.metric.batch_get_req_cnt.get().saturating_add(1));
    self.metric.record_get_keys(key_li, read_ts, byte);
    Ok(out)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let out = self.inner.scan(range, read_ts, deadline).await?;
    self.metric.record_scan(range, read_ts, &out);
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.metric.wait_yield_or_pause().await;
    let gate = self.metric.scan_gate.borrow_mut().take();
    if let Some((entered, resume)) = gate {
      entered.notify_one();
      resume.notified().await;
    }
    if let Some(ProbeFault::ScanErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::ScanErr(_)))
    {
      return Err(err);
    }
    let before_len = out.len();
    let before_byte = out.byte_len();
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self.metric.record_scan_stats(
      range,
      read_ts,
      out.len().saturating_sub(before_len),
      out.byte_len().saturating_sub(before_byte),
    );
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if let Some(ProbeFault::CommitErr(err)) = self
      .metric
      .pop_matching(|f| matches!(f, ProbeFault::CommitErr(_)))
    {
      return Err(err);
    }
    if item_li
      .iter()
      .any(|item| anydb_catalog::table_id_of(&item.key) == Some(anydb_catalog::SYS_NODE_LEASE))
    {
      self
        .metric
        .node_lease_commit_cnt
        .set(self.metric.node_lease_commit_cnt.get().saturating_add(1));
    }
    self
      .metric
      .write_commit_cnt
      .set(self.metric.write_commit_cnt.get().saturating_add(1));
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
      .metric
      .delete_range_cnt
      .set(self.metric.delete_range_cnt.get().saturating_add(1));
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.metric.wait_yield_or_pause().await;
    self
      .metric
      .begin_cnt
      .set(self.metric.begin_cnt.get().saturating_add(1));
    let inner = self.inner.begin(deadline).await?;
    let mut assigned_ts = if let Some(raw_tso) = self.metric.scripted_tso_q.borrow_mut().pop_front()
    {
      let tso = Tso::new(raw_tso);
      let logical = (tso.get() & ((1_u64 << TSO_LOGICAL_BIT) - 1)) as u32;
      HlcTs {
        physical_ms: tso.physical_ms(),
        logical,
      }
    } else {
      let mut ts = inner.start_ts();
      ts.physical_ms = ts
        .physical_ms
        .saturating_add(self.metric.ts_offset_ms.get());
      ts
    };
    if let Some(prev) = self.metric.last_hlc.get()
      && assigned_ts <= prev
    {
      assigned_ts = HlcTs {
        physical_ms: prev.physical_ms,
        logical: prev.logical.saturating_add(1),
      };
    }
    self.metric.last_hlc.set(Some(assigned_ts));
    Ok(ProbeTxn {
      inner,
      metric: Rc::clone(&self.metric),
      has_delete_prefix_hit: false,
      has_table_lock_key: false,
      has_node_lease_key: false,
      assigned_ts,
    })
  }
}

const _: () = {
  let _ = ProbeStore::new;
  let _ = ProbeStore::with_metric;
  let _ = ProbeMetric::reset;
  let _ = ProbeMetric::push_fault;
  let _ = (
    ProbeFault::CommitErr,
    ProbeFault::CommitReplyLoss,
    ProbeFault::CommitReplyLossThenGetErr,
    ProbeFault::ScanErr,
    ProbeFault::GetErr,
    ProbeFault::LockErr,
  );
  let _: Option<ProbeCdcFeed> = None;
};
