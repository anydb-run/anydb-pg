//! Counting and fault-injecting [`KvStore`] wrapper shared by engine tests.

use core::cell::{Cell, RefCell};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::Tso;
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  Result as RuntimeResult,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_spi_kv::{KeyRange, KvErr, KvPair};
use anydb_spi_type::KeyspaceCodec;
use hio_sync::Notify;
use hlc_clock::HlcTs;

#[path = "probe_store/probe_kv.rs"]
mod probe_kv;
#[path = "probe_store/probe_txn.rs"]
mod probe_txn;

pub use probe_txn::ProbeTxn;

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
  pub(super) async fn wait_yield_or_pause(&self) {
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

  pub(super) fn pop_matching(&self, pred: impl Fn(&ProbeFault) -> bool) -> Option<ProbeFault> {
    let mut q = self.fault_q.borrow_mut();
    let pos = q.iter().position(pred)?;
    q.remove(pos)
  }

  pub(super) fn record_get_keys(&self, key_li: &[&[u8]], read_ts: Option<HlcTs>, byte_cnt: u64) {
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
        && key.first() == Some(&anydb_tuple::TABLE_PREFIX)
        && key.get(1 + anydb_tuple::ID_LEN).copied() != Some(anydb_tuple::INDEX_TAG)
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

  pub(super) fn record_scan(&self, range: &KeyRange, read_ts: Option<HlcTs>, pair_li: &[KvPair]) {
    let bytes: usize = pair_li
      .iter()
      .map(|pair| pair.key.len().saturating_add(pair.val.len()))
      .sum();
    self.record_scan_stats(range, read_ts, pair_li.len(), bytes);
  }

  pub(super) fn record_scan_stats(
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
      if range.start.first() == Some(&anydb_tuple::TABLE_PREFIX)
        && range.start.get(1 + anydb_tuple::ID_LEN).copied() == Some(anydb_tuple::INDEX_TAG)
      {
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
