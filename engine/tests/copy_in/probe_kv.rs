//! KV wrapper recording HNSW intent pages and injecting cleanup failures.

use core::{
  cell::{Cell, RefCell},
  future::Future,
};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::hnsw_intent_db_prefix;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use super::*;

/// Observed intent scans and cleanup faults of one wrapper client.
pub(crate) struct ProbeMetric {
  pub(crate) intent_prefix: RefCell<Vec<u8>>,
  pub(crate) intent_scan_limit_li: RefCell<Vec<u32>>,
  pub(crate) intent_page_byte_li: RefCell<Vec<usize>>,
  pub(crate) cleanup_fail_cnt: Cell<u32>,
  pub(crate) fail_cleanup: Cell<bool>,
}

impl ProbeMetric {
  fn new() -> Self {
    Self {
      intent_prefix: RefCell::new(Vec::new()),
      intent_scan_limit_li: RefCell::new(Vec::new()),
      intent_page_byte_li: RefCell::new(Vec::new()),
      cleanup_fail_cnt: Cell::new(0),
      fail_cleanup: Cell::new(false),
    }
  }

  fn record_intent_scan_stats(&self, range: &KeyRange, byte: usize) {
    let prefix = self.intent_prefix.borrow();
    if !prefix.is_empty() && range.start.starts_with(prefix.as_slice()) {
      self
        .intent_scan_limit_li
        .borrow_mut()
        .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
      self.intent_page_byte_li.borrow_mut().push(byte);
    }
  }

  fn record_intent_scan(&self, range: &KeyRange, pair_li: &[KvPair]) {
    let byte = pair_li.iter().fold(0_usize, |acc, pair| {
      acc
        .saturating_add(pair.key.len())
        .saturating_add(pair.val.len())
    });
    self.record_intent_scan_stats(range, byte);
  }
}

/// Wrapper around the mock store used by the HNSW regression tests.
#[derive(Clone)]
pub(crate) struct ProbeKv {
  inner: ScopedMemKvStore,
  metric: Rc<ProbeMetric>,
}

impl ProbeKv {
  fn new(inner: ScopedMemKvStore) -> (Self, Rc<ProbeMetric>) {
    let metric = Rc::new(ProbeMetric::new());
    (
      Self {
        inner,
        metric: Rc::clone(&metric),
      },
      metric,
    )
  }

  fn has_intent_prefix(&self, key: &[u8]) -> bool {
    let prefix = self.metric.intent_prefix.borrow();
    !prefix.is_empty() && key.starts_with(prefix.as_slice())
  }
}

/// Transaction handle returned by [`ProbeKv`].
pub(crate) struct ProbeTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  metric: Rc<ProbeMetric>,
  has_intent_delete: bool,
  intent_prefix: Vec<u8>,
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let pair_li = self.inner.scan(range, deadline).await?;
    self.metric.record_intent_scan(range, &pair_li);
    Ok(pair_li)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let before_byte = out.byte_len();
    let status = self.inner.scan_into(range, out, deadline).await?;
    self
      .metric
      .record_intent_scan_stats(range, out.byte_len().saturating_sub(before_byte));
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if self.metric.fail_cleanup.get()
      && !self.intent_prefix.is_empty()
      && key.starts_with(&self.intent_prefix)
    {
      self.has_intent_delete = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if self.metric.fail_cleanup.get()
      && !self.intent_prefix.is_empty()
      && key.starts_with(&self.intent_prefix)
    {
      self.has_intent_delete = true;
    }
    self.inner.delete_cond(key, cond)
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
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
    if self.metric.fail_cleanup.get() && self.has_intent_delete {
      let _ = self.inner.rollback().await;
      self
        .metric
        .cleanup_fail_cnt
        .set(self.metric.cleanup_fail_cnt.get().saturating_add(1));
      return Err(KvErr::Unavailable(
        "injected hnsw intent cleanup failure".into(),
      ));
    }
    self.inner.commit(fence_li, deadline).await
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for ProbeKv {
  type Txn = ProbeTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let pair_li = self.inner.scan(range, read_ts, deadline).await?;
    self.metric.record_intent_scan(range, &pair_li);
    Ok(pair_li)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let before_byte = out.byte_len();
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self
      .metric
      .record_intent_scan_stats(range, out.byte_len().saturating_sub(before_byte));
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if self.metric.fail_cleanup.get()
      && item_li
        .iter()
        .any(|item| matches!(item.op, WriteOp::Delete) && self.has_intent_prefix(&item.key))
    {
      self
        .metric
        .cleanup_fail_cnt
        .set(self.metric.cleanup_fail_cnt.get().saturating_add(1));
      return Err(KvErr::Unavailable(
        "injected hnsw intent cleanup failure".into(),
      ));
    }
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ProbeTxn {
      inner: self.inner.begin(deadline).await?,
      metric: Rc::clone(&self.metric),
      has_intent_delete: false,
      intent_prefix: self.metric.intent_prefix.borrow().clone(),
    })
  }
}

/// Engine, session and probe statistics of one HNSW test fixture.
pub(crate) struct ProbeFixture {
  pub(crate) engine: Rc<EngineCtx<ProbeKv>>,
  pub(crate) session: EmbedSqlSession<ProbeKv>,
  pub(crate) metric: Rc<ProbeMetric>,
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
}

pub(crate) async fn new_probe_fixture(
  cfg: AnyDbConfig,
  fail_cleanup: bool,
) -> Result<ProbeFixture, TestError> {
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let base = cluster.scoped(keyspace.clone());
  let (probe, metric) = ProbeKv::new(base);
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
    probe, keyspace, &cfg,
  )?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  *metric.intent_prefix.borrow_mut() = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  metric.fail_cleanup.set(fail_cleanup);
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok(ProbeFixture {
    engine,
    session,
    metric,
    org_id,
    db_id,
  })
}

pub(crate) async fn probe_exec(
  session: &mut EmbedSqlSession<ProbeKv>,
  sql: &str,
) -> Result<(), TestError> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

pub(crate) async fn probe_cell(
  session: &mut EmbedSqlSession<ProbeKv>,
  sql: &str,
) -> Result<String, TestError> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  let raw = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_ref())
    .ok_or("row set cell missing")?;
  Ok(String::from_utf8_lossy(raw).into_owned())
}
