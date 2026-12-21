//! KV wrapper recording HNSW intent pages and injecting cleanup failures.

use core::cell::{Cell, RefCell};
use std::time::Instant;

use anydb_base::{AdaptiveWindow, DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::hnsw_intent_db_prefix;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;

use super::*;

/// One scanned key/value page recorded by the probe wrapper.
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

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
}

/// Wrapper around the mock client used by the HNSW regression tests.
#[derive(Clone)]
pub(crate) struct ProbeKv {
  inner: MockTiKvClient,
  metric: Rc<ProbeMetric>,
}

impl ProbeKv {
  fn new(inner: MockTiKvClient) -> (Self, Rc<ProbeMetric>) {
    let metric = Rc::new(ProbeMetric::new());
    (
      Self {
        inner,
        metric: Rc::clone(&metric),
      },
      metric,
    )
  }

  fn observes_intent(&self, key: &[u8]) -> bool {
    let prefix = self.metric.intent_prefix.borrow();
    !prefix.is_empty() && key.starts_with(prefix.as_slice())
  }

  fn record_intent_scan(&self, begin: &[u8], limit: u32, pair_li: &PairLi) {
    if self.observes_intent(begin) {
      let byte = pair_li.iter().fold(0_usize, |acc, (key, value)| {
        acc.saturating_add(key.len()).saturating_add(value.len())
      });
      self.metric.intent_scan_limit_li.borrow_mut().push(limit);
      self.metric.intent_page_byte_li.borrow_mut().push(byte);
    }
  }

  fn should_fail_cleanup(&self, req: &PrewriteReq) -> bool {
    if !self.metric.fail_cleanup.get() || req.mutation_li.is_empty() {
      return false;
    }
    let prefix = self.metric.intent_prefix.borrow();
    !prefix.is_empty()
      && req
        .mutation_li
        .iter()
        .any(|entry| entry.op == MutOp::Delete && entry.key.starts_with(prefix.as_slice()))
  }
}

impl KvIdentity for ProbeKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ProbeKv {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.should_fail_cleanup(&req) {
      self
        .metric
        .cleanup_fail_cnt
        .set(self.metric.cleanup_fail_cnt.get().saturating_add(1));
      return Err(KvError::RegionError("injected hnsw intent cleanup failure"));
    }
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

impl KvClient for ProbeKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let begin = req.begin.clone();
    let limit = req.limit;
    let pair_li = self.inner.scan(req).await?;
    self.record_intent_scan(&begin, limit, &pair_li);
    Ok(pair_li)
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let begin = req.begin.clone();
    let limit = req.limit;
    let pair_li = self.inner.scan_byte(req, byte_max).await?;
    self.record_intent_scan(&begin, limit, &pair_li);
    Ok(pair_li)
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

/// Engine, session, cluster and probe statistics of one HNSW test fixture.
pub(crate) struct ProbeFixture {
  pub(crate) engine: Rc<EngineCtx<ProbeKv>>,
  pub(crate) session: EmbedSqlSession<ProbeKv>,
  pub(crate) metric: Rc<ProbeMetric>,
  pub(crate) cluster: MockCluster,
  pub(crate) keyspace: KeyspaceCodec,
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
}

pub(crate) async fn new_probe_fixture(
  cfg: AnyDbConfig,
  fail_cleanup: bool,
) -> Result<ProbeFixture, TestError> {
  let cluster = MockCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let base = MockTiKvClient::new(cluster.clone(), keyspace.clone());
  let (probe, metric) = ProbeKv::new(base);
  let engine = Rc::new(EngineCtx::from_backend(probe, &cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let org_id = org.org_id;
  let db_id = database.db_id;
  *metric.intent_prefix.borrow_mut() = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  metric.fail_cleanup.set(fail_cleanup);
  let auth = auth_lookup(org, database, role).identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok(ProbeFixture {
    engine,
    session,
    metric,
    cluster,
    keyspace,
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
