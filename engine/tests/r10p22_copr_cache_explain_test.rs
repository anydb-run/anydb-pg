//! End-to-end PG `EXPLAIN (ANALYZE, TIKV)` coprocessor cache hit test (`r10p22`).

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_kv::{
  CoprBatch, CoprCache, CoprCacheCfg, CoprClient, CoprReq, CoprValue, DestroyReq, GetReq, KeyLi,
  KeyPage, KeyspaceCodec, KvClient, KvIdentity, KvResult, REQ_TYPE_DAG, Route, ScanLockReq,
  ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor,
  kvrpcpb::{ExecDetailsV2, ScanDetailV2, TimeDetailV2},
};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::row_prefix;
use anydb_tuple::encode_i64;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type EncodedRow = Vec<Option<Vec<u8>>>;

/// Mock server state shared across handles of one [`CachedKv`] client.
struct CacheState {
  cache: CoprCache,
  data_version: u64,
  dag_exec_cnt: u64,
  next_token: u64,
  payload_map: HashMap<u64, CoprBatch>,
}

/// `MockTiKvClient` wrapper that runs the real [`CoprCache`] protocol.
#[derive(Clone)]
struct CachedKv {
  inner: MockTiKvClient,
  state: Rc<RefCell<CacheState>>,
  force_disabled: Cell<bool>,
}

impl CachedKv {
  fn new(inner: MockTiKvClient, cfg: CoprCacheCfg) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(CacheState {
        cache: CoprCache::new(cfg),
        data_version: 1,
        dag_exec_cnt: 0,
        next_token: 1,
        payload_map: HashMap::new(),
      })),
      force_disabled: Cell::new(!cfg.is_active()),
    }
  }

  fn dag_exec_cnt(&self) -> u64 {
    self.state.borrow().dag_exec_cnt
  }
}

fn encode_token(token: u64, row_cnt: usize) -> Vec<u8> {
  let pad = row_cnt.saturating_mul(16);
  let mut buf = Vec::with_capacity(8_usize.saturating_add(pad));
  buf.extend_from_slice(&token.to_le_bytes());
  buf.resize(8_usize.saturating_add(pad), 1);
  buf
}

fn decode_token(data: &[u8]) -> Option<u64> {
  let bytes: [u8; 8] = data.get(..8)?.try_into().ok()?;
  Some(u64::from_le_bytes(bytes))
}

impl KvIdentity for CachedKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CachedKv {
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

impl KvClient for CachedKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
    self.inner.scan_multi(req_li).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key(req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key_reverse(req).await
  }

  async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    self.inner.scan_key_byte(req, byte_max).await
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
    if req.req_type != REQ_TYPE_DAG || req.task_li.len() != 1 || self.force_disabled.get() {
      let mut batch = self.inner.coprocessor(req).await?;
      batch.is_cache_hit = false;
      return Ok(batch);
    }
    let Some(task) = req.task_li.first() else {
      return self.inner.coprocessor(req).await;
    };
    let region_id = task.region_id;
    let mut wire_req = coprocessor::Request {
      context: None,
      tp: req.req_type,
      data: req.wire_dag_body(),
      range_li: vec![task.range.clone()],
      is_cache_enabled: req.is_cache_enabled,
      cache_if_match_version: req.cache_if_match_version,
      start_ts: req.start_ts,
      schema_ver: 0,
      is_trace_enabled: false,
      paging_size: req.paging_size,
      task_li: Vec::new(),
      connection_id: 0,
      connection_alias: String::new(),
    };
    let (probe, current_version, process_ns) = {
      let mut state = self.state.borrow_mut();
      let probe = state.cache.prepare(&mut wire_req, region_id);
      let min_ms = state.cache.cfg().min_process_ms;
      (
        probe,
        state.data_version,
        min_ms.saturating_mul(1_000_000).saturating_add(1_000_000),
      )
    };
    if wire_req.is_cache_enabled && wire_req.cache_if_match_version == current_version {
      let mut resp = coprocessor::Response {
        is_cache_hit: true,
        cache_last_version: current_version,
        ..coprocessor::Response::default()
      };
      let mut state = self.state.borrow_mut();
      let stat = state.cache.finish(&probe, region_id, &mut resp)?;
      let token = decode_token(&resp.data).unwrap_or(0);
      let mut batch = state.payload_map.get(&token).cloned().unwrap_or_default();
      batch.is_cache_hit = true;
      batch.cache_last_version = current_version;
      batch.cache_stat = stat;
      batch.paging_size = req.paging_size;
      return Ok(batch);
    }
    let mut batch = self.inner.coprocessor(req).await?;
    let mut state = self.state.borrow_mut();
    state.dag_exec_cnt = state.dag_exec_cnt.saturating_add(1);
    let token = state.next_token;
    state.next_token = state.next_token.saturating_add(1);
    let row_cnt = batch.row_cnt();
    let mut resp = coprocessor::Response {
      data: encode_token(token, row_cnt),
      is_cache_hit: false,
      can_be_cached: true,
      cache_last_version: current_version,
      exec_detail_v2: Some(Box::new(ExecDetailsV2 {
        time_detail_v2: Some(TimeDetailV2 {
          process_wall_time_ns: process_ns,
          ..TimeDetailV2::default()
        }),
        scan_detail_v2: Some(ScanDetailV2 {
          processed_version: u64::try_from(row_cnt).unwrap_or(u64::MAX),
          ..ScanDetailV2::default()
        }),
        ..ExecDetailsV2::default()
      })),
      ..coprocessor::Response::default()
    };
    let stat = state.cache.finish(&probe, region_id, &mut resp)?;
    if stat.write_byte > 0 {
      state.payload_map.insert(token, batch.clone());
    }
    batch.is_cache_hit = false;
    batch.cache_last_version = current_version;
    batch.cache_stat = stat;
    Ok(batch)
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

  fn copr_cache_enabled(&self) -> bool {
    !self.force_disabled.get() && self.state.borrow().cache.is_active()
  }
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_row_li(session: &mut EmbedSqlSession<CachedKv>, sql: &str) -> TestResult<Vec<EncodedRow>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}

async fn exec_ok(session: &mut EmbedSqlSession<CachedKv>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

fn text_li(row_li: &[EncodedRow]) -> Vec<String> {
  row_li
    .iter()
    .filter_map(|row| row.first().and_then(|cell| cell.as_deref()))
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .collect()
}

fn seed_sales(cluster: &MockCluster, meta: &TableMeta) {
  let prefix = row_prefix(meta.phys_table_id, meta.scope_id);
  let mut row_li = Vec::with_capacity(3);
  for (id, grp, amount) in [(1_i64, "a", 10_i64), (2, "b", 20), (3, "c", 30)] {
    let mut handle = prefix.clone();
    handle.extend_from_slice(&encode_i64(id));
    row_li.push(CoprRow::new(
      handle,
      vec![
        CoprValue::Int(id),
        CoprValue::Text(grp.into()),
        CoprValue::Int(amount),
      ],
    ));
  }
  cluster.seed_table(meta.phys_table_id, row_li);
}

fn parse_cop_cache_hit(line_li: &[String]) -> Option<u64> {
  let line = line_li.iter().find(|line| line.contains("CopCache hit="))?;
  let rest = line.split("CopCache hit=").nth(1)?;
  let num = rest.split_whitespace().next()?;
  num.parse::<u64>().ok()
}

#[test]
fn explain_analyze_tikv_reports_copr_cache_hit_on_repeat_query() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache_cfg = CoprCacheCfg {
      capacity_byte: 64 * 1024,
      max_result_byte: 16 * 1024,
      max_range_cnt: 4,
      min_process_ms: 1,
    };
    let cfg = AnyDbConfig {
      copr_cache: cache_cfg,
      ..AnyDbConfig::default()
    }
    .validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = CachedKv::new(
      MockTiKvClient::new(cluster.clone(), keyspace),
      cfg.copr_cache_cfg(),
    );
    let mut engine = EngineCtx::from_backend(backend.clone(), cfg.as_inner())?;
    engine.install_copr_client(Rc::new(CoprClient::new(backend.clone())));
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let lookup = auth_lookup(org, database, role);
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);

    exec_ok(
      &mut session,
      "CREATE TABLE sales (id int8 PRIMARY KEY, grp text, amount int4)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO sales VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
    )
    .await?;
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "sales")
      .map(|entry| entry.meta.clone())
      .ok_or("missing sales table metadata")?;
    seed_sales(&cluster, &meta);

    let query = "SELECT id, grp, amount FROM sales WHERE amount >= 20 ORDER BY id";
    let explain_sql = format!("EXPLAIN (ANALYZE, TIKV) {query}");

    let first_explain = text_li(&run_row_li(&mut session, &explain_sql).await?);
    let first_hit = parse_cop_cache_hit(&first_explain)
      .ok_or_else(|| format!("missing CopCache line in first explain: {first_explain:?}"))?;
    assert_eq!(
      first_hit, 0,
      "first execution must miss coprocessor cache: {first_explain:?}"
    );
    assert_eq!(backend.dag_exec_cnt(), 1);
    let first_row_li = run_row_li(&mut session, query).await?;
    assert_eq!(
      first_row_li,
      vec![
        vec![
          Some(b"2".to_vec()),
          Some(b"b".to_vec()),
          Some(b"20".to_vec())
        ],
        vec![
          Some(b"3".to_vec()),
          Some(b"c".to_vec()),
          Some(b"30".to_vec())
        ],
      ]
    );

    let second_explain = text_li(&run_row_li(&mut session, &explain_sql).await?);
    let second_hit = parse_cop_cache_hit(&second_explain)
      .ok_or_else(|| format!("missing CopCache line in second explain: {second_explain:?}"))?;
    assert!(
      second_hit > 0,
      "repeat execution must hit coprocessor cache: {second_explain:?}"
    );
    assert_eq!(
      backend.dag_exec_cnt(),
      1,
      "cache hit must skip re-executing the underlying DAG"
    );
    let second_row_li = run_row_li(&mut session, query).await?;
    assert_eq!(
      second_row_li, first_row_li,
      "cached result must match first execution identically"
    );
    Ok(())
  }))
}
