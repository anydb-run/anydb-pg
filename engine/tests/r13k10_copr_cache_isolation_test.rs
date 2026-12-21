//! Per-instance coprocessor cache config isolation across PG engines (`r13k10`).

use std::{cell::RefCell, error, rc::Rc, time::Instant};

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
use anydb_runtime::{AnyDbConfig, ValidatedConfig};
use anydb_store::row_prefix;
use anydb_tuple::encode_i64;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type EncodedRow = Vec<Option<Vec<u8>>>;

struct CacheState {
  cache: CoprCache,
  next_token: u64,
  payload_map: HashMap<u64, CoprBatch>,
}

#[derive(Clone)]
struct CachedKv {
  inner: MockTiKvClient,
  state: Rc<RefCell<CacheState>>,
}

impl CachedKv {
  fn new(inner: MockTiKvClient, cfg: CoprCacheCfg) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(CacheState {
        cache: CoprCache::new(cfg),
        next_token: 1,
        payload_map: HashMap::new(),
      })),
    }
  }

  fn cache_cfg(&self) -> CoprCacheCfg {
    self.state.borrow().cache.cfg()
  }
}

fn encode_token(token: u64) -> Vec<u8> {
  let mut buf = vec![0_u8; 32];
  buf[..8].copy_from_slice(&token.to_le_bytes());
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
    if req.req_type != REQ_TYPE_DAG || req.task_li.len() != 1 || !self.copr_cache_enabled() {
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
    let probe = self
      .state
      .borrow_mut()
      .cache
      .prepare(&mut wire_req, region_id);
    if wire_req.is_cache_enabled && wire_req.cache_if_match_version == 1 {
      let mut resp = coprocessor::Response {
        is_cache_hit: true,
        cache_last_version: 1,
        ..coprocessor::Response::default()
      };
      let mut state = self.state.borrow_mut();
      let stat = state.cache.finish(&probe, region_id, &mut resp)?;
      let token = decode_token(&resp.data).unwrap_or(0);
      let mut batch = state.payload_map.get(&token).cloned().unwrap_or_default();
      batch.is_cache_hit = true;
      batch.cache_last_version = 1;
      batch.cache_stat = stat;
      return Ok(batch);
    }
    let mut batch = self.inner.coprocessor(req).await?;
    let mut state = self.state.borrow_mut();
    let token = state.next_token;
    state.next_token = state.next_token.saturating_add(1);
    let row_cnt = batch.row_cnt();
    let mut resp = coprocessor::Response {
      data: encode_token(token),
      is_cache_hit: false,
      can_be_cached: true,
      cache_last_version: 1,
      exec_detail_v2: Some(Box::new(ExecDetailsV2 {
        time_detail_v2: Some(TimeDetailV2 {
          process_wall_time_ns: 10_000_000,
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
    batch.cache_last_version = 1;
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
    self.state.borrow().cache.is_active()
  }
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_row_li(
  session: &mut EmbedSqlSession<CachedKv>,
  sql: &str,
) -> TestResult<Vec<EncodedRow>> {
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

fn seed_items(cluster: &MockCluster, meta: &TableMeta) {
  let mut handle = row_prefix(meta.phys_table_id);
  handle.extend_from_slice(&encode_i64(1));
  let row_li = vec![CoprRow::new(
    handle,
    vec![CoprValue::Int(1), CoprValue::Int(42)],
  )];
  cluster.seed_table(meta.phys_table_id, row_li);
}

fn parse_cop_cache_hit(line_li: &[String]) -> Option<u64> {
  let line = line_li.iter().find(|line| line.contains("CopCache hit="))?;
  let rest = line.split("CopCache hit=").nth(1)?;
  let num = rest.split_whitespace().next()?;
  num.parse::<u64>().ok()
}

async fn build_engine(cfg: &ValidatedConfig) -> TestResult<(CachedKv, EmbedSqlSession<CachedKv>)> {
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
    "CREATE TABLE items (id int8 PRIMARY KEY, val int4)",
  )
  .await?;
  exec_ok(&mut session, "INSERT INTO items VALUES (1, 42)").await?;
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, "items")
    .map(|entry| entry.meta.clone())
    .ok_or("missing items table metadata")?;
  seed_items(&cluster, &meta);
  Ok((backend, session))
}

async fn assert_pair_isolated(first_a: bool) -> TestResult {
  let cfg_b_val = CoprCacheCfg {
    capacity_byte: 4096,
    max_result_byte: 1024,
    max_range_cnt: 4,
    min_process_ms: 1,
  };
  let cfg_b_alt = CoprCacheCfg {
    capacity_byte: 16384,
    max_result_byte: 2048,
    max_range_cnt: 8,
    min_process_ms: 1,
  };

  let (cfg_a, cfg_b) = if first_a {
    let a = AnyDbConfig {
      copr_cache: CoprCacheCfg::DISABLED,
      ..AnyDbConfig::default()
    }
    .validate()?;
    let b = AnyDbConfig {
      copr_cache: cfg_b_val,
      ..AnyDbConfig::default()
    }
    .validate()?;
    (a, b)
  } else {
    let b = AnyDbConfig {
      copr_cache: cfg_b_val,
      ..AnyDbConfig::default()
    }
    .validate()?;
    let a = AnyDbConfig {
      copr_cache: CoprCacheCfg::DISABLED,
      ..AnyDbConfig::default()
    }
    .validate()?;
    (a, b)
  };

  // Validate an invalid B config and rebuild B with another capacity before
  // constructing either engine/client lazily.
  let err = AnyDbConfig {
    copr_cache: CoprCacheCfg {
      capacity_byte: 1024,
      max_result_byte: 2048,
      ..cfg_b_val
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("invalid cache config must fail validation");
  assert!(err.to_string().contains("copr_cache"));

  let cfg_b_rebuilt = AnyDbConfig {
    copr_cache: cfg_b_alt,
    ..AnyDbConfig::default()
  }
  .validate()?;

  let (kv_a, mut session_a) = build_engine(&cfg_a).await?;
  let (kv_b, mut session_b) = build_engine(&cfg_b).await?;
  let (kv_b_rebuilt, _session_b_rebuilt) = build_engine(&cfg_b_rebuilt).await?;

  assert!(!kv_a.copr_cache_enabled());
  assert_eq!(kv_a.cache_cfg(), CoprCacheCfg::DISABLED);
  assert!(kv_b.copr_cache_enabled());
  assert_eq!(kv_b.cache_cfg().capacity_byte, cfg_b_val.capacity_byte);
  assert_eq!(
    kv_b_rebuilt.cache_cfg().capacity_byte,
    cfg_b_alt.capacity_byte
  );

  let explain_sql = "EXPLAIN (ANALYZE, TIKV) SELECT id, val FROM items WHERE val >= 10 ORDER BY id";
  let _ = run_row_li(&mut session_a, explain_sql).await?;
  let second_a = text_li(&run_row_li(&mut session_a, explain_sql).await?);
  assert_eq!(
    parse_cop_cache_hit(&second_a),
    Some(0),
    "disabled engine A must never hit cache: {second_a:?}"
  );

  let _ = run_row_li(&mut session_b, explain_sql).await?;
  let second_b = text_li(&run_row_li(&mut session_b, explain_sql).await?);
  assert!(
    parse_cop_cache_hit(&second_b).is_some_and(|hit| hit > 0),
    "enabled engine B must hit cache: {second_b:?}"
  );
  Ok(())
}

#[test]
fn interleaved_copr_cache_validation_isolates_instances_in_both_orders() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    assert_pair_isolated(true).await?;
    assert_pair_isolated(false).await?;
    Ok(())
  }))
}
