//! r14p1: durable epoch-tagged write transaction ids eliminate 32-bit TSO truncation.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, FIRST_NORMAL_TXID, TxIdWatermark, txid_watermark_key};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

/// Wrapper that returns scripted PD TSO values before delegating to the mock cluster.
#[derive(Clone)]
struct ScriptedTsoClient {
  inner: MockTiKvClient,
  queue: Rc<RefCell<VecDeque<u64>>>,
  last_ts: Rc<Cell<u64>>,
}

impl KvIdentity for ScriptedTsoClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ScriptedTsoClient {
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for ScriptedTsoClient {
  async fn tso(&self) -> KvResult<u64> {
    let next = if let Some(ts) = self.queue.borrow_mut().pop_front() {
      let prev = self.last_ts.get();
      assert!(
        ts > prev,
        "scripted TSO must strictly increase: {ts} <= {prev}"
      );
      ts
    } else {
      self
        .inner
        .tso()
        .await?
        .max(self.last_ts.get().saturating_add(1))
    };
    self.last_ts.set(next);
    Ok(next)
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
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
}

fn compose_tso(physical_ms: u64, logical: u64) -> u64 {
  (physical_ms << 18) | logical
}

async fn run_sql<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

fn cell_u32(row: &[Option<Vec<u8>>], col: usize) -> Result<u32, Box<dyn error::Error>> {
  let bytes = row
    .get(col)
    .and_then(Option::as_deref)
    .ok_or("expected non-null u32 cell")?;
  Ok(String::from_utf8_lossy(bytes).parse::<u32>()?)
}

fn cell_i64(row: &[Option<Vec<u8>>], col: usize) -> Result<i64, Box<dyn error::Error>> {
  let bytes = row
    .get(col)
    .and_then(Option::as_deref)
    .ok_or("expected non-null i64 cell")?;
  Ok(String::from_utf8_lossy(bytes).parse::<i64>()?)
}

#[test]
fn colliding_low32_tso_and_reserved_low32_get_distinct_normal_xmin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = AnyDbConfig::default();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let base_client = MockTiKvClient::new(cluster.clone(), codec);
    let ts_queue = Rc::new(RefCell::new(VecDeque::new()));
    let client = ScriptedTsoClient {
      inner: base_client,
      queue: Rc::clone(&ts_queue),
      last_ts: Rc::new(Cell::new(0)),
    };
    let engine = Rc::new(EngineCtx::from_backend(client, &cfg)?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);

    run_sql(
      &mut session,
      "CREATE TABLE r14p1_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    // Verify exact low-32 collision across a 16384 ms physical jump.
    let ts_a = compose_tso(1_700_000_000_000, 3);
    let ts_b = compose_tso(1_700_000_000_000 + 16_384, 3);
    assert_eq!(ts_b.wrapping_sub(ts_a), 1_u64 << 32);
    assert_eq!(ts_a as u32, ts_b as u32);

    ts_queue.borrow_mut().push_back(ts_a);
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (1, 10)").await?;
    ts_queue.borrow_mut().push_back(ts_b);
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (2, 20)").await?;

    let rows = run_sql(&mut session, "SELECT id, xmin FROM r14p1_t ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    let xmin_a = cell_u32(&rows[0], 1)?;
    let xmin_b = cell_u32(&rows[1], 1)?;
    assert!(xmin_a >= FIRST_NORMAL_TXID);
    assert!(xmin_b >= FIRST_NORMAL_TXID);
    assert_ne!(xmin_a, xmin_b);

    let distinct = run_sql(
      &mut session,
      "SELECT count(DISTINCT xmin::text) FROM r14p1_t",
    )
    .await?;
    assert_eq!(cell_i64(&distinct[0], 0)?, 2);

    // Physical multiple of 16384 strictly after ts_b with logical 1 and 2 would
    // truncate to reserved ids 1 and 2 while staying monotonically ordered.
    let res_base_ms = ((1_700_000_000_000_u64 / 16_384) + 10) * 16_384;
    let reserved_1 = compose_tso(res_base_ms, 1);
    let reserved_2 = compose_tso(res_base_ms + 16_384, 2);
    assert_eq!(reserved_1 as u32, 1);
    assert_eq!(reserved_2 as u32, 2);

    ts_queue.borrow_mut().push_back(reserved_1);
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (3, 30)").await?;
    ts_queue.borrow_mut().push_back(reserved_2);
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (4, 40)").await?;

    let res_rows = run_sql(
      &mut session,
      "SELECT id, xmin FROM r14p1_t WHERE id IN (3, 4) ORDER BY id",
    )
    .await?;
    assert_eq!(res_rows.len(), 2);
    let xmin_3 = cell_u32(&res_rows[0], 1)?;
    let xmin_4 = cell_u32(&res_rows[1], 1)?;
    assert!(xmin_3 >= FIRST_NORMAL_TXID);
    assert!(xmin_4 >= FIRST_NORMAL_TXID);
    assert_ne!(xmin_3, xmin_4);

    // Multiple inserts inside one explicit transaction share the exact same xmin.
    run_sql(&mut session, "BEGIN").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (5, 50)").await?;
    run_sql(&mut session, "INSERT INTO r14p1_t VALUES (6, 60)").await?;
    run_sql(&mut session, "COMMIT").await?;
    let multi = run_sql(
      &mut session,
      "SELECT id, xmin FROM r14p1_t WHERE id IN (5, 6) ORDER BY id",
    )
    .await?;
    assert_eq!(multi.len(), 2);
    let xmin_5 = cell_u32(&multi[0], 1)?;
    let xmin_6 = cell_u32(&multi[1], 1)?;
    assert!(xmin_5 >= FIRST_NORMAL_TXID);
    assert_eq!(xmin_5, xmin_6);
    Ok(())
  })
}

#[test]
fn restart_advances_xmin_and_exhaustion_leaves_no_business_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = AnyDbConfig::default();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let engine_a = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      &cfg,
    )?);
    let (org, db, role) = engine_a
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id.get();
    let db_id = db.db_id.get();
    let auth = auth_lookup(org, db, role).identity.clone();
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth.clone());
    run_sql(
      &mut sess_a,
      "CREATE TABLE r14p1_r (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut sess_a, "INSERT INTO r14p1_r VALUES (1, 10)").await?;
    let before = run_sql(&mut sess_a, "SELECT xmin FROM r14p1_r WHERE id = 1").await?;
    let xmin_before = cell_u32(&before[0], 0)?;
    assert!(xmin_before >= FIRST_NORMAL_TXID);
    drop(sess_a);
    drop(engine_a);

    // Simulated restart against the same durable cluster.
    let engine_b = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      &cfg,
    )?);
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth.clone());
    run_sql(&mut sess_b, "INSERT INTO r14p1_r VALUES (2, 20)").await?;
    let after = run_sql(&mut sess_b, "SELECT xmin FROM r14p1_r WHERE id = 2").await?;
    let xmin_after = cell_u32(&after[0], 0)?;
    assert!(xmin_after > xmin_before);

    // Exhaust the durable watermark on a fresh engine so its local cache is empty.
    drop(sess_b);
    drop(engine_b);
    let raw_client = MockTiKvClient::new(cluster, codec);
    let catalog = Catalog::new(raw_client.clone())?;
    let near_end = TxIdWatermark {
      org_id,
      db_id,
      epoch: (u64::from(u32::MAX) + 1 - u64::from(FIRST_NORMAL_TXID))
        / anydb_catalog::TXID_BATCH_SIZE,
    };
    catalog
      .put_raw(
        &txid_watermark_key(org_id, db_id),
        &near_end.encode(),
        TimeoutBudget::empty(),
      )
      .await?;

    let engine_c = Rc::new(EngineCtx::from_backend(raw_client, &cfg)?);
    let mut sess_c = EmbedSqlSession::new(engine_c, auth);
    let failed = run_sql(&mut sess_c, "INSERT INTO r14p1_r VALUES (3, 30)").await;
    assert!(failed.is_err());

    let count = run_sql(&mut sess_c, "SELECT count(*) FROM r14p1_r").await?;
    assert_eq!(cell_i64(&count[0], 0)?, 2);
    Ok(())
  })
}

#[test]
fn matview_create_and_refresh_use_durable_write_xid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);

    run_sql(
      &mut session,
      "CREATE TABLE r14p1_mv_src (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r14p1_mv_src VALUES (1, 10)").await?;
    run_sql(
      &mut session,
      "CREATE MATERIALIZED VIEW r14p1_mv AS SELECT id, v FROM r14p1_mv_src",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r14p1_mv_src VALUES (2, 20)").await?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW r14p1_mv").await?;
    let rows = run_sql(&mut session, "SELECT id, v FROM r14p1_mv ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_i64(&rows[0], 1)?, 10);
    assert_eq!(cell_i64(&rows[1], 1)?, 20);
    Ok(())
  })
}
