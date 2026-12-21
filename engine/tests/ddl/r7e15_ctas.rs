//! `CREATE TABLE AS SELECT` column type metadata, concurrency and cleanup.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, SqlType, TimeoutBudget, TimeoutCeiling};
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
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

use crate::{
  simple::{exec, try_exec},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

async fn outcome(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, sql)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn err_sqlstate(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("expected SQL error for: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

async fn seed_session() -> Result<EmbedSqlSession<MockTiKvClient>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      "ctas7e15",
      "ctas7e15_db",
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  Ok(EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org, db, role).identity,
  ))
}

async fn attr_shape(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  table: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = exec(
    session,
    &format!(
      "SELECT attname::text || '|' || atttypid::text || '|' || atttypmod::text || '|' || \
       format_type(atttypid, atttypmod) \
       FROM pg_attribute \
       WHERE attrelid = '{table}'::regclass AND attnum > 0 AND NOT attisdropped \
       ORDER BY attnum"
    ),
  )
  .await?;
  Ok(
    (0..out.row_li.len())
      .map(|row| cell(&out, row, 0))
      .collect(),
  )
}

#[test]
fn ctas_preserves_array_enum_and_typmod_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ctas7e15",
        "ctas7e15_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut s = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db.clone(), role).identity,
    );
    exec(
      &mut s,
      "CREATE TYPE mood AS ENUM ('sad', 'ok');\
       CREATE TABLE src (\
         id int,\
         arr int4[],\
         multi int4[][],\
         en mood,\
         ena mood[],\
         v varchar(10),\
         va varchar(10)[],\
         n numeric(10,2),\
         b bit(8)\
       );\
       INSERT INTO src VALUES (\
         1, ARRAY[1,2], '{{1,2},{3,4}}'::int4[], 'ok', '{sad,ok}'::mood[], 'abc', \
         '{a,b}'::varchar(10)[], 12.34, B'10101010'\
       );",
    )
    .await?;
    let src_shape = attr_shape(&mut s, "src").await?;
    outcome(&mut s, "CREATE TABLE dst AS SELECT * FROM src").await?;
    let dst_shape = attr_shape(&mut s, "dst").await?;
    assert_eq!(dst_shape, src_shape, "star CTAS must preserve column types");

    outcome(
      &mut s,
      "CREATE TABLE proj AS SELECT id, arr, multi, en, ena, v, va, n, b FROM src",
    )
    .await?;
    assert_eq!(
      attr_shape(&mut s, "proj").await?,
      src_shape,
      "projected CTAS must preserve column types"
    );

    outcome(
      &mut s,
      "CREATE TABLE cast_ctas AS SELECT \
         'ok'::mood AS en, '{sad,ok}'::mood[] AS ena, \
         '{{1,2},{3,4}}'::int4[] AS multi, 'abc'::varchar(10) AS v",
    )
    .await?;
    let cast_shape = attr_shape(&mut s, "cast_ctas").await?;
    assert_eq!(cast_shape[0], src_shape[3], "enum cast metadata");
    assert_eq!(cast_shape[1], src_shape[4], "enum array cast metadata");
    assert_eq!(
      cast_shape[2], src_shape[2],
      "multi-dimensional array cast metadata"
    );
    assert_eq!(cast_shape[3], src_shape[5], "varchar typmod cast metadata");

    exec(
      &mut s,
      "INSERT INTO dst VALUES (\
         2, ARRAY[3,4], '{{5,6},{7,8}}'::int4[], 'sad', ARRAY['sad']::mood[], 'xyz', \
         ARRAY['c']::varchar(10)[], 1.5, B'01010101'\
       )",
    )
    .await?;
    let out = exec(&mut s, "SELECT en, ena, multi, v FROM dst WHERE id = 2").await?;
    assert_eq!(cell(&out, 0, 0), "sad");
    assert_eq!(cell(&out, 0, 1), "{sad}");
    assert_eq!(cell(&out, 0, 2), "{{5,6},{7,8}}");
    assert_eq!(cell(&out, 0, 3), "xyz");

    exec(&mut s, "CREATE INDEX dst_en_idx ON dst (en)").await?;
    let out = exec(&mut s, "SELECT count(*) FROM dst WHERE en = 'ok'").await?;
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(
      err_sqlstate(&mut s, "INSERT INTO dst (en) VALUES ('angry')").await?,
      "22P02"
    );
    let dir = engine.probe().dir.borrow();
    let dst = dir.table(org.org_id, db.db_id, "dst").expect("dst table");
    let col_of = |name: &str| {
      dst
        .meta
        .column_li
        .iter()
        .find(|col| col.name.as_str() == name)
        .expect("column")
    };
    assert_eq!(col_of("multi").elem_type, Some(SqlType::Int4));
    assert_eq!(col_of("arr").elem_type, Some(SqlType::Int4));
    assert_eq!(col_of("va").elem_type, Some(SqlType::Varchar));
    let enum_oid = col_of("en").enum_type_oid.expect("enum oid");
    assert_eq!(col_of("ena").enum_type_oid, Some(enum_oid));
    assert_eq!(col_of("ena").elem_type, Some(SqlType::Text));
    Ok(())
  }))
}

#[test]
fn ctas_if_not_exists_skips_fill_across_stale_nodes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let engine_a = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), keyspace.clone()),
      &cfg,
    )?);
    let (org, db, role) = engine_a
      .seed(
        "ctas_race",
        "ctas_race_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth);

    // Warm Node B's local directory before Node A creates the target.
    let engine_b = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), keyspace),
      &cfg,
    )?);
    let auth_b = auth_lookup(org, db, role).identity;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth_b);
    exec(&mut sess_b, "CREATE SCHEMA IF NOT EXISTS warm_b").await?;

    let out = outcome(&mut sess_a, "CREATE TABLE race_ctas AS SELECT 1 AS a").await?;
    assert_eq!(out.tag, "SELECT 1");

    let out = outcome(
      &mut sess_b,
      "CREATE TABLE IF NOT EXISTS race_ctas AS SELECT 2 AS a",
    )
    .await?;
    assert_eq!(out.tag, "SELECT 0");
    let cnt = exec(&mut sess_a, "SELECT count(*) FROM race_ctas").await?;
    assert_eq!(cell(&cnt, 0, 0), "1");
    let val = exec(&mut sess_a, "SELECT a FROM race_ctas").await?;
    assert_eq!(cell(&val, 0, 0), "1");
    Ok(())
  }))
}

#[derive(Clone)]
struct FailDeleteKv {
  inner: MockTiKvClient,
  fail_delete: Rc<Cell<bool>>,
}

impl FailDeleteKv {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      fail_delete: Rc::new(Cell::new(false)),
    }
  }

  fn has_delete(&self, req: &PrewriteReq) -> bool {
    self.fail_delete.get()
      && req
        .mutation_li
        .iter()
        .any(|entry| entry.op == MutOp::Delete)
  }
}

impl KvIdentity for FailDeleteKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FailDeleteKv {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.has_delete(&req) {
      return Err(KvError::RegionError("injected ctas cleanup failure"));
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

impl KvClient for FailDeleteKv {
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

#[test]
fn ctas_failure_propagates_cleanup_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = FailDeleteKv::new(MockTiKvClient::new(cluster, keyspace));
    let engine = Rc::new(EngineCtx::from_backend(client.clone(), &cfg)?);
    let (org, db, role) = engine
      .seed(
        "ctas_cleanup",
        "ctas_cleanup_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    exec(
      &mut s,
      "CREATE TABLE keep (a int); INSERT INTO keep VALUES (1)",
    )
    .await?;
    client.fail_delete.set(true);
    let err = try_exec(&mut s, "CREATE TABLE boom AS SELECT 1 / 0 AS x")
      .await
      .expect_err("CTAS fill must fail");
    assert_eq!(err.sqlstate, "22012");
    let detail = err.detail.as_deref().unwrap_or_default();
    assert!(
      detail.contains("injected ctas cleanup failure"),
      "cleanup failure must be reported in the diagnostic detail: {detail}"
    );
    Ok(())
  }))
}

#[test]
fn ctas_explicit_rollback_and_failed_transaction_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "CREATE TABLE tx_t AS SELECT 1 AS a").await?;
    let skip = outcome(&mut s, "CREATE TABLE IF NOT EXISTS tx_t AS SELECT 2 AS a").await?;
    assert_eq!(skip.tag, "SELECT 0");
    let cnt = exec(&mut s, "SELECT count(*) FROM tx_t").await?;
    assert_eq!(cell(&cnt, 0, 0), "1");
    exec(&mut s, "ROLLBACK").await?;
    // Existing DDL boundary commits table catalog rows immediately, so the
    // relation survives the rollback while its transactional rows are undone.
    let cnt = exec(&mut s, "SELECT count(*) FROM tx_t").await?;
    assert_eq!(cell(&cnt, 0, 0), "0");

    exec(&mut s, "BEGIN").await?;
    assert!(
      try_exec(&mut s, "CREATE TABLE tx_boom AS SELECT 1 / 0 AS x")
        .await
        .is_err()
    );
    assert_eq!(
      err_sqlstate(&mut s, "SELECT 1").await?,
      "25P02",
      "a failed CTAS must abort an explicit transaction"
    );
    exec(&mut s, "ROLLBACK").await?;
    let cnt = exec(
      &mut s,
      "SELECT count(*) FROM pg_class WHERE relname = 'tx_boom'",
    )
    .await?;
    assert_eq!(cell(&cnt, 0, 0), "0");
    Ok(())
  }))
}
