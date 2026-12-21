//! Regression coverage for `r7d13`: DDL existence checks use O(1) point
//! lookups (`SYS_META_NAME`) with zero full-catalog scans, while still
//! detecting cross-node conflicts before local directory reloads.

use std::{cell::RefCell, error, fmt::Display, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_catalog::{is_meta_table, table_id_of};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::resolve_keyspace;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct ScanCountKv {
  inner: MockTiKvClient,
  scan_table_li: Rc<RefCell<Vec<Option<i64>>>>,
}

impl ScanCountKv {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      scan_table_li: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset_scan_cnt(&self) {
    self.scan_table_li.borrow_mut().clear();
  }

  fn scan_tables(&self) -> Vec<Option<i64>> {
    self.scan_table_li.borrow().clone()
  }

  fn meta_scan_cnt(&self) -> usize {
    self
      .scan_table_li
      .borrow()
      .iter()
      .filter(|tid| tid.is_some_and(is_meta_table))
      .count()
  }
}

impl KvIdentity for ScanCountKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for ScanCountKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .scan_table_li
      .borrow_mut()
      .push(table_id_of(&req.begin));
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: anydb_kv::ScanLockReq) -> KvResult<anydb_kv::ScanLockResp> {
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

impl KvTxnRpc for ScanCountKv {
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

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

async fn exec(
  session: &mut EmbedSqlSession<ScanCountKv>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut tag = String::new();
  for item in out {
    if let ExecOutput::Command { cmd_tag } = item {
      tag = cmd_tag.to_string();
    }
  }
  Ok(tag)
}

async fn exec_err(
  session: &mut EmbedSqlSession<ScanCountKv>,
  sql: &str,
) -> Result<Box<PgDiag>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(boxed(format!("expected SQL failure for: {sql}"))),
    Err(err) => Ok(err),
  }
}

#[test]
fn ddl_if_exists_if_not_exists_and_cross_node_conflicts_never_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = resolve_keyspace(&cluster, &cfg)?;

    let kv_a = ScanCountKv::new(MockTiKvClient::new(cluster.clone(), keyspace.clone()));
    let engine_a = Rc::new(EngineCtx::from_backend(kv_a.clone(), &cfg)?);
    let (org, db, role) = engine_a
      .seed("acme", "db1", "alice", Default::default())
      .await?;
    let auth_a = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth_a);

    // Warm up lazy db load and role/ACL directory on Node A and Node B before
    // asserting zero-scan DDL existence checks.
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS warmup_ns").await?;
    // Preload Node B BEFORE Node A creates objects so Node B's local directory
    // does not contain any of the objects Node A is about to create.
    let kv_b = ScanCountKv::new(MockTiKvClient::new(cluster.clone(), keyspace));
    let engine_b = Rc::new(EngineCtx::from_backend(kv_b.clone(), &cfg)?);
    let auth_b = auth_lookup(org, db, role).identity;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth_b);
    // Trigger lazy db load + ACL warm-up on Node B before measuring conflict checks.
    exec(&mut sess_b, "CREATE SCHEMA IF NOT EXISTS warmup_b_ns").await?;

    // Node A creates objects of every DDL kind with zero catalog metadata scans.
    kv_a.reset_scan_cnt();
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE SCHEMA meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(
      &mut sess_a,
      "CREATE TABLE IF NOT EXISTS items (id int8 PRIMARY KEY, val text)",
    )
    .await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE TABLE meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(
      &mut sess_a,
      "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok', 'bad')",
    )
    .await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE TYPE meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(&mut sess_a, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE SEQUENCE meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(
      &mut sess_a,
      "CREATE VIEW item_v AS SELECT id, val FROM items",
    )
    .await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE VIEW meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(&mut sess_a, "CREATE PUBLICATION item_pub FOR TABLE items").await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE PUBLICATION meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(&mut sess_a, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE EXTENSION meta-scanned {:?}",
      kv_a.scan_tables()
    );
    exec(
      &mut sess_a,
      "CREATE FUNCTION add_one(x int4) RETURNS int4 AS $$ SELECT x + 1 $$ LANGUAGE SQL",
    )
    .await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "CREATE FUNCTION meta-scanned {:?}",
      kv_a.scan_tables()
    );

    // Repeated IF NOT EXISTS / DROP IF EXISTS on Node A perform zero scans.
    kv_a.reset_scan_cnt();
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    exec(&mut sess_a, "CREATE TABLE IF NOT EXISTS items (id int8)").await?;
    exec(&mut sess_a, "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok')").await?;
    exec(&mut sess_a, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    exec(&mut sess_a, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    exec(&mut sess_a, "DROP TABLE IF EXISTS missing_tbl").await?;
    exec(&mut sess_a, "DROP SCHEMA IF EXISTS missing_ns").await?;
    exec(&mut sess_a, "DROP SEQUENCE IF EXISTS missing_seq").await?;
    exec(&mut sess_a, "DROP VIEW IF EXISTS missing_v").await?;
    exec(&mut sess_a, "DROP EXTENSION IF EXISTS missing_ext").await?;
    exec(&mut sess_a, "DROP POLICY IF EXISTS missing_pol ON items").await?;
    exec(&mut sess_a, "DROP TRIGGER IF EXISTS missing_trg ON items").await?;
    exec(
      &mut sess_a,
      "ALTER TABLE IF EXISTS missing_tbl ADD COLUMN x int4",
    )
    .await?;
    assert_eq!(
      kv_a.meta_scan_cnt(),
      0,
      "IF EXISTS / IF NOT EXISTS DDL must perform zero catalog scans: {:?}",
      kv_a.scan_tables()
    );

    // Node B (whose in-memory dir predates Node A's commits) checks live storage
    // via O(1) point lookups and detects every conflict with scan_cnt == 0.
    kv_b.reset_scan_cnt();
    assert_eq!(
      exec_err(&mut sess_b, "CREATE SCHEMA ns_a").await?.sqlstate,
      "42P06"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE TABLE items (id int8)")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE TYPE mood AS ENUM ('x')")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE SEQUENCE item_seq")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE VIEW item_v AS SELECT 1")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE PUBLICATION item_pub FOR ALL TABLES")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE EXTENSION pg_trgm")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(
        &mut sess_b,
        "CREATE FUNCTION add_one(x int4) RETURNS int4 AS $$ SELECT x $$ LANGUAGE SQL",
      )
      .await?
      .sqlstate,
      "42723"
    );
    // Also IF NOT EXISTS on Node B succeeds cleanly with zero scans.
    exec(&mut sess_b, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    exec(&mut sess_b, "CREATE TABLE IF NOT EXISTS items (id int8)").await?;
    exec(&mut sess_b, "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok')").await?;
    exec(&mut sess_b, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    exec(&mut sess_b, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    assert_eq!(
      kv_b.meta_scan_cnt(),
      0,
      "cross-node conflict and IF NOT EXISTS checks must perform zero meta scans: {:?}",
      kv_b.scan_tables()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
