//! Regression test for `r36p09`: steady-state autocommit weak table-lock
//! statements must keep `SchemaValidator` warm with zero `SYS_META_OBJ` gets
//! once the node lease proof is verified, instead of issuing a synchronous
//! `check_schema_fence` RPC and wiping the local proof on every statement.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{SYS_META_OBJ, table_id_of};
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
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup, engine::EngineCtx};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Wrapper around `MockTiKvClient` counting `get` calls against `SYS_META_OBJ`.
#[derive(Clone)]
struct CountingKv {
  inner: MockTiKvClient,
  meta_obj_get_cnt: Rc<Cell<u64>>,
}

impl CountingKv {
  fn new(inner: MockTiKvClient, meta_obj_get_cnt: Rc<Cell<u64>>) -> Self {
    Self {
      inner,
      meta_obj_get_cnt,
    }
  }
}

impl KvIdentity for CountingKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingKv {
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

impl KvClient for CountingKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    for key in &req.key_li {
      if table_id_of(key) == Some(SYS_META_OBJ) {
        self
          .meta_obj_get_cnt
          .set(self.meta_obj_get_cnt.get().saturating_add(1));
      }
    }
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
  fn route_suffix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(start, end, max_region)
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
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(start, end, max_region, budget).await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

async fn run_sql(
  session: &mut EmbedSqlSession<CountingKv>,
  text: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

#[test]
fn r36p09_steady_autocommit_weak_lock_issues_zero_meta_obj_gets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = AnyDbConfig::default();
    let name = cfg.keyspace_prefix();
    cluster.add_keyspace(name);
    let codec = cluster.codec(name)?;
    let meta_obj_get_cnt = Rc::new(Cell::new(0_u64));
    let raw_kv = MockTiKvClient::new(cluster.clone(), codec);
    let kv = CountingKv::new(raw_kv, Rc::clone(&meta_obj_get_cnt));
    let engine = Rc::new(EngineCtx::from_backend(kv, &cfg)?);
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let (org, db, role) = engine
      .seed("r36p09_org", "r36p09_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE kv_hot (id INT PRIMARY KEY, v INT)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO kv_hot VALUES (1, 10)").await?;
    // First SELECT warms the local schema proof.
    let rows = run_sql(&mut session, "SELECT v FROM kv_hot WHERE id = 1").await?;
    assert_eq!(rows.len(), 1);

    let before = meta_obj_get_cnt.get();
    for _ in 0..8 {
      let rows = run_sql(&mut session, "SELECT v FROM kv_hot WHERE id = 1").await?;
      assert_eq!(rows.len(), 1);
    }
    let after = meta_obj_get_cnt.get();
    assert_eq!(
      after, before,
      "steady-state autocommit SELECT must perform 0 SYS_META_OBJ gets (before={before}, after={after})"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
