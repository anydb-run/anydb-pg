//! `r31p07`: concurrent same-core DML must stage HNSW markers while a flush
//! holds the per-index lock across an await.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling, strinc};
use anydb_catalog::hnsw_intent_db_prefix;
use anydb_index::{Handle, KvHnswIndex, VectorMetric};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, DestroyReq, GetReq, KeyLi, KeyPage, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, spawn_local, yield_now};
use hio_sync::Notify;
use hnsw::{run_sql, scalar_text};
use mapping::index_spec;
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Gates one asynchronous marker read inside the post-commit HNSW flush.
struct FlushGate {
  armed: Cell<bool>,
  entered: Cell<bool>,
  release: Notify,
  prefix: RefCell<Vec<u8>>,
}

impl FlushGate {
  /// Creates an unarmed gate.
  fn new() -> Self {
    Self {
      armed: Cell::new(false),
      entered: Cell::new(false),
      release: Notify::new(),
      prefix: RefCell::new(Vec::new()),
    }
  }
}

/// Forwarding client that pauses one marker read without blocking the core.
#[derive(Clone)]
struct GateKv {
  inner: MockTiKvClient,
  gate: Rc<FlushGate>,
}

impl KvIdentity for GateKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for GateKv {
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

impl KvClient for GateKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let prefix = self.gate.prefix.borrow().clone();
    if self.gate.armed.get()
      && !prefix.is_empty()
      && req.key_li.iter().any(|key| key.starts_with(&prefix))
    {
      self.gate.armed.set(false);
      self.gate.entered.set(true);
      self.gate.release.notified().await;
    }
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

/// Logical marker keys currently stored in the cluster.
fn marker_keys(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let end = strinc(prefix).ok_or("marker prefix has no successor")?;
  let packed = codec.pack_range(prefix, &end);
  Ok(
    cluster
      .scan_range(&packed.start, &packed.end, cluster.tso_one(), 1_000)
      .into_iter()
      .filter_map(|(key, _)| codec.strip_key(&key).ok().map(|logical| logical.to_vec()))
      .collect(),
  )
}

#[test]
fn concurrent_insert_stages_marker_while_flush_holds_index_lock() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let cfg = AnyDbConfig::default().validate()?;
      let cluster = MockCluster::new();
      let codec = support::resolve_keyspace(&cluster, cfg.as_inner())?;
      let gate = Rc::new(FlushGate::new());
      let backend = GateKv {
        inner: MockTiKvClient::new(cluster.clone(), codec.clone()),
        gate: Rc::clone(&gate),
      };
      let mut engine = EngineCtx::from_backend(backend.clone(), cfg.as_inner())?;
      engine.install_copr_client(Rc::new(CoprClient::new(backend)));
      let engine = Rc::new(engine);
      let (org, database, role) = engine
        .seed(
          "r31p07",
          "r31p07_db",
          "r31p07_user",
          TimeoutCeiling::default(),
        )
        .await
        .map_err(|err| err.to_string())?;
      let org_id = org.org_id;
      let db_id = database.db_id;
      let auth = auth_lookup(org, database, role).identity;
      let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      run_sql(&mut setup, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut setup,
        "CREATE TABLE t (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut setup,
        "CREATE INDEX t_hnsw ON t USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut setup, "t", "t_hnsw", "i").await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "t")
        .ok_or("table t is not resident")?
        .meta
        .table_id
        .get();
      let intent_prefix = hnsw_intent_db_prefix(org_id.get(), db_id.get());
      gate.prefix.replace(intent_prefix.clone());
      gate.armed.set(true);

      let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth);
      let insert_a =
        spawn_local(
          async move { run_sql(&mut session_a, "INSERT INTO t VALUES (1, '[1,0,0]')").await },
        );
      let mut reached = false;
      for _ in 0..2_000 {
        if gate.entered.get() {
          reached = true;
          break;
        }
        yield_now().await;
      }
      assert!(reached, "flush did not reach its marker read");

      let insert_b =
        spawn_local(
          async move { run_sql(&mut session_b, "INSERT INTO t VALUES (2, '[0,1,0]')").await },
        );
      let marker_b = anydb_catalog::hnsw_intent_key(
        org_id.get(),
        db_id.get(),
        table_id,
        spec.index_id.get(),
        0,
        &Handle::Int(2).encode_handle(),
      );
      let mut staged_while_paused = false;
      for _ in 0..2_000 {
        if marker_keys(&cluster, &codec, &intent_prefix)?.contains(&marker_b) {
          staged_while_paused = true;
          break;
        }
        yield_now().await;
      }
      assert!(
        staged_while_paused,
        "concurrent DML skipped the HNSW marker while flush held the index lock"
      );

      gate.release.notify_one();
      insert_a.await??;
      insert_b.await??;
      assert!(
        marker_keys(&cluster, &codec, &intent_prefix)?.is_empty(),
        "both flush waiters must retire their markers"
      );
      assert_eq!(
        scalar_text(&mut setup, "SELECT count(*) FROM t").await?,
        "2"
      );
      let probe = KvHnswIndex::new(engine.kv_backend(), spec, VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();
      for id in [1_i64, 2_i64] {
        assert!(
          probe
            .node_of_handle(&Handle::Int(id), budget)
            .await
            .map_err(|err| err.to_string())?
            .is_some(),
          "HNSW row {id} must be bound after both flushes complete"
        );
      }
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
