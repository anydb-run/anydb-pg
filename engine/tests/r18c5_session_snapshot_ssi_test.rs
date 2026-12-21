//! Tests for idle session disconnect fast path, O(log N)/O(1) snapshot tracking,
//! SSI lease proof reuse, and Infra `PublishSnapshot` group commit (r18c5).

mod support;

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling, WindowCfg};
use anydb_catalog::{Catalog, CatalogInvalidation, LockWake, MeshLockWake, node_lease_key};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, TopologyRuntime, auth::auth_lookup, run_topology_with_boot,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{AnyDbConfig, CdcFeedSpi, CdcOpen, Result as RuntimeResult, RuntimeCdcFeed};
use hio::{
  MockRuntime,
  chan::{MRx, MTx, mpmc},
  time::{sleep, timeout},
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct KvCounters {
  tso_cnt: Cell<usize>,
  get_cnt: Cell<usize>,
  scan_cnt: Cell<usize>,
  prewrite_cnt: Cell<usize>,
  lease_get_cnt: Cell<usize>,
  lease_prewrite_cnt: Cell<usize>,
}

impl KvCounters {
  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_cnt.set(0);
    self.scan_cnt.set(0);
    self.prewrite_cnt.set(0);
    self.lease_get_cnt.set(0);
    self.lease_prewrite_cnt.set(0);
  }
}

fn is_node_lease_key(key: &[u8], expected: &[u8]) -> bool {
  !expected.is_empty() && key.ends_with(expected)
}

#[derive(Clone)]
struct CountingKv {
  inner: MockTiKvClient,
  lease_key: Rc<Vec<u8>>,
  cnt: Rc<KvCounters>,
}

impl CountingKv {
  fn new(inner: MockTiKvClient, node_id: u64) -> Self {
    Self {
      inner,
      lease_key: Rc::new(node_lease_key(node_id)),
      cnt: Rc::new(KvCounters::default()),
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
    self.cnt.prewrite_cnt.set(self.cnt.prewrite_cnt.get() + 1);
    if req
      .mutation_li
      .iter()
      .any(|m| is_node_lease_key(&m.key, &self.lease_key))
    {
      self
        .cnt
        .lease_prewrite_cnt
        .set(self.cnt.lease_prewrite_cnt.get() + 1);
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

impl KvClient for CountingKv {
  async fn tso(&self) -> KvResult<u64> {
    self.cnt.tso_cnt.set(self.cnt.tso_cnt.get() + 1);
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.cnt.get_cnt.set(self.cnt.get_cnt.get() + 1);
    if req
      .key_li
      .iter()
      .any(|k| is_node_lease_key(k, &self.lease_key))
    {
      self.cnt.lease_get_cnt.set(self.cnt.lease_get_cnt.get() + 1);
    }
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.cnt.scan_cnt.set(self.cnt.scan_cnt.get() + 1);
    self.inner.scan(req).await
  }
  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.cnt.scan_cnt.set(self.cnt.scan_cnt.get() + 1);
    self.inner.scan_reverse(req).await
  }
  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.cnt.scan_cnt.set(self.cnt.scan_cnt.get() + 1);
    self.inner.scan_byte(req, byte_max).await
  }
  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
  }
  async fn get_store_safe_ts(
    &self,
    s: u64,
    b: &[u8],
    e: &[u8],
    bg: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self.inner.get_store_safe_ts(s, b, e, bg, now).await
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

async fn exec<B: KvClient>(session: &mut EmbedSqlSession<B>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))
}

#[test]
fn idle_disconnects_and_normal_commits_skip_tasks_and_lock_wake() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(51),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let kv = CountingKv::new(MockTiKvClient::new(cluster, codec), 51);
    let wake = Rc::new(MeshLockWake::new()?);
    let engine = Rc::new(EngineCtx::from_backend_with_wake(
      kv.clone(),
      &cfg,
      51,
      Rc::clone(&wake),
    )?);
    let (org, db, role) = engine
      .seed("r18c5_idle", "r18c5_idle_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), db.clone(), role).identity;

    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut session, "CREATE TABLE t_idle (id int8 PRIMARY KEY)").await?;
    drop(session);
    for _ in 0..8 {
      hio::yield_now().await;
    }

    kv.cnt.reset();
    let wake_before = wake.epoch();
    for _ in 0..10_000 {
      let idle = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      drop(idle);
    }
    for _ in 0..8 {
      hio::yield_now().await;
    }
    assert_eq!(
      wake.epoch(),
      wake_before,
      "idle session disconnects must not signal lock_wake"
    );
    assert_eq!(kv.cnt.get_cnt.get(), 0, "idle disconnects must not hit KV Get");
    assert_eq!(kv.cnt.scan_cnt.get(), 0, "idle disconnects must not scan KV");
    assert_eq!(
      kv.cnt.prewrite_cnt.get(),
      0,
      "idle disconnects must not write KV"
    );

    // Normal COMMIT and ROLLBACK without advisory/table locks must not wake waiters.
    let mut normal = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut normal, "BEGIN").await?;
    exec(&mut normal, "SELECT 1").await?;
    exec(&mut normal, "COMMIT").await?;
    exec(&mut normal, "BEGIN").await?;
    exec(&mut normal, "SELECT 1").await?;
    exec(&mut normal, "ROLLBACK").await?;
    assert_eq!(
      wake.epoch(),
      wake_before,
      "normal COMMIT/ROLLBACK without locks must not signal lock_wake"
    );

    // Transaction advisory lock MUST release and signal lock_wake on COMMIT.
    exec(&mut normal, "BEGIN").await?;
    exec(&mut normal, "SELECT pg_advisory_xact_lock(42)").await?;
    let wake_before_adv = wake.epoch();
    exec(&mut normal, "COMMIT").await?;
    assert!(
      wake.epoch() > wake_before_adv,
      "COMMIT with held xact advisory lock must signal lock_wake"
    );
    assert_eq!(engine.probe().advisory.held_cnt(), 0);

    // Dropping a session holding a session advisory lock must release it and wake.
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut holder, "SELECT pg_advisory_lock(99)").await?;
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      1,
      "holder must hold session advisory lock before drop"
    );
    let wake_before_drop = wake.epoch();
    drop(holder);
    let woke = timeout(
      Duration::from_secs(1),
      wake.wait_for_change_since(wake_before_drop),
    )
    .await;
    assert_eq!(
      engine.probe().advisory.held_cnt(),
      0,
      "dropping holder must clear held advisory lock"
    );
    assert!(
      matches!(woke, Ok(true)),
      "dropping a session with held advisory lock must signal lock_wake: woke={woke:?} before={wake_before_drop} after={}",
      wake.epoch()
    );

    // Dropping a session owning a temp table must still reclaim it.
    let mut temp_owner = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut temp_owner, "CREATE TEMP TABLE tmp_r18c5 (id int8)").await?;
    drop(temp_owner);
    let mut remaining = 1;
    for _ in 0..256 {
      hio::yield_now().await;
      remaining = engine
        .probe()
        .dir
        .borrow()
        .table_li(org.org_id, db.db_id)
        .filter(|(_, table)| table.temp_owner.is_some())
        .count();
      if remaining == 0 {
        break;
      }
    }
    assert_eq!(remaining, 0, "temp table must be reclaimed on disconnect");
    Ok(())
  })
}

#[test]
fn serializable_reuses_published_lease_without_redundant_get_node_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(52),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let kv = CountingKv::new(MockTiKvClient::new(cluster, codec), 52);
    let engine = Rc::new(EngineCtx::from_backend_with_wake(
      kv.clone(),
      &cfg,
      52,
      Rc::new(MeshLockWake::new()?),
    )?);
    let (org, db, role) = engine
      .seed(
        "r18c5_ssi",
        "r18c5_ssi_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut s_pin = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut s_pin, "CREATE TABLE t_ssi (id int8 PRIMARY KEY)").await?;
    exec(&mut s_pin, "INSERT INTO t_ssi VALUES (1)").await?;

    // First SERIALIZABLE publishes node lease once; no redundant get_node_lease
    // (only 1 CAS Get inside upsert_node_lease; table_lock adds 1 separate check on table access).
    kv.cnt.reset();
    exec(&mut s_pin, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut s_pin, "SELECT id FROM t_ssi").await?;
    let first_ts = engine.oldest_active_start_ts();
    assert!(first_ts > 0);
    assert_eq!(
      kv.cnt.lease_prewrite_cnt.get(),
      1,
      "first SERIALIZABLE must publish SYS_NODE_LEASE once"
    );
    assert_eq!(
      kv.cnt.lease_get_cnt.get(),
      2,
      "expected 1 upsert_node_lease Get + 1 table_lock Get (0 redundant attach get_node_lease)"
    );

    // Subsequent SERIALIZABLE transactions with start_ts >= oldest reuse proof.
    let mut s_fast = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let mut attach_prewrite = 0_usize;
    let mut attach_lease_get = 0_usize;
    let mut commit_lease_get = 0_usize;
    for _ in 0..32 {
      kv.cnt.reset();
      exec(&mut s_fast, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut s_fast, "SELECT 1").await?;
      attach_prewrite += kv.cnt.lease_prewrite_cnt.get();
      attach_lease_get += kv.cnt.lease_get_cnt.get();
      kv.cnt.reset();
      exec(&mut s_fast, "COMMIT").await?;
      commit_lease_get += kv.cnt.lease_get_cnt.get();
    }
    assert_eq!(
      attach_prewrite, 0,
      "reused lease proof must skip SYS_NODE_LEASE writes on attach"
    );
    assert_eq!(
      attach_lease_get, 0,
      "reused lease proof must skip get_node_lease reads on attach"
    );
    assert_eq!(
      commit_lease_get, 32,
      "expected exactly 1 SSI commit-time lease verification per commit"
    );
    kv.cnt.reset();
    for _ in 0..16 {
      exec(&mut s_fast, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut s_fast, "SELECT id FROM t_ssi").await?;
      exec(&mut s_fast, "COMMIT").await?;
    }
    assert_eq!(
      kv.cnt.lease_prewrite_cnt.get(),
      0,
      "reused lease proof over table access must still skip SYS_NODE_LEASE writes"
    );
    assert_eq!(engine.oldest_active_start_ts(), first_ts);
    exec(&mut s_pin, "COMMIT").await?;
    assert_eq!(engine.oldest_active_start_ts(), 0);
    Ok(())
  })
}

#[test]
fn many_concurrent_serializable_snapshots_track_exact_min_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(53),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed(
        "r18c5_min",
        "r18c5_min_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut setup, "CREATE TABLE t_min (id int8 PRIMARY KEY)").await?;
    drop(setup);

    let mut session_li: Vec<(EmbedSqlSession<_>, u64)> = Vec::new();
    for _ in 0..64 {
      let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      exec(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut s, "SELECT id FROM t_min").await?;
      let min_now = engine.oldest_active_start_ts();
      assert!(min_now > 0);
      session_li.push((s, min_now));
    }
    let oldest = session_li[0].1;
    assert_eq!(engine.oldest_active_start_ts(), oldest);

    // Commit newer sessions first: oldest stays pinned.
    while session_li.len() > 1 {
      let (mut last, _) = session_li.pop().ok_or("missing session")?;
      exec(&mut last, "COMMIT").await?;
      assert_eq!(engine.oldest_active_start_ts(), oldest);
    }
    let (mut first, _) = session_li.pop().ok_or("missing oldest session")?;
    exec(&mut first, "COMMIT").await?;
    assert_eq!(engine.oldest_active_start_ts(), 0);
    Ok(())
  })
}

struct SendMock(MockTiKvClient);

// SAFETY: one token is created and only crosses threads inside a capacity-1 channel.
unsafe impl Send for SendMock {}

struct ClientGuard<'a> {
  tx: &'a MTx<mpmc::Ring<SendMock>>,
  client: Option<SendMock>,
}

impl ClientGuard<'_> {
  fn as_client(&self) -> KvResult<&MockTiKvClient> {
    self
      .client
      .as_ref()
      .map(|inner| &inner.0)
      .ok_or(KvError::RegionError("shared mock client token missing"))
  }
}

impl Drop for ClientGuard<'_> {
  fn drop(&mut self) {
    if let Some(client) = self.client.take() {
      let _ = self.tx.send(client);
    }
  }
}

type WindowList = Vec<(u64, Rc<AdaptiveWindow>)>;

thread_local! {
  static HUB: RefCell<Option<Rc<TxnHeartbeatHub<SharedClient>>>> =
    const { RefCell::new(None) };
  static WINDOW_LI: RefCell<WindowList> =
    const { RefCell::new(Vec::new()) };
}

struct SharedClient {
  keyspace: KeyspaceCodec,
  cluster_id: u64,
  client_tx: MTx<mpmc::Ring<SendMock>>,
  client_rx: MRx<mpmc::Ring<SendMock>>,
}

impl Clone for SharedClient {
  fn clone(&self) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(self.keyspace.id(), self.keyspace.name()),
      cluster_id: self.cluster_id,
      client_tx: self.client_tx.clone(),
      client_rx: self.client_rx.clone(),
    }
  }
}

// SAFETY: clones rebuild their own `KeyspaceCodec`; the inner mock client token is exclusive.
unsafe impl Send for SharedClient {}
// SAFETY: channel endpoints are `Sync` and the inner mock client is never shared concurrently.
unsafe impl Sync for SharedClient {}

impl SharedClient {
  fn new(cluster: MockCluster, keyspace: KeyspaceCodec) -> KvResult<Self> {
    let cluster_id = cluster.cluster_id();
    let (client_tx, client_rx) = mpmc::bounded_block::<SendMock>(1);
    client_tx
      .send(SendMock(MockTiKvClient::new(cluster, keyspace.clone())))
      .map_err(|_| KvError::RegionError("shared mock token init failed"))?;
    Ok(Self {
      keyspace,
      cluster_id,
      client_tx,
      client_rx,
    })
  }

  fn lock_client(&self) -> KvResult<ClientGuard<'_>> {
    let client = self
      .client_rx
      .recv_timeout(Duration::from_secs(30))
      .map_err(|_| KvError::RegionError("shared mock client token timed out"))?;
    Ok(ClientGuard {
      tx: &self.client_tx,
      client: Some(client),
    })
  }
}

impl KvIdentity for SharedClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    self.cluster_id
  }
}

impl KvTxnRpc for SharedClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.lock_client()?.as_client()?.prewrite(req).await
  }
  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.lock_client()?.as_client()?.commit(req).await
  }
  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.lock_client()?.as_client()?.rollback(req).await
  }
  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.lock_client()?.as_client()?.pessimistic_lock(req).await
  }
  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self
      .lock_client()?
      .as_client()?
      .pessimistic_rollback(req)
      .await
  }
  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self
      .lock_client()?
      .as_client()?
      .check_secondary_lock(req)
      .await
  }
  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.lock_client()?.as_client()?.check_txn_status(req).await
  }
  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.lock_client()?.as_client()?.resolve_lock(req).await
  }
  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.lock_client()?.as_client()?.heartbeat(req).await
  }
  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.lock_client()?.as_client()?.flush(req).await
  }
  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_client()?.as_client()?.buffer_get(req).await
  }
}

impl KvClient for SharedClient {
  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    Some(HUB.with(|cell| {
      cell
        .borrow_mut()
        .get_or_insert_with(|| TxnHeartbeatHub::spawn(self.clone()))
        .clone()
    }))
  }
  async fn tso(&self) -> KvResult<u64> {
    self.lock_client()?.as_client()?.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_client()?.as_client()?.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.lock_client()?.as_client()?.scan(req).await
  }
  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.lock_client()?.as_client()?.scan_reverse(req).await
  }
  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .lock_client()?
      .as_client()?
      .scan_byte(req, byte_max)
      .await
  }
  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.lock_client()?.as_client()?.scan_lock(req).await
  }
  async fn get_store_safe_ts(
    &self,
    s: u64,
    b: &[u8],
    e: &[u8],
    bg: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .lock_client()?
      .as_client()?
      .get_store_safe_ts(s, b, e, bg, now)
      .await
  }
  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.lock_client()?.as_client()?.coprocessor(req).await
  }
  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.lock_client()?.as_client()?.destroy_range(req).await
  }
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self
      .lock_client()
      .ok()
      .and_then(|g| g.as_client().ok().map(|c| c.route(start, end)))
      .unwrap_or_default()
  }
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    WINDOW_LI.with(|cell| {
      let mut window_li = cell.borrow_mut();
      if let Some((_, window)) = window_li.iter().find(|(id, _)| *id == store_id) {
        return Rc::clone(window);
      }
      let window = Rc::new(AdaptiveWindow::new(WindowCfg::new()));
      window_li.push((store_id, Rc::clone(&window)));
      window
    })
  }
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self
      .lock_client()
      .ok()
      .and_then(|g| {
        g.as_client()
          .ok()
          .map(|c| c.route_prefix(start, end, max_region))
      })
      .unwrap_or_default()
  }
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self
      .lock_client()
      .ok()
      .and_then(|g| {
        g.as_client()
          .ok()
          .map(|c| c.route_suffix(lower, upper, max_region))
      })
      .unwrap_or_default()
  }
  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .lock_client()?
      .as_client()?
      .warm_prefix(start, end, max_region, budget)
      .await
  }
  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .lock_client()?
      .as_client()?
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self
      .lock_client()
      .ok()
      .and_then(|g| g.as_client().ok().and_then(|c| c.region_cnt(key_li)))
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self
      .lock_client()?
      .as_client()?
      .warm_region_cnt(key_li)
      .await
  }
}

struct SharedCdcFeed;

impl CdcFeedSpi for SharedCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(None)
  }
  fn abort(&mut self) {}
}

impl CdcOpen<SharedClient> for SharedCdcFeed {
  fn open(
    _client: &SharedClient,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

#[test]
fn multicore_workers_publish_and_reuse_snapshot_lease() -> TestResult {
  let node_id = 91_u32;
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let cluster = MockCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let shared = SharedClient::new(cluster, codec)?;
  let check = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let plugin_set = PluginSet::new();
  let (w1_done_tx, w1_done_rx) = mpmc::bounded_async::<()>(1);
  let (w2_done_tx, w2_done_rx) = mpmc::bounded_async::<()>(1);

  let _boot_li = run_topology_with_boot::<SharedClient, SharedCdcFeed, _, _, _, _>(
    cfg,
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: move |cfg, _core| {
        let client = shared.clone();
        async move {
          EngineCtx::from_backend_with_wake(client, &cfg, node_id, Rc::new(MeshLockWake::new()?))
        }
      },
    },
    &stop_rx,
    &source_rx,
    move |core, engine, _| {
      let stop_tx = stop_tx.clone();
      let check = check.clone();
      let w1_done_tx = w1_done_tx.clone();
      let w1_done_rx = w1_done_rx.clone();
      let w2_done_tx = w2_done_tx.clone();
      let w2_done_rx = w2_done_rx.clone();
      async move {
        let (org, db, role) = engine
          .seed(
            &format!("r18c5_mc_{core}"),
            &format!("r18c5_mc_db_{core}"),
            "admin",
            TimeoutCeiling::default(),
          )
          .await
          .map_err(|err| err.to_string())?;
        let auth = auth_lookup(org, db, role).identity;
        let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
        exec(&mut session, "CREATE TABLE t_mc (id int8 PRIMARY KEY)").await?;
        for _ in 0..16 {
          exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
          exec(&mut session, "SELECT id FROM t_mc").await?;
          exec(&mut session, "COMMIT").await?;
        }
        let catalog = Catalog::new(check).map_err(|err| err.to_string())?;
        let lease = catalog
          .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?
          .ok_or_else(|| String::from("node lease missing after multicore SSI burst"))?;
        if lease.oldest_active_start_ts == 0 {
          return Err(String::from(
            "published node lease must record oldest_active_start_ts",
          ));
        }
        if core == 1 {
          w1_done_tx
            .send(())
            .await
            .map_err(|_| String::from("w1 signal failed"))?;
          w2_done_rx
            .recv()
            .await
            .map_err(|_| String::from("w2 dropped"))?;
          sleep(Duration::from_millis(5)).await;
          drop(stop_tx);
        } else {
          w2_done_tx
            .send(())
            .await
            .map_err(|_| String::from("w2 signal failed"))?;
          w1_done_rx
            .recv()
            .await
            .map_err(|_| String::from("w1 dropped"))?;
        }
        Ok(())
      }
    },
  )?;
  Ok(())
}
