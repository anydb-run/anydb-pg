//! Multi-core lease publication isolation, failure propagation and fast shutdown tests (r15k1).

mod support;

use std::{
  cell::RefCell,
  error,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AdaptiveWindow, EngineKind, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutCeiling, Tso,
  WindowCfg,
};
use anydb_catalog::{Catalog, CatalogInvalidation, MeshLockWake, NodeLease};
use anydb_cdc::{CdcChangeBatch, InvalidationKey, PipelineCfg};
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
  EmbedSqlSession, EngineCtx, RuntimeInvalidation, TopologyRuntime,
  auth::auth_lookup,
  instance::{
    InvalidationRx,
    topology::{CoreReport, NodeCoordinator, NodeWatermarkSummary},
  },
  run_topology_with_boot,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{AnyDbConfig, CdcFeedSpi, CdcOpen, Result as RuntimeResult, RuntimeCdcFeed};
use anydb_usage::{TiKvUsageStore, UsageStore, UsageTarget, raw_hour_range};
use hio::{
  MockRuntime,
  chan::{MAsyncRx, MRx, MTx, mpmc, spsc},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

const LEASE_TTL_MS: u64 = 30_000;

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
  static HUB: RefCell<Option<Rc<TxnHeartbeatHub<SharedClient>>>> = const { RefCell::new(None) };
  static WINDOW_LI: RefCell<WindowList> = const { RefCell::new(Vec::new()) };
}

/// Thread-safe forwarding client sharing one `MockCluster` across topology cores.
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

async fn exec<B: KvClient>(session: &mut EmbedSqlSession<B>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))
}

async fn seed_table<B: KvClient>(
  engine: &Rc<EngineCtx<B>>,
  org_name: &str,
  db_name: &str,
  table_name: &str,
) -> Result<(EmbedSqlSession<B>, anydb_engine_spi::SessionIdentity), String> {
  let (org, db, role) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let identity = auth_lookup(org, db, role).identity;
  let mut session = EmbedSqlSession::new(Rc::clone(engine), identity.clone());
  exec(
    &mut session,
    &format!("CREATE TABLE {table_name} (id int8 PRIMARY KEY)"),
  )
  .await?;
  Ok((session, identity))
}

fn new_shared_client(cfg: &AnyDbConfig) -> Result<SharedClient, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = support::resolve_keyspace(&cluster, cfg)?;
  Ok(SharedClient::new(cluster, codec)?)
}

struct SharedRunCfg {
  node_id: u32,
  worker_core_cnt: usize,
  usage_flush_interval_ms: u64,
}

fn run_shared<W, Fut>(
  run_cfg: SharedRunCfg,
  shared: SharedClient,
  stop_rx: &MAsyncRx<mpmc::Null>,
  worker: W,
) -> TestResult
where
  W: Fn(usize, Rc<EngineCtx<SharedClient>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = Result<(), String>>,
{
  let cfg = AnyDbConfig {
    node_id: Some(run_cfg.node_id),
    worker_core_cnt: run_cfg.worker_core_cnt,
    usage_flush_interval_ms: run_cfg.usage_flush_interval_ms,
    ..AnyDbConfig::default()
  };
  let plugin_set = PluginSet::new();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let node_id = run_cfg.node_id;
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
    stop_rx,
    &source_rx,
    worker,
  )?;
  Ok(())
}

fn boot_local(
  cluster: &MockCluster,
  cfg: &AnyDbConfig,
  node_id: u32,
) -> RuntimeResult<EngineCtx<MockTiKvClient>> {
  let codec = support::resolve_keyspace(cluster, cfg)?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  EngineCtx::from_backend_with_wake(client, cfg, node_id, Rc::new(MeshLockWake::new()?))
}

#[test]
fn closed_report_channel_aborts_serializable_publish_without_mutating_lease() -> TestResult {
  let node_id = 81_u32;
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let check = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (hand_tx, hand_rx) = mpmc::bounded_async(1);
  hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off stop sender")?;
  drop(hand_tx);

  run_shared(
    SharedRunCfg {
      node_id,
      worker_core_cnt: 1,
      usage_flush_interval_ms: cfg.usage_flush_interval_ms,
    },
    shared,
    &stop_rx,
    move |_core, engine, _| {
      let hand_rx = hand_rx.clone();
      let check = check.clone();
      async move {
        let stop_tx = hand_rx
          .recv()
          .await
          .map_err(|_| String::from("stop sender handoff closed"))?;
        let (mut session, identity) =
          seed_table(&engine, "r15k1_closed", "r15k1_closed_db", "r15k1_closed_t").await?;
        exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
        exec(&mut session, "SELECT id FROM r15k1_closed_t").await?;
        exec(&mut session, "COMMIT").await?;

        // Stop Infra and wait until the lease is released, proving `report_rx` was dropped.
        drop(stop_tx);
        let catalog = Catalog::new(check).map_err(|err| err.to_string())?;
        let mut released = false;
        for _ in 0..100 {
          if catalog
            .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?
            .is_none()
          {
            released = true;
            break;
          }
          sleep(Duration::from_millis(5)).await;
        }
        if !released {
          return Err(String::from(
            "Infra core did not release node lease on stop",
          ));
        }

        let sentinel = NodeLease {
          node_id: NodeId::new(u64::from(node_id))
            .ok_or_else(|| String::from("invalid node id"))?,
          owner_id: LeaseOwnerId::generate().map_err(|err| err.to_string())?,
          expire_ts_ms: 0,
          applied_control_ts: 999,
          oldest_active_start_ts: 12_345,
        };
        let _ = catalog
          .acquire_node_lease(sentinel, LEASE_TTL_MS, TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?;

        let mut failing = EmbedSqlSession::new(Rc::clone(&engine), identity);
        let begin_ok = exec(&mut failing, "BEGIN ISOLATION LEVEL SERIALIZABLE")
          .await
          .is_ok();
        let select_ok = begin_ok
          && exec(&mut failing, "SELECT id FROM r15k1_closed_t")
            .await
            .is_ok();
        if select_ok {
          return Err(String::from(
            "expected closed report channel to fail serializable snapshot attach",
          ));
        }
        let stored = catalog
          .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?
          .ok_or_else(|| String::from("sentinel node lease disappeared"))?;
        if stored.applied_control_ts != 999 || stored.oldest_active_start_ts != 12_345 {
          return Err(format!(
            "sentinel node lease was modified: applied={}, oldest={}",
            stored.applied_control_ts, stored.oldest_active_start_ts
          ));
        }
        Ok(())
      }
    },
  )
}

#[test]
fn concurrent_workers_keep_oldest_snapshot_and_monotonic_watermark() -> TestResult {
  // Coordinator-level exact check for snapshots 500 and 600 arriving in either order.
  for (first, second) in [((1, 500), (2, 600)), ((2, 600), (1, 500))] {
    let (tx1, _rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
    let (tx2, _rx2) = spsc::bounded_async::<NodeWatermarkSummary>(4);
    let mut coord = NodeCoordinator::new(3, vec![tx1, tx2]);
    coord.apply_report(CoreReport::SnapshotMin {
      core_idx: first.0,
      min_ts: first.1,
    });
    coord.apply_report(CoreReport::SnapshotMin {
      core_idx: second.0,
      min_ts: second.1,
    });
    assert_eq!(coord.oldest_snapshot_ts(), Some(500));
  }

  let node_id = 82_u32;
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let check = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (w1_ready_tx, w1_ready_rx) = mpmc::bounded_async::<u64>(1);
  let (w2_done_tx, w2_done_rx) = mpmc::bounded_async::<()>(1);
  run_shared(
    SharedRunCfg {
      node_id,
      worker_core_cnt: 2,
      usage_flush_interval_ms: cfg.usage_flush_interval_ms,
    },
    shared,
    &stop_rx,
    move |core, engine, _| {
      let stop_tx = stop_tx.clone();
      let check = check.clone();
      let w1_ready_tx = w1_ready_tx.clone();
      let w1_ready_rx = w1_ready_rx.clone();
      let w2_done_tx = w2_done_tx.clone();
      let w2_done_rx = w2_done_rx.clone();
      async move {
        if core == 1 {
          let (mut session, _) = seed_table(
            &engine,
            "r15k1_conc_w1",
            "r15k1_conc_w1_db",
            "r15k1_conc_w1_t",
          )
          .await?;
          let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
            InvalidationKey::Org {
              org_id: OrgId::new(1),
            },
            Tso::new(300),
          ));
          exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
          exec(&mut session, "SELECT id FROM r15k1_conc_w1_t").await?;
          let ts1 = engine.oldest_active_start_ts();
          if ts1 == 0 {
            return Err(String::from("worker 1 snapshot timestamp must be nonzero"));
          }
          w1_ready_tx
            .send(ts1)
            .await
            .map_err(|_| String::from("failed to notify worker 2"))?;
          w2_done_rx
            .recv()
            .await
            .map_err(|_| String::from("worker 2 dropped before verification"))?;
          exec(&mut session, "COMMIT").await?;
          drop(stop_tx);
          Ok(())
        } else {
          let ts1 = w1_ready_rx
            .recv()
            .await
            .map_err(|_| String::from("worker 1 dropped before pinning snapshot"))?;
          let (mut session, _) = seed_table(
            &engine,
            "r15k1_conc_w2",
            "r15k1_conc_w2_db",
            "r15k1_conc_w2_t",
          )
          .await?;
          let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
            InvalidationKey::Org {
              org_id: OrgId::new(1),
            },
            Tso::new(100),
          ));
          exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
          exec(&mut session, "SELECT id FROM r15k1_conc_w2_t").await?;

          let catalog = Catalog::new(check).map_err(|err| err.to_string())?;
          let first_lease = catalog
            .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| String::from("node lease missing after worker 2 publish"))?;
          if first_lease.oldest_active_start_ts != ts1 {
            return Err(format!(
              "worker 2 overwrote worker 1 snapshot: expected {ts1}, got {}",
              first_lease.oldest_active_start_ts
            ));
          }
          let prev = first_lease.applied_control_ts;
          exec(&mut session, "COMMIT").await?;

          exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
          exec(&mut session, "SELECT id FROM r15k1_conc_w2_t").await?;
          let second_lease = catalog
            .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| String::from("node lease missing after second publish"))?;
          if second_lease.applied_control_ts < prev {
            return Err(format!(
              "applied_control_ts regressed from {prev} to {}",
              second_lease.applied_control_ts
            ));
          }
          if second_lease.oldest_active_start_ts != ts1 {
            return Err(format!(
              "oldest_active_start_ts drifted from {ts1} to {}",
              second_lease.oldest_active_start_ts
            ));
          }
          exec(&mut session, "COMMIT").await?;
          w2_done_tx
            .send(())
            .await
            .map_err(|_| String::from("failed to notify worker 1"))?;
          Ok(())
        }
      }
    },
  )
}

#[test]
fn same_thread_instances_with_same_node_id_isolate_snapshots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(77),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster_a = MockCluster::new();
    let cluster_b = MockCluster::new();
    let engine_a = Rc::new(boot_local(&cluster_a, &cfg, 77)?);
    let engine_b = Rc::new(boot_local(&cluster_b, &cfg, 77)?);
    engine_a.set_core_id(0)?;
    engine_b.set_core_id(0)?;

    let (mut sess_a, _) = seed_table(&engine_a, "iso_a", "iso_a_db", "iso_t").await?;
    let (mut sess_b, _) = seed_table(&engine_b, "iso_b", "iso_b_db", "iso_t").await?;

    exec(&mut sess_a, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut sess_a, "SELECT id FROM iso_t").await?;
    let snap_a = engine_a.oldest_active_start_ts();
    assert!(snap_a > 0);
    // Instance B shares node_id 77 and core_id 0 on the same thread and stays isolated.
    assert_eq!(engine_b.oldest_active_start_ts(), 0);

    exec(&mut sess_b, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut sess_b, "SELECT id FROM iso_t").await?;
    let snap_b = engine_b.oldest_active_start_ts();
    assert!(snap_b > 0);

    exec(&mut sess_a, "COMMIT").await?;
    assert_eq!(engine_a.oldest_active_start_ts(), 0);
    assert_eq!(engine_b.oldest_active_start_ts(), snap_b);
    exec(&mut sess_b, "COMMIT").await?;
    assert_eq!(engine_b.oldest_active_start_ts(), 0);
    Ok(())
  })
}

#[test]
fn worker_local_watermark_does_not_masquerade_as_node_watermark() -> TestResult {
  let node_id = 83_u32;
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let check = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();

  run_shared(
    SharedRunCfg {
      node_id,
      worker_core_cnt: 1,
      usage_flush_interval_ms: cfg.usage_flush_interval_ms,
    },
    shared,
    &stop_rx,
    move |_core, engine, _| {
      let stop_tx = stop_tx.clone();
      let check = check.clone();
      async move {
        let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
          InvalidationKey::Org {
            org_id: OrgId::new(1),
          },
          Tso::new(500),
        ));
        let (mut session, _) = seed_table(&engine, "r15k1_wm", "r15k1_wm_db", "r15k1_wm_t").await?;
        exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
        exec(&mut session, "SELECT id FROM r15k1_wm_t").await?;
        exec(&mut session, "COMMIT").await?;
        let catalog = Catalog::new(check).map_err(|err| err.to_string())?;
        let lease = catalog
          .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?
          .ok_or_else(|| String::from("node lease missing"))?;
        if lease.applied_control_ts != 0 {
          return Err(format!(
            "worker watermark leaked into node lease: expected 0, got {}",
            lease.applied_control_ts
          ));
        }
        drop(stop_tx);
        Ok(())
      }
    },
  )
}

#[test]
fn shutdown_with_pending_snapshot_rpc_drains_fast_and_flushes_usage() -> TestResult {
  let node_id = 84_u32;
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 1,
    usage_flush_interval_ms: 50,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let verify_client = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (hand_tx, hand_rx) = mpmc::bounded_async(1);
  hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off stop sender")?;
  drop(hand_tx);
  let (stop_at_tx, stop_at_rx) = mpmc::bounded_async::<Instant>(1);

  run_shared(
    SharedRunCfg {
      node_id,
      worker_core_cnt: 1,
      usage_flush_interval_ms: cfg.usage_flush_interval_ms,
    },
    shared,
    &stop_rx,
    move |_core, engine, _| {
      let hand_rx = hand_rx.clone();
      let stop_at_tx = stop_at_tx.clone();
      async move {
        let stop_tx = hand_rx
          .recv()
          .await
          .map_err(|_| String::from("stop sender handoff closed"))?;
        let (mut session, _) =
          seed_table(&engine, "r15k1_stop", "r15k1_stop_db", "r15k1_stop_t").await?;
        exec(&mut session, "INSERT INTO r15k1_stop_t VALUES (1)").await?;
        let _ = stop_at_tx.send(Instant::now()).await;
        drop(stop_tx);
        for _ in 0..8 {
          let _ = exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
          if exec(&mut session, "SELECT id FROM r15k1_stop_t")
            .await
            .is_err()
          {
            let _ = exec(&mut session, "ROLLBACK").await;
            break;
          }
          let _ = exec(&mut session, "COMMIT").await;
        }
        Ok(())
      }
    },
  )?;

  let elapsed = stop_at_rx
    .try_recv()
    .map_err(|_| "shutdown timestamp was not recorded")?
    .elapsed();
  assert!(
    elapsed < Duration::from_millis(2_000),
    "shutdown drain took {elapsed:?}, expected well below 5000ms"
  );

  let rt = MockRuntime::new()?;
  let row_li = rt.block_on(async {
    let abort = AbortSource::new();
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(500)),
      None,
      None,
    );
    let store =
      TiKvUsageStore::new(verify_client.clone()).with_engine(EngineKind::Pg, verify_client);
    store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &raw_hour_range(0, u64::MAX),
        budget,
        &abort.token(),
      )
      .await
  })?;
  assert!(
    !row_li.is_empty(),
    "expected final raw usage rows to be flushed"
  );
  Ok(())
}
