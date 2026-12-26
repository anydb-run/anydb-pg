//! Multi-core lease publication isolation, failure propagation and fast shutdown tests (r15k1).

mod support;

use std::{
  error,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{Catalog, CatalogInvalidation, MeshLockWake, NodeLease};
use anydb_cdc::{CdcChangeBatch, InvalidationKey, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use anydb_pg_engine::run_topology_unpinned_with_boot as run_test_topology;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::run_topology_with_boot as run_test_topology;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, Error as RuntimeError, Result as RuntimeResult,
  RuntimeInvalidation, TopologyRuntime,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  instance::{
    InvalidationRx,
    topology::{
      CoreReport, NodeCoordinator, NodeWatermarkSummary,
      run_topology_unpinned_with_boot_io_seeded_with_stop,
    },
  },
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, KeyspaceCodec};
use anydb_usage::{KvUsageStore, UsageStore, UsageTarget, all_colocated_range};
use hio::{MockRuntime, rt::CoreIoCtxCfg};
use hio_chan::{MAsyncRx, mpmc, spsc};
use hio_exec::sleep;
use hio_sync::AbortSource;
use shared_mock::SharedMockClient;

#[path = "support/shared_mock.rs"]
mod shared_mock;

type TestResult = Result<(), Box<dyn error::Error>>;
type PostFlushOutcome = (RuntimeResult<()>, [usize; 3], [usize; 3]);

const LEASE_TTL_MS: u64 = 30_000;

struct SharedCdcFeed;

impl CdcFeedSpi for SharedCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(None)
  }
  fn abort(&mut self) {}
}

impl CdcOpen<SharedMockClient> for SharedCdcFeed {
  fn open(
    _client: &SharedMockClient,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))
}

async fn seed_table<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  org_name: &str,
  db_name: &str,
  table_name: &str,
) -> Result<(EmbedSqlSession<B>, anydb_spi_tenant::SessionIdentity), String> {
  let (org, db, role) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let identity = try_auth_lookup(org, db, role)
    .map_err(|err| err.to_string())?
    .identity;
  let mut session = EmbedSqlSession::new(Rc::clone(engine), identity.clone());
  exec(
    &mut session,
    &format!("CREATE TABLE {table_name} (id int8 PRIMARY KEY)"),
  )
  .await?;
  Ok((session, identity))
}

fn new_shared_client(cfg: &AnyDbConfig) -> Result<SharedMockClient, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, cfg)?;
  Ok(SharedMockClient::new(cluster, codec))
}

struct SharedRunCfg {
  node_id: u32,
  worker_core_cnt: usize,
  usage_flush_interval_ms: u64,
}

fn run_shared<W, Fut>(
  run_cfg: SharedRunCfg,
  shared: SharedMockClient,
  stop_rx: &MAsyncRx<mpmc::Null>,
  worker: W,
) -> TestResult
where
  W: Fn(usize, Rc<EngineCtx<SharedMockClient>>, InvalidationRx) -> Fut + Sync,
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
  let _boot_li = run_test_topology::<SharedMockClient, SharedCdcFeed, _, _, _, _>(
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
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
  node_id: u32,
) -> RuntimeResult<EngineCtx<ScopedMemKvStore>> {
  let codec = support::resolve_keyspace(cluster, cfg)
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
  let client = cluster.scoped(codec);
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
        // `infra` waits up to `USAGE_FLUSH_TIMEOUT_MS` (5s) for worker exit before
        // calling `finish_node_shutdown`, so allow >5s here.
        drop(stop_tx);
        let catalog = Catalog::new(check).map_err(|err| err.to_string())?;
        let mut released = false;
        for _ in 0..160 {
          if catalog
            .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?
            .is_none()
          {
            released = true;
            break;
          }
          sleep(Duration::from_millis(50)).await;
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
  let (w1_ready_tx, w1_ready_rx) = mpmc::bounded_async::<Result<u64, String>>(1);
  let (w2_done_tx, w2_done_rx) = mpmc::bounded_async::<Result<(), String>>(1);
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
          let setup = async {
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
            Ok((session, ts1))
          }
          .await;
          let (mut session, _ts1) = match setup {
            Ok((session, ts1)) => {
              w1_ready_tx
                .send(Ok(ts1))
                .await
                .map_err(|_| String::from("failed to notify worker 2"))?;
              (session, ts1)
            }
            Err(err) => {
              let _ = w1_ready_tx.send(Err(err.clone())).await;
              drop(stop_tx);
              return Err(err);
            }
          };
          let w2_res = w2_done_rx
            .recv()
            .await
            .map_err(|_| String::from("worker 2 dropped before verification"))?;
          w2_res?;
          exec(&mut session, "COMMIT").await?;
          drop(stop_tx);
          Ok(())
        } else {
          let ts1 = w1_ready_rx
            .recv()
            .await
            .map_err(|_| String::from("worker 1 dropped before pinning snapshot"))??;
          let run = async {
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
            Ok(())
          }
          .await;
          match run {
            Ok(()) => {
              w2_done_tx
                .send(Ok(()))
                .await
                .map_err(|_| String::from("failed to notify worker 1"))?;
              Ok(())
            }
            Err(err) => {
              let _ = w2_done_tx.send(Err(err.clone())).await;
              drop(stop_tx);
              Err(err)
            }
          }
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
    let cluster_a = MockKvCluster::new();
    let cluster_b = MockKvCluster::new();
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
    let store = KvUsageStore::new(verify_client.clone()).with_engine(EngineId::PG, verify_client);
    store
      .scan_range(
        UsageTarget::Engine(EngineId::PG),
        &all_colocated_range(),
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

async fn scan_pg_usage_nonempty(client: SharedMockClient) -> Result<bool, String> {
  let abort = AbortSource::new();
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(500)),
    None,
    None,
  );
  let store = KvUsageStore::new(client.clone()).with_engine(EngineId::PG, client);
  store
    .scan_range(
      UsageTarget::Engine(EngineId::PG),
      &all_colocated_range(),
      budget,
      &abort.token(),
    )
    .await
    .map(|rows| !rows.is_empty())
    .map_err(|err| err.to_string())
}

fn run_post_flush_case<W, Fut>(
  node_id: u32,
  fail_boot_core: Option<usize>,
  check_usage: bool,
  stop_rx: &MAsyncRx<mpmc::Null>,
  worker: W,
) -> Result<PostFlushOutcome, Box<dyn error::Error>>
where
  W: Fn(usize, Rc<EngineCtx<SharedMockClient>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = Result<(), String>>,
{
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 2,
    usage_flush_interval_ms: 60_000,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let plugin_set = PluginSet::new();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (obs_tx, obs_rx) = mpmc::bounded_async::<(usize, bool)>(16);
  let (boot_shared, hook_shared) = (shared.clone(), shared);
  let res = run_topology_unpinned_with_boot_io_seeded_with_stop::<
    SharedMockClient,
    SharedCdcFeed,
    _,
    _,
    _,
    _,
    _,
    _,
  >(
    cfg,
    (CoreIoCtxCfg::new(), true),
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: move |cfg, core| {
        let client = boot_shared.clone();
        async move {
          if fail_boot_core == Some(core) {
            return Err(RuntimeError::Config(Box::new(format!(
              "simulated worker {core} boot failure"
            ))));
          }
          EngineCtx::from_backend_with_wake(client, &cfg, node_id, Rc::new(MeshLockWake::new()?))
        }
      },
    },
    stop_rx,
    &source_rx,
    (worker, move |core_idx| {
      let (obs_tx, client) = (obs_tx.clone(), hook_shared.clone());
      async move {
        let saw_usage = check_usage && scan_pg_usage_nonempty(client).await?;
        let _ = obs_tx.try_send((core_idx, saw_usage));
        Ok(())
      }
    }),
  )
  .map(|_| ());
  let mut c_out = [0usize; 3];
  let mut s_out = [0usize; 3];
  while let Ok((core_idx, saw_usage)) = obs_rx.try_recv() {
    if let Some(slot) = c_out.get_mut(core_idx) {
      *slot += 1;
    }
    if saw_usage && let Some(slot) = s_out.get_mut(core_idx) {
      *slot += 1;
    }
  }
  Ok((res, c_out, s_out))
}

#[test]
fn post_flush_stop_runs_after_infra_usage_flush_on_all_cores() -> TestResult {
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (hand_tx, hand_rx) = mpmc::bounded_async(1);
  let (ready_tx, ready_rx) = mpmc::bounded_async::<()>(1);
  hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off stop sender")?;
  drop(hand_tx);

  let (res, calls, saw) = run_post_flush_case(84, None, true, &stop_rx, move |core, engine, _| {
    let hand_rx = hand_rx.clone();
    let ready_tx = ready_tx.clone();
    let ready_rx = ready_rx.clone();
    async move {
      if core == 1 {
        let stop_tx = hand_rx
          .recv()
          .await
          .map_err(|_| String::from("stop sender closed"))?;
        let (mut session, _) =
          seed_table(&engine, "r15k1_post", "r15k1_post_db", "r15k1_post_t").await?;
        exec(
          &mut session,
          "INSERT INTO r15k1_post_t VALUES (1), (2), (3)",
        )
        .await?;
        // Ensure worker 2 finished `bootstrap_default_catalog` before shutting down Infra.
        let _ = ready_rx.recv().await;
        drop(stop_tx);
      } else if core == 2 {
        let _ = ready_tx.try_send(());
      }
      Ok(())
    }
  })?;
  res?;
  assert_eq!(calls, [1, 1, 1]);
  assert_eq!(saw, [1, 1, 1]);
  Ok(())
}

#[test]
fn early_worker_boot_failure_releases_infra_flushed_without_hanging() -> TestResult {
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let started = Instant::now();
  let (res, calls, _) = run_post_flush_case(
    85,
    Some(2),
    false,
    &stop_rx,
    |_core, _engine, _| async move { Ok(()) },
  )?;
  let err = match res {
    Ok(()) => return Err(String::from("expected simulated worker 2 boot failure").into()),
    Err(err) => err,
  };
  assert!(err.to_string().contains("simulated worker 2 boot failure"));
  assert!(started.elapsed() < Duration::from_millis(3_000));
  assert_eq!(calls, [1, 1, 1]);
  Ok(())
}
