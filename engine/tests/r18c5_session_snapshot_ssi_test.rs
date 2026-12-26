//! Tests for idle session disconnect fast path, O(log N)/O(1) snapshot tracking,
//! SSI lease proof reuse, and Infra `PublishSnapshot` group commit (r18c5).

use anydb_base::OrgId;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/shared_mock.rs"]
mod shared_mock;
mod support;

use std::{error, rc::Rc, time::Duration};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, CatalogInvalidation, LockWake, MeshLockWake};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::MockKvCluster;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use anydb_pg_engine::instance::topology::run_topology_unpinned_with_boot_io_seeded;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::instance::topology::{
  resolve_topology_plan, run_topology_with_resolved_io_seeded,
};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, Result as RuntimeResult, TopologyRuntime,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  instance::{CoreBoot, InvalidationRx},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceCodec;
use hio::{MockRuntime, rt::CoreIoCtxCfg};
use hio_chan::{MAsyncRx, mpmc};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;
use probe_store::ProbeStore;
use shared_mock::SharedMockClient;

type TestResult = Result<(), Box<dyn error::Error>>;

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

#[test]
fn idle_disconnects_and_normal_commits_skip_tasks_and_lock_wake() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(51),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (kv, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let wake = Rc::new(MeshLockWake::new()?);
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_wake(
      kv,
      codec,
      &cfg,
      51,
      Rc::clone(&wake),
    )?);
    let (org, db, role) = engine
      .seed("r18c5_idle", "r18c5_idle_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity;

    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut session, "CREATE TABLE t_idle (id int8 PRIMARY KEY)").await?;
    drop(session);
    for _ in 0..8 {
      hio::yield_now().await;
    }

    metric.reset();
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
    assert_eq!(
      metric.get_req_cnt.get(),
      0,
      "idle disconnects must not hit KV Get"
    );
    assert_eq!(
      metric.scan_req_cnt.get(),
      0,
      "idle disconnects must not scan KV"
    );
    assert_eq!(
      metric.write_commit_cnt.get(),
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
        .table_li(OrgId::new(org.tenant_id), db.db_id)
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
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (kv, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_wake(
      kv,
      codec,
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
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut s_pin = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec(&mut s_pin, "CREATE TABLE t_ssi (id int8 PRIMARY KEY)").await?;
    exec(&mut s_pin, "INSERT INTO t_ssi VALUES (1)").await?;

    // First SERIALIZABLE publishes node lease once; no redundant get_node_lease
    // (only 1 CAS Get inside upsert_node_lease; table_lock adds 1 separate check on table access).
    metric.reset();
    exec(&mut s_pin, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut s_pin, "SELECT id FROM t_ssi").await?;
    let first_ts = engine.oldest_active_start_ts();
    assert!(first_ts > 0);
    assert_eq!(
      metric.node_lease_commit_cnt.get(),
      1,
      "first SERIALIZABLE must publish SYS_NODE_LEASE once"
    );
    assert_eq!(
      metric.node_lease_get_cnt.get(),
      2,
      "expected 1 upsert_node_lease Get + 1 table_lock Get (0 redundant attach get_node_lease)"
    );

    // Subsequent SERIALIZABLE transactions with start_ts >= oldest reuse proof.
    let mut s_fast = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let mut attach_prewrite = 0_u64;
    let mut attach_lease_get = 0_u64;
    let mut commit_lease_get = 0_u64;
    for _ in 0..32 {
      metric.reset();
      exec(&mut s_fast, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut s_fast, "SELECT 1").await?;
      attach_prewrite += metric.node_lease_commit_cnt.get();
      attach_lease_get += metric.node_lease_get_cnt.get();
      metric.reset();
      exec(&mut s_fast, "COMMIT").await?;
      commit_lease_get += metric.node_lease_get_cnt.get();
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
    metric.reset();
    for _ in 0..16 {
      exec(&mut s_fast, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
      exec(&mut s_fast, "SELECT id FROM t_ssi").await?;
      exec(&mut s_fast, "COMMIT").await?;
    }
    assert_eq!(
      metric.node_lease_commit_cnt.get(),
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
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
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

fn run_test_topology_unseeded<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &MAsyncRx<mpmc::Null>,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> RuntimeResult<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = RuntimeResult<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = Result<(), String>>,
{
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  {
    run_topology_unpinned_with_boot_io_seeded::<B, S, Boot, Bf, W, Fut>(
      cfg,
      (CoreIoCtxCfg::new(), false),
      runtime,
      stop,
      source,
      worker,
    )
  }
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  {
    let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
    run_topology_with_resolved_io_seeded::<B, S, Boot, Bf, W, Fut>(
      cfg,
      (&topo, &cpu_li, CoreIoCtxCfg::new(), false),
      runtime,
      stop,
      source,
      worker,
    )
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
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let shared = SharedMockClient::new(cluster, codec);
  let check = shared.clone();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (stop_hand_tx, stop_hand_rx) = mpmc::bounded_async(2);
  stop_hand_tx
    .try_send(stop_tx.clone())
    .map_err(|_| "failed to hand off core 1 stop sender")?;
  stop_hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off core 2 stop sender")?;
  drop(stop_hand_tx);
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let plugin_set = PluginSet::new();
  let (w1_setup_tx, w1_setup_rx) = mpmc::bounded_async::<Result<(), String>>(1);
  let (w2_setup_tx, w2_setup_rx) = mpmc::bounded_async::<Result<(), String>>(1);
  let (w1_done_tx, w1_done_rx) = mpmc::bounded_async::<Result<(), String>>(1);
  let (w2_done_tx, w2_done_rx) = mpmc::bounded_async::<Result<(), String>>(1);

  let _boot_li = run_test_topology_unseeded::<SharedMockClient, SharedCdcFeed, _, _, _, _>(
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
      let stop_hand_rx = stop_hand_rx.clone();
      let check = check.clone();
      let w1_setup_tx = w1_setup_tx.clone();
      let w1_setup_rx = w1_setup_rx.clone();
      let w2_setup_tx = w2_setup_tx.clone();
      let w2_setup_rx = w2_setup_rx.clone();
      let w1_done_tx = w1_done_tx.clone();
      let w1_done_rx = w1_done_rx.clone();
      let w2_done_tx = w2_done_tx.clone();
      let w2_done_rx = w2_done_rx.clone();
      async move {
        let stop_tx = stop_hand_rx
          .recv()
          .await
          .map_err(|_| String::from("stop sender handoff closed"))?;
        // Serialize initial tenant/table setup behind core 1 so concurrent root
        // bootstrap/quota writes never conflict, then start both SSI bursts together.
        let setup_res = async {
          if core == 2 {
            timeout(Duration::from_secs(15), w1_setup_rx.recv())
              .await
              .map_err(|_| String::from("core 1 setup barrier timed out"))?
              .map_err(|_| String::from("core 1 setup channel closed"))??;
          }
          let (org, db, role) = engine
            .seed(
              &format!("r18c5_mc_{core}"),
              &format!("r18c5_mc_db_{core}"),
              "admin",
              TimeoutCeiling::default(),
            )
            .await
            .map_err(|err| err.to_string())?;
          let auth = try_auth_lookup(org, db, role)
            .expect("auth lookup requires non-zero tenant and role ids")
            .identity;
          let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
          exec(&mut session, "CREATE TABLE t_mc (id int8 PRIMARY KEY)").await?;
          Ok::<_, String>(session)
        }
        .await;
        let mut session = if core == 1 {
          match setup_res {
            Ok(session) => {
              w1_setup_tx
                .send(Ok(()))
                .await
                .map_err(|_| String::from("w1 setup signal failed"))?;
              if let Err(err) = timeout(Duration::from_secs(15), w2_setup_rx.recv())
                .await
                .map_err(|_| String::from("core 2 setup barrier timed out"))
                .and_then(|res| res.map_err(|_| String::from("core 2 setup channel closed"))?)
              {
                let _ = w1_done_tx.send(Err(err.clone())).await;
                drop(stop_tx);
                return Err(err);
              }
              session
            }
            Err(err) => {
              let _ = w1_setup_tx.send(Err(err.clone())).await;
              let _ = w1_done_tx.send(Err(err.clone())).await;
              drop(stop_tx);
              return Err(err);
            }
          }
        } else {
          match setup_res {
            Ok(session) => {
              w2_setup_tx
                .send(Ok(()))
                .await
                .map_err(|_| String::from("w2 setup signal failed"))?;
              session
            }
            Err(err) => {
              let _ = w2_setup_tx.send(Err(err.clone())).await;
              let _ = w2_done_tx.send(Err(err.clone())).await;
              drop(stop_tx);
              return Err(err);
            }
          }
        };
        let work = async {
          // Concurrent workers sharing one node lease may occasionally observe
          // SSI `40001` when the peer advances `oldest_active_start_ts` between
          // cached lease reuse and commit proof verification; roll back and
          // retry only `40001` within a strict budget.
          const COMMIT_ROUND_CNT: usize = 16;
          const SSI_RETRY_BUDGET: usize = 32;
          let mut completed = 0_usize;
          let mut ssi_retry_cnt = 0_usize;
          while completed < COMMIT_ROUND_CNT {
            let round_res = async {
              exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
              exec(&mut session, "SELECT id FROM t_mc").await?;
              exec(&mut session, "COMMIT").await
            }
            .await;
            match round_res {
              Ok(()) => {
                completed = completed.saturating_add(1);
              }
              Err(err) if err.ends_with("(40001)") && ssi_retry_cnt < SSI_RETRY_BUDGET => {
                ssi_retry_cnt = ssi_retry_cnt.saturating_add(1);
                let _ = exec(&mut session, "ROLLBACK").await;
              }
              Err(err) => return Err(err),
            }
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
          Ok(())
        }
        .await;
        if core == 1 {
          match work {
            Ok(()) => {
              w1_done_tx
                .send(Ok(()))
                .await
                .map_err(|_| String::from("w1 signal failed"))?;
              timeout(Duration::from_secs(15), w2_done_rx.recv())
                .await
                .map_err(|_| String::from("w2_done_rx timed out"))?
                .map_err(|_| String::from("w2 dropped"))??;
              sleep(Duration::from_millis(5)).await;
              drop(stop_tx);
              Ok(())
            }
            Err(err) => {
              let _ = w1_done_tx.send(Err(err.clone())).await;
              drop(stop_tx);
              Err(err)
            }
          }
        } else {
          match work {
            Ok(()) => {
              w2_done_tx
                .send(Ok(()))
                .await
                .map_err(|_| String::from("w2 signal failed"))?;
              timeout(Duration::from_secs(15), w1_done_rx.recv())
                .await
                .map_err(|_| String::from("w1_done_rx timed out"))?
                .map_err(|_| String::from("w1 dropped"))??;
              drop(stop_tx);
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
  )?;
  Ok(())
}
