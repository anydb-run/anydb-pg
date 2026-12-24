//! Lock-free per-instance node watermark, snapshot and generation coordination tests.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, TimeoutBudget, Tso, UserId};
use anydb_spi_type::KeyspaceCodec;
use anydb_catalog::{CatalogInvalidation, MeshLockWake};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use anydb_pg_engine::run_topology_unpinned_with_boot as run_test_topology;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::run_topology_with_boot as run_test_topology;
use anydb_pg_engine::{
  EngineCtx, RuntimeInvalidation, TopologyRuntime,
  engine::UserRevoke,
  instance::{
    InvalidationRx,
    topology::{CoreReport, NodeCoordinator, NodeWatermarkSummary, SnapshotPublishAck},
  },
};
use anydb_plugin_core::PluginSet;
use anydb_pg_engine::{AnyDbConfig, Error as RuntimeError, Result as RuntimeResult};
use anydb_pg_engine::cdc_feed::BackgroundCdcFeed;
use hio::MockRuntime;
use hio_chan::{mpmc, oneshot, spsc};
use hio_exec::sleep;

fn test_engine(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  node_id: u32,
  core_id: usize,
) -> RuntimeResult<EngineCtx<ScopedMemKvStore>> {
  let client = cluster.scoped(codec.clone());
  let engine = EngineCtx::from_backend_with_keyspace_and_wake(
    client,
    codec.clone(),
    &AnyDbConfig::default(),
    node_id,
    Rc::new(MeshLockWake::new()?),
  )?;
  engine.set_core_id(core_id)?;
  Ok(engine)
}

fn advance(engine: &EngineCtx<ScopedMemKvStore>, ts: u64) {
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::Org {
      org_id: OrgId::new(1),
    },
    Tso::new(ts),
  ));
}

#[test]
fn coordinator_tracks_minimum_applied_watermark_of_all_cores() -> RuntimeResult<()> {
  let (tx1, rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
  let (tx2, rx2) = spsc::bounded_async::<NodeWatermarkSummary>(4);
  let mut coord = NodeCoordinator::new(3, vec![tx1, tx2]);

  coord.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 100,
  });
  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 50,
  });
  coord.apply_report(CoreReport::Watermark {
    core_idx: 2,
    ts: 80,
  });
  coord.flush_summaries();

  let summary = coord
    .summary()
    .ok_or_else(|| RuntimeError::runtime("missing watermark summary"))?;
  assert_eq!(summary.min1, 50);
  assert_eq!(summary.sole_min, Some((1, 80)));

  let mut w1 = None;
  while let Ok(item) = rx1.try_recv() {
    w1 = Some(item);
  }
  let mut w2 = None;
  while let Ok(item) = rx2.try_recv() {
    w2 = Some(item);
  }
  assert_eq!(w1, Some(summary));
  assert_eq!(w2, Some(summary));

  // Advancing the two lagging cores raises the node-wide minimum.
  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 120,
  });
  coord.apply_report(CoreReport::Watermark {
    core_idx: 2,
    ts: 110,
  });
  coord.flush_summaries();

  let updated = coord
    .summary()
    .ok_or_else(|| RuntimeError::runtime("missing updated watermark summary"))?;
  assert_eq!(updated.min1, 100);
  assert_eq!(updated.sole_min, Some((0, 110)));

  // Core exit removes the core from the active minimum set.
  coord.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 200,
  });
  assert_eq!(coord.summary().map(|s| s.min1), Some(110));
  coord.apply_report(CoreReport::CoreExit { core_idx: 2 });
  assert_eq!(coord.summary().map(|s| s.min1), Some(120));
  assert_eq!(coord.summary().and_then(|s| s.sole_min), Some((1, 200)));
  Ok(())
}

#[test]
fn coordinator_tracks_oldest_snapshot_and_generation_of_all_cores() -> RuntimeResult<()> {
  let rt = MockRuntime::new().map_err(|err| RuntimeError::runtime(err.to_string()))?;
  rt.block_on(async {
    let (tx1, _rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
    let mut coord = NodeCoordinator::new(2, vec![tx1]);

    coord.apply_report(CoreReport::SnapshotMin {
      core_idx: 0,
      min_ts: 120,
    });
    coord.apply_report(CoreReport::SnapshotMin {
      core_idx: 1,
      min_ts: 80,
    });
    assert_eq!(coord.oldest_snapshot_ts(), Some(80));

    let (ack_tx, ack_rx) = oneshot::channel::<RuntimeResult<SnapshotPublishAck>>();
    coord.apply_report(CoreReport::PublishSnapshot {
      core_idx: 1,
      min_ts: 0,
      budget: TimeoutBudget::empty(),
      ack_tx,
    });
    assert!(
      ack_rx
        .await
        .map_err(|_| RuntimeError::runtime("snapshot ack dropped"))?
        .is_err(),
      "coordinator without Infra publisher must reject PublishSnapshot"
    );
    assert_eq!(coord.oldest_snapshot_ts(), Some(120));

    let (gen_tx, gen_rx) = oneshot::channel::<u64>();
    coord.apply_report(CoreReport::SetGeneration {
      generation: 7,
      ack_tx: gen_tx,
    });
    assert_eq!(
      gen_rx
        .await
        .map_err(|_| RuntimeError::runtime("generation ack dropped"))?,
      7
    );
    let (read_tx, read_rx) = oneshot::channel::<Option<u64>>();
    coord.apply_report(CoreReport::GetGeneration { ack_tx: read_tx });
    assert_eq!(
      read_rx
        .await
        .map_err(|_| RuntimeError::runtime("generation read dropped"))?,
      Some(7)
    );
    assert_eq!(coord.summary().and_then(|s| s.generation), Some(7));
    Ok(())
  })
}

#[test]
fn local_commit_proof_raises_only_the_sole_slowest_core() {
  let tied = NodeWatermarkSummary {
    min1: 80,
    sole_min: None,
    oldest_snapshot_ts: 0,
    generation: None,
    lease: None,
    gc_lease_held: false,
  };
  assert_eq!(tied.min_with_commit(0, 80, None), 80);
  assert_eq!(tied.min_with_commit(0, 80, Some(110)), 80);

  let sole = NodeWatermarkSummary {
    min1: 80,
    sole_min: Some((0, 100)),
    oldest_snapshot_ts: 0,
    generation: None,
    lease: None,
    gc_lease_held: false,
  };
  assert_eq!(sole.min_with_commit(0, 80, None), 80);
  assert_eq!(sole.min_with_commit(0, 80, Some(95)), 95);
  assert_eq!(sole.min_with_commit(0, 80, Some(110)), 100);
  assert_eq!(sole.min_with_commit(1, 100, Some(110)), 80);

  let single = NodeWatermarkSummary {
    min1: 80,
    sole_min: Some((0, u64::MAX)),
    oldest_snapshot_ts: 0,
    generation: None,
    lease: None,
    gc_lease_held: false,
  };
  assert_eq!(single.min_with_commit(0, 80, Some(110)), 110);
  assert_eq!(single.min_with_commit(0, 80, Some(50)), 80);
}

#[test]
fn gc_lease_leadership_is_published_to_worker_summaries() -> RuntimeResult<()> {
  let (tx1, rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
  let mut coord = NodeCoordinator::new(2, vec![tx1]);
  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 40,
  });
  coord.flush_summaries();
  let initial = rx1
    .try_recv()
    .map_err(|_| RuntimeError::runtime("expected initial summary"))?;
  assert!(!initial.gc_lease_held);

  coord.record_gc_lease_held(true);
  coord.flush_summaries();
  let leader = rx1
    .try_recv()
    .map_err(|_| RuntimeError::runtime("expected leadership summary"))?;
  assert!(leader.gc_lease_held);
  assert!(coord.summary().is_some_and(|summary| summary.gc_lease_held));

  coord.record_gc_lease_held(false);
  coord.flush_summaries();
  let follower = rx1
    .try_recv()
    .map_err(|_| RuntimeError::runtime("expected follower summary"))?;
  assert!(!follower.gc_lease_held);
  Ok(())
}

#[test]
fn worker_observes_gc_lease_leadership_from_summary() -> RuntimeResult<()> {
  let rt = MockRuntime::new().map_err(|err| RuntimeError::runtime(err.to_string()))?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(78),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let plugin_set = PluginSet::new();
    let (stop_tx, stop_rx) = mpmc::null_async();
    let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
    let _boot_li = run_test_topology::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
      cfg,
      TopologyRuntime {
        plugin_set: &plugin_set,
        boot: |cfg, _core| async move {
          let cluster = MockKvCluster::new();
          let codec = cluster
            .register_keyspace("anydb")
            .map_err(|err| RuntimeError::config(err.to_string()))?;
          let client = cluster.scoped(codec.clone());
          EngineCtx::from_backend_with_keyspace_and_wake(
            client,
            codec,
            &cfg,
            78,
            Rc::new(MeshLockWake::new()?),
          )
        },
      },
      &stop_rx,
      &source_rx,
      move |_core, engine, _invalidation: InvalidationRx| {
        let stop_tx = stop_tx.clone();
        async move {
          let deadline = Instant::now() + Duration::from_secs(5);
          while engine.gc_lease_held_summary() != Some(true) {
            if Instant::now() >= deadline {
              return Err(String::from(
                "worker did not observe GC lease leadership in its summary",
              ));
            }
            sleep(Duration::from_millis(10)).await;
          }
          drop(stop_tx);
          Ok(())
        }
      },
    )?;
    Ok(())
  })
}

#[test]
fn summary_channel_backpressure_retains_latest_progress() -> RuntimeResult<()> {
  let (tx1, rx1) = spsc::bounded_async::<NodeWatermarkSummary>(1);
  let mut coord = NodeCoordinator::new(2, vec![tx1]);

  // First flush fills the single-slot ring.
  coord.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 10,
  });
  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 10,
  });
  coord.flush_summaries();
  assert!(!coord.has_pending_summaries());

  // Subsequent updates while the worker ring is full must remain dirty.
  coord.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 50,
  });
  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 40,
  });
  coord.flush_summaries();
  assert!(coord.has_pending_summaries());

  coord.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 60,
  });
  coord.flush_summaries();
  assert!(coord.has_pending_summaries());

  // Once the worker drains the old item, the retry delivers the newest summary.
  let _ = rx1
    .try_recv()
    .map_err(|_| RuntimeError::runtime("expected initial summary"))?;
  coord.flush_summaries();
  assert!(!coord.has_pending_summaries());
  let latest = rx1
    .try_recv()
    .map_err(|_| RuntimeError::runtime("expected latest retried summary"))?;
  assert_eq!(latest.min1, 50);
  assert_eq!(latest.sole_min, Some((0, 60)));
  Ok(())
}

#[test]
fn two_instances_with_identical_node_id_stay_isolated() -> RuntimeResult<()> {
  let (a_tx1, a_rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
  let (b_tx1, b_rx1) = spsc::bounded_async::<NodeWatermarkSummary>(4);
  let mut inst_a = NodeCoordinator::new(2, vec![a_tx1]);
  let mut inst_b = NodeCoordinator::new(2, vec![b_tx1]);

  inst_a.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 100,
  });
  inst_a.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 90,
  });
  inst_a.apply_report(CoreReport::SnapshotMin {
    core_idx: 1,
    min_ts: 42,
  });
  inst_a.flush_summaries();

  inst_b.apply_report(CoreReport::Watermark {
    core_idx: 0,
    ts: 500,
  });
  inst_b.apply_report(CoreReport::Watermark {
    core_idx: 1,
    ts: 450,
  });
  inst_b.apply_report(CoreReport::SnapshotMin {
    core_idx: 0,
    min_ts: 333,
  });
  inst_b.flush_summaries();

  let mut latest_a = None;
  while let Ok(item) = a_rx1.try_recv() {
    latest_a = Some(item);
  }
  let mut latest_b = None;
  while let Ok(item) = b_rx1.try_recv() {
    latest_b = Some(item);
  }
  let latest_a = latest_a.ok_or_else(|| RuntimeError::runtime("missing instance A summary"))?;
  let latest_b = latest_b.ok_or_else(|| RuntimeError::runtime("missing instance B summary"))?;
  assert_eq!(latest_a.min1, 90);
  assert_eq!(latest_a.oldest_snapshot_ts, 42);
  assert_eq!(latest_b.min1, 450);
  assert_eq!(latest_b.oldest_snapshot_ts, 333);

  // Also verify two sequential real N+1 topologies sharing node_id = 77 do not
  // leak watermarks or snapshots across instances.
  let run_one = |seed_ts: u64| -> RuntimeResult<()> {
    let cfg = AnyDbConfig {
      node_id: Some(77),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let plugin_set = PluginSet::new();
    let (stop_tx, stop_rx) = mpmc::null_async();
    let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
    let _boot_li = run_test_topology::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
      cfg,
      TopologyRuntime {
        plugin_set: &plugin_set,
        boot: |cfg, _core| async move {
          let cluster = MockKvCluster::new();
          let codec = cluster
            .register_keyspace("anydb")
            .map_err(|err| RuntimeError::config(err.to_string()))?;
          let client = cluster.scoped(codec.clone());
          EngineCtx::from_backend_with_keyspace_and_wake(
            client,
            codec,
            &cfg,
            77,
            Rc::new(MeshLockWake::new()?),
          )
        },
      },
      &stop_rx,
      &source_rx,
      move |_core, engine, _invalidation: InvalidationRx| {
        let stop_tx = stop_tx.clone();
        async move {
          let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
            InvalidationKey::Org {
              org_id: OrgId::new(1),
            },
            Tso::new(seed_ts),
          ));
          engine
            .publish_node_lease(TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?;
          let lease_ts = engine
            .probe()
            .kv
            .get_node_lease(77, TimeoutBudget::empty())
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| String::from("node lease missing"))?
            .applied_control_ts;
          if lease_ts != 0 && lease_ts > seed_ts {
            return Err(format!(
              "expected published applied_control_ts <= {seed_ts}, got {lease_ts}"
            ));
          }
          drop(stop_tx);
          Ok(())
        }
      },
    )?;
    Ok(())
  };
  run_one(250)?;
  run_one(10)?;
  Ok(())
}

#[test]
fn consumed_watermark_ignores_revocation_races_and_replayed_stale_events() -> RuntimeResult<()> {
  let rt = MockRuntime::new().map_err(|err| RuntimeError::runtime(err.to_string()))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let codec = cluster
      .register_keyspace("anydb")
      .map_err(|err| RuntimeError::config(err.to_string()))?;
    let core0 = test_engine(&cluster, &codec, 709, 0)?;
    let published = async |engine: &EngineCtx<ScopedMemKvStore>| -> RuntimeResult<u64> {
      engine.publish_node_lease(TimeoutBudget::empty()).await?;
      Ok(
        engine
          .probe()
          .kv
          .get_node_lease(709, TimeoutBudget::empty())
          .await?
          .ok_or_else(|| RuntimeError::runtime("node lease missing"))?
          .applied_control_ts,
      )
    };

    advance(&core0, 80);
    assert_eq!(published(&core0).await?, 80);

    // A user revocation arrives on its own stream and may overtake the ordered
    // watch event; it must not skip the unseen change at 100.
    let revoke = RuntimeInvalidation::for_user_revoke(
      UserRevoke {
        org_id: OrgId::new(1),
        user_id: UserId::new(2),
      },
      Tso::new(110),
    );
    let _ = core0.apply_invalidation(revoke);
    assert_eq!(published(&core0).await?, 80);

    advance(&core0, 100);
    assert_eq!(published(&core0).await?, 100);
    advance(&core0, 80);
    assert_eq!(published(&core0).await?, 100);

    let _ = core0.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::All,
      Tso::new(120),
    ));
    assert_eq!(published(&core0).await?, 120);
    advance(&core0, 110);
    assert_eq!(published(&core0).await?, 120);
    Ok(())
  })
}

#[test]
fn heartbeat_lease_propagates_to_worker_summary_without_publish_snapshot() -> RuntimeResult<()> {
  use anydb_base::{LeaseOwnerId, NodeId};
  use anydb_catalog::NodeLease;

  let rt = MockRuntime::new().map_err(|err| RuntimeError::runtime(err.to_string()))?;
  rt.block_on(async {
    let (tx1, rx1) = spsc::bounded_async::<NodeWatermarkSummary>(2);
    let mut coord = NodeCoordinator::new(2, vec![tx1]);
    coord.flush_summaries();
    let initial = rx1
      .try_recv()
      .map_err(|err| RuntimeError::runtime(format!("{err:?}")))?;
    assert_eq!(initial.lease, None);

    let lease = NodeLease {
      node_id: NodeId::new(709).ok_or_else(|| RuntimeError::runtime("invalid node id"))?,
      owner_id: LeaseOwnerId::new([1; 16]),
      expire_ts_ms: 9_999_999_999_999,
      applied_control_ts: 42,
      oldest_active_start_ts: 0,
    };
    coord.record_lease(Some((lease, -12)));
    coord.flush_summaries();
    assert_eq!(coord.summary().and_then(|s| s.lease), Some((lease, -12)));
    let updated = rx1
      .try_recv()
      .map_err(|err| RuntimeError::runtime(format!("{err:?}")))?;
    assert_eq!(updated.lease, Some((lease, -12)));

    coord.record_lease(None);
    coord.flush_summaries();
    let cleared = rx1
      .try_recv()
      .map_err(|err| RuntimeError::runtime(format!("{err:?}")))?;
    assert_eq!(cleared.lease, None);
    Ok(())
  })
}

#[test]
fn sql_worker_core_configures_256_net_buf_pool_cap() -> RuntimeResult<()> {
  let cfg = AnyDbConfig {
    node_id: Some(78),
    worker_core_cnt: 1,
    ..AnyDbConfig::default()
  };
  let plugin_set = PluginSet::new();
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let _boot_li = run_test_topology::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
    cfg,
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: |cfg, _core| async move {
        let cluster = MockKvCluster::new();
        let codec = cluster
          .register_keyspace("anydb")
          .map_err(|err| RuntimeError::config(err.to_string()))?;
        let client = cluster.scoped(codec.clone());
        EngineCtx::from_backend_with_keyspace_and_wake(
          client,
          codec,
          &cfg,
          78,
          Rc::new(MeshLockWake::new()?),
        )
      },
    },
    &stop_rx,
    &source_rx,
    move |_core, _engine, _invalidation: InvalidationRx| {
      let stop_tx = stop_tx.clone();
      async move {
        let cap = hio::current_net_core().pool().cfg().driver_buf_cap().get();
        if cap != 256 {
          return Err(format!("expected SQL worker driver_buf_cap=256, got {cap}"));
        }
        drop(stop_tx);
        Ok(())
      }
    },
  )?;
  Ok(())
}
