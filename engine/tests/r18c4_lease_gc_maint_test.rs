//! Engine integration tests for node lease expiry recovery, generation caching,
//! GC lease epoch preservation, and Infra dead-holder cleanup (r18c4).

#[path = "support/probe_store.rs"]
mod probe_store;
mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, NodeId, OrgId, TimeoutBudget, Tso, tso_physical_ms};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, LockMode, LockReq, MeshLockWake,
  advisory_owner_raw,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbBuilder, AnyDbInstance, EngineCtx};
use anydb_pg_server::notify::{
  NOTIFY_BUCKET_MS, Notification, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_pg_engine::AnyDbConfig;
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use probe_store::{ProbeCdcFeed, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn publish_node_lease_recovers_after_expiry_with_cached_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(31),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (counting, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = EngineCtx::from_backend_with_keyspace_and_wake(
      counting,
      codec,
      &cfg,
      31,
      Rc::new(MeshLockWake::new()?),
    )?;
    let budget = TimeoutBudget::empty();

    // First publish initializes node generation + inserts node lease.
    engine.publish_node_lease(budget).await?;

    // Advance well beyond the 30s node lease TTL.
    metric.ts_offset_ms.set(45_000);
    metric.reset();

    // Next heartbeat must reuse cached generation and atomically recover in
    // 1 TSO + 1 Get + 1 CAS Put (single-key 1PC commit).
    engine.publish_node_lease(budget).await?;
    assert_eq!(metric.get_req_cnt.get(), 1, "expected single Get");
    assert_eq!(metric.write_commit_cnt.get(), 1, "expected single CAS Put");
    assert_eq!(
      metric.begin_cnt.get(),
      1,
      "expected 1 CAS Put txn (cached generation must not hit KV)"
    );

    let now_ms = tso_physical_ms(engine.probe().tso.tso().await?);
    let stored = engine
      .probe()
      .kv
      .get_node_lease(31, budget)
      .await?
      .ok_or("recovered node lease must exist")?;
    assert!(stored.is_live(now_ms));
    Ok(())
  })
}

#[test]
fn infra_tick_reclaims_dead_advisory_lock_and_expired_notify_bucket() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(41),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(store.clone(), codec, &cfg)?;
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();

    // Seed an advisory lock owned by a dead node (no SYS_NODE_LEASE row).
    let dead_node = NodeId::new(999).ok_or("invalid dead node")?;
    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(store.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 0),
      30_000,
    );
    let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 777);
    assert!(
      dead_mgr
        .try_acquire(LockReq::new(1, 2, lock_id, LockMode::Session, 1), budget)
        .await?
    );

    // Advance clock past GC_LIFE_TIME_MS (10 min) + 2 notify buckets so the
    // expired notification row falls strictly below `gc_safe_point`'s bucket.
    let expired_ts = engine.probe().tso.tso().await?;
    let expired_key = notify_log_key(OrgId::new(1), DatabaseId::new(2), expired_ts, 0);
    let note = Notification::new("ev", "old")?;
    let sender = NotifySender {
      node_id: 1,
      core_id: 0,
      pid: 1,
    };
    let mut txn = SqlTxn::begin(store.clone(), SqlTxnCfg::new().with_budget(budget)).await?;
    txn.put(&expired_key, &encode_notification_tagged(sender, &note))?;
    txn.commit().await?;

    metric.ts_offset_ms.set(900_000 + NOTIFY_BUCKET_MS * 2);
    let live_ts = engine.probe().tso.tso().await?;
    let live_key = notify_log_key(OrgId::new(1), DatabaseId::new(2), live_ts, 0);
    let mut txn = SqlTxn::begin(store.clone(), SqlTxnCfg::new().with_budget(budget)).await?;
    txn.put(&live_key, &encode_notification_tagged(sender, &note))?;
    txn.commit().await?;

    let mut instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;

    let _ = instance.infra_tick().await?;

    assert!(
      catalog
        .get_advisory_lock(1, 2, lock_id, budget)
        .await?
        .is_none(),
      "infra_tick must reclaim advisory lock from dead node"
    );
    let mut read_txn = SqlTxn::begin(store, SqlTxnCfg::new().with_budget(budget)).await?;
    assert!(
      read_txn.get(&expired_key).await?.is_none(),
      "infra_tick must purge expired SYS_NOTIFY_LOG bucket"
    );
    assert!(
      read_txn.get(&live_key).await?.is_some(),
      "infra_tick must preserve live SYS_NOTIFY_LOG bucket"
    );
    Ok(())
  })
}
