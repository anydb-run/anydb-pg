//! Tests for r18m1/r17p9: idle-DB LRU eviction, bounded `txid_alloc_map`
//! strong+weak lifecycle, remote invalidation fencing, and auxiliary map caps.

use std::error;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, Tso, UsageSlice};
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn make_engine() -> Result<EngineCtx<MockTiKvClient>, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default().validate()?;
  let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
  let client = MockTiKvClient::new(cluster, keyspace);
  Ok(EngineCtx::from_backend(client, cfg.as_inner())?)
}

fn test_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

#[test]
fn idle_db_lru_evicts_cold_dbs_and_respects_pins() -> TestResult {
  let engine = make_engine()?;
  let org = OrgId::new(1);
  let pinned_db = DatabaseId::new(1);
  engine.pin_db(org, pinned_db);

  // Touch 3,000 cold databases; idle LRU stays strictly capped at 1,024.
  for id in 2..=3_001_u64 {
    let _ = engine.touch_idle_db(org, DatabaseId::new(id));
  }
  let stats = engine.metadata_cache_stats();
  assert!(stats.idle_db_len <= 1_024);

  // Pinned database cannot be reclaimed while active.
  assert!(!engine.reclaim_idle_db(org, pinned_db));

  // Unpinning returns it to the idle queue; explicit trim releases down to 64.
  let _ = engine.unpin_db(org, pinned_db);
  let evicted = engine.evict_idle_dbs_to(64);
  assert!(evicted > 0);
  assert_eq!(engine.metadata_cache_stats().idle_db_len, 64);

  // Auxiliary usage map is capped when trimmed.
  for id in 1..=20_000_u64 {
    let mut slice = UsageSlice::new(EngineKind::Pg, 1, org, DatabaseId::new(id), RoleId::new(1));
    slice.write_byte_cnt = 1;
    engine.record_usage_compaction(slice);
  }
  engine.trim_auxiliary_maps();
  assert!(engine.metadata_cache_stats().usage_committed_len <= 16_384);
  Ok(())
}

#[test]
fn txid_alloc_map_bounded_weak_reclaim_and_drop_invalidation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine()?;
    let org = OrgId::new(1);
    let hot_db = DatabaseId::new(10);
    let budget = test_budget();

    // Hold one live transaction on hot_db so its Rc<TxIdAllocator> stays alive.
    let held_txn = engine
      .begin_aux_txn_for_db(org, hot_db, budget, None)
      .await?;

    // Touch 1,100 cold databases; strong LRU stays <= 1,024 while hot_db
    // demotes to weak because held_txn still owns a strong reference.
    for id in 100..1_200_u64 {
      let txn = engine
        .begin_aux_txn_for_db(org, DatabaseId::new(id), budget, None)
        .await?;
      drop(txn);
    }
    let stats = engine.metadata_cache_stats();
    assert!(stats.txid_strong_len <= 1_024);
    assert!(stats.txid_weak_len >= 1);

    // Drop the held txn and run a full invalidation to prune dead weak refs.
    drop(held_txn);
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::All,
      Tso::new(10),
    ));
    assert_eq!(engine.metadata_cache_stats().txid_weak_len, 0);

    // Remote DatabaseDropped evicts the allocator entry immediately.
    let drop_db = DatabaseId::new(20);
    let txn = engine
      .begin_aux_txn_for_db(org, drop_db, budget, None)
      .await?;
    drop(txn);
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped {
        org_id: org,
        db_id: drop_db,
      },
      Tso::new(50),
    ));

    // A stale DatabaseDropped (lower TSO) must not falsely evict a recreated DB.
    let txn_recreated = engine
      .begin_aux_txn_for_db(org, drop_db, budget, None)
      .await?;
    let strong_before = engine.metadata_cache_stats().txid_strong_len;
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped {
        org_id: org,
        db_id: drop_db,
      },
      Tso::new(40),
    ));
    assert_eq!(engine.metadata_cache_stats().txid_strong_len, strong_before);
    drop(txn_recreated);
    Ok(())
  }))
}
