//! Zero-RPC local schema validator lifecycle.

use std::{error, time::Instant};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::EngineCtx;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_fence(version: u64) -> SchemaFence {
  SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    version,
  }
}

fn cold_engine() -> Result<EngineCtx<ScopedMemKvStore>, Box<dyn error::Error>> {
  Ok(support::mock_engine(&AnyDbConfig::default())?)
}

/// Engine whose node lease is live, so a commit-time proof may be recorded.
fn mock_engine() -> Result<EngineCtx<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = cold_engine()?;
  let rt = MockRuntime::new()?;
  rt.block_on(engine.publish_node_lease(TimeoutBudget::empty()))?;
  Ok(engine)
}

#[test]
fn validator_is_cold_until_a_fence_is_verified() -> TestResult {
  let engine = cold_engine()?;
  let fence = sample_fence(7);
  assert!(
    !engine.is_schema_fence_fresh(&fence, Instant::now()),
    "an unproven fence must fall back to the durable check"
  );
  // Recording without a live node lease must not fabricate a local proof.
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(
    !engine.is_schema_fence_fresh(&fence, Instant::now()),
    "a proof cannot outlive the node lease that the heartbeat owns"
  );
  Ok(())
}

#[test]
fn verified_fence_stays_live_without_a_remote_read() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence(7);
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));
  // A different planned version is always rejected, so a stale plan cannot
  // silently commit against the proof.
  assert!(!engine.is_schema_fence_fresh(&sample_fence(6), Instant::now()));
  Ok(())
}

#[test]
fn invalidation_raises_the_floor_without_expiring_the_lease() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence(7);
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));

  let _ = engine.apply_invalidation(CatalogInvalidation::Table {
    org_id: fence.org_id.get(),
    db_id: fence.db_id.get(),
    schema_id: fence.schema_id.get(),
    table_id: fence.table_id.get(),
    new_epoch: 64,
  });
  assert!(
    !engine.is_schema_fence_fresh(&fence, Instant::now()),
    "the invalidation floor rejects a proof below it"
  );
  let bumped = SchemaFence {
    version: 65,
    ..fence
  };
  engine.record_schema_fence_verified(&bumped, Instant::now());
  assert!(
    engine.is_schema_fence_fresh(&bumped, Instant::now()),
    "routine DDL and invalidation must never expire the lease"
  );
  Ok(())
}

#[test]
fn multi_table_proofs_stay_fresh_across_distinct_versions_and_targeted_invalidation() -> TestResult
{
  let engine = mock_engine()?;
  let fence_a = SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(41),
    version: 2,
  };
  let fence_b = SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    version: 5,
  };
  let unproven = SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(43),
    version: 1,
  };

  engine.record_schema_fence_verified(&fence_a, Instant::now());
  engine.record_schema_fence_verified(&fence_b, Instant::now());

  // Both tables must keep their independent proofs without overwriting one
  // another, while an unproven table keeps falling back to the durable check.
  assert!(engine.is_schema_fence_fresh(&fence_a, Instant::now()));
  assert!(engine.is_schema_fence_fresh(&fence_b, Instant::now()));
  assert!(!engine.is_schema_fence_fresh(&unproven, Instant::now()));

  // Invalidating only table B drops table B's proof and leaves table A valid.
  let _ = engine.apply_invalidation(CatalogInvalidation::Table {
    org_id: fence_b.org_id.get(),
    db_id: fence_b.db_id.get(),
    schema_id: fence_b.schema_id.get(),
    table_id: fence_b.table_id.get(),
    new_epoch: 64,
  });
  assert!(!engine.is_schema_fence_fresh(&fence_b, Instant::now()));
  assert!(engine.is_schema_fence_fresh(&fence_a, Instant::now()));

  // A database-wide invalidation evicts every table proof in that database.
  let _ = engine.apply_invalidation(CatalogInvalidation::database(
    fence_a.org_id.get(),
    fence_a.db_id.get(),
  ));
  assert!(!engine.is_schema_fence_fresh(&fence_a, Instant::now()));
  Ok(())
}
