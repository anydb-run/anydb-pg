//! Cross-core invalidation fallback and bounded tombstone retention.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::MockTiKvClient;
use anydb_org::{EnabledEngineSet, OrgMeta};
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation};
use anydb_runtime::AnyDbConfig;
use hio::{
  MockRuntime,
  chan::{MAsyncRx, mpmc},
};

use crate::support;

type TestResult = Result<(), String>;

fn engine() -> Result<EngineCtx<MockTiKvClient>, String> {
  support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())
}

fn recv(rx: &mut MAsyncRx<mpmc::Ring<CatalogInvalidation>>) -> Result<CatalogInvalidation, String> {
  match rx.try_recv() {
    Ok(msg) => Ok(msg),
    Err(_) => Err(String::from("expected a queued invalidation")),
  }
}

#[test]
fn full_invalidation_ring_degrades_to_a_full_wipe() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (tx, mut rx) = mpmc::bounded_async::<CatalogInvalidation>(1);
    engine.set_invalidation_tx(tx);
    let org_id = OrgId::new(1);

    // Fill the one-slot ring, then fail the next targeted send.
    engine.bump_catalog_epoch(org_id, DatabaseId::new(1), None);
    engine.bump_catalog_epoch(org_id, DatabaseId::new(2), None);
    match recv(&mut rx)? {
      CatalogInvalidation::Database { db_id, .. } => assert_eq!(db_id, 1),
      other => return Err(format!("unexpected first invalidation: {other:?}")),
    }

    // The overflow marker makes the next forward publish a full wipe first.
    engine.bump_catalog_epoch(org_id, DatabaseId::new(3), None);
    match recv(&mut rx)? {
      CatalogInvalidation::All { .. } => {}
      other => return Err(format!("overflow must degrade to All, got {other:?}")),
    }
    Ok(())
  }))
}

/// Fills the Infra-to-worker mesh rings so the next publication has to deliver
/// the merged `All` mark first, then still delivers its targeted key.
#[test]
fn worker_mesh_overflow_degrades_to_all_on_every_core() -> TestResult {
  // The mesh ring holds 2048 events, so the extra publications merge into one
  // pending `All` mark per worker.
  const RING_FILL_CNT: usize = 2_100;
  const WORKER_CORE_CNT: usize = 2;
  const RECOVERED_EVENT_PER_CORE: usize = 2;
  const TARGET_TABLE_ID: u64 = 77;
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: WORKER_CORE_CNT,
      ..AnyDbConfig::default()
    };
    let mut instance = support::new_instance(cfg)
      .await
      .map_err(|err| err.to_string())?;
    for idx in 0..RING_FILL_CNT {
      let table_id = u64::try_from(idx)
        .map_err(|err| err.to_string())?
        .saturating_add(1);
      instance.broadcast_invalidation(CatalogInvalidation::Table {
        org_id: 1,
        db_id: 1,
        schema_id: 1,
        table_id,
        new_epoch: 0,
      });
    }
    for core in 1..instance.core_cnt() {
      let key_li = instance.drain_invalidation(core);
      assert!(
        !key_li.is_empty(),
        "worker core {core} must have buffered the mesh flood"
      );
      assert!(
        !key_li.contains(&InvalidationKey::All),
        "the merged All mark must stay pending while core {core} is full"
      );
    }

    let target = CatalogInvalidation::Table {
      org_id: 1,
      db_id: 1,
      schema_id: 1,
      table_id: TARGET_TABLE_ID,
      new_epoch: 2,
    };
    let sent = instance.broadcast_invalidation(target);
    assert_eq!(
      sent,
      RECOVERED_EVENT_PER_CORE * (instance.core_cnt() - 1),
      "every worker must receive the merged All mark and the targeted key"
    );
    let expected = InvalidationKey::Table {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(TARGET_TABLE_ID),
      new_epoch: 2,
    };
    for core in 1..instance.core_cnt() {
      let key_li = instance.drain_invalidation(core);
      assert_eq!(
        key_li.first(),
        Some(&InvalidationKey::All),
        "core {core} must receive the merged full invalidation first"
      );
      assert_eq!(
        key_li.last(),
        Some(&expected),
        "core {core} must still receive the following targeted invalidation"
      );
    }
    assert!(
      instance.drain_invalidation(0).is_empty(),
      "the Infra core owns no worker watch ring"
    );
    Ok(())
  }))
}

#[test]
fn inactive_drop_tombstones_stay_bounded() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let org_id = OrgId::new(9);
    for db_id in 1..=4_097_u64 {
      engine.apply_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::DatabaseDropped {
          org_id,
          db_id: DatabaseId::new(db_id),
        },
        Tso::new(db_id + 1),
      ));
    }
    assert_eq!(
      engine.db_tombstone_cnt(),
      4_096,
      "the oldest inactive tombstone must be evicted at the cap"
    );
    Ok(())
  }))
}

#[test]
fn org_mutation_forwards_a_org_invalidation() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (tx, mut rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    engine.set_invalidation_tx(tx);
    let org_id = OrgId::new(7);
    let org = OrgMeta {
      org_id,
      name: "org".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    };
    engine
      .update_org(&org)
      .await
      .map_err(|err| err.to_string())?;
    match recv(&mut rx)? {
      CatalogInvalidation::Org { org_id: forwarded } => {
        assert_eq!(forwarded, org_id.get());
      }
      other => return Err(format!("expected an org invalidation, got {other:?}")),
    }
    Ok(())
  }))
}

#[test]
fn catalog_org_invalidation_maps_to_the_org_key() {
  let msg = RuntimeInvalidation::from(CatalogInvalidation::org(7));
  assert_eq!(
    msg.key,
    InvalidationKey::Org {
      org_id: OrgId::new(7)
    }
  );
}

#[test]
fn org_invalidation_drives_the_schema_proof() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    engine
      .publish_node_lease(TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let fence = SchemaFence {
      org_id: OrgId::new(5),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(42),
      version: 2,
    };
    engine.record_schema_fence_verified(&fence, Instant::now());
    assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: fence.org_id,
      },
      Tso::new(1),
    ));
    assert!(
      !engine.is_schema_fence_fresh(&fence, Instant::now()),
      "an org invalidation must evict the org's cached table proofs"
    );
    Ok(())
  }))
}

#[test]
fn recreated_database_survives_the_tombstone_cap() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (org, db, role) = engine
      .seed(
        "tombstone_org",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let drop_ts = engine
      .probe()
      .kv
      .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));

    // Same-name recreation: the new generation keeps a non-zero existence
    // fence while the old drop timestamp survives as a stale tombstone value.
    let recreated = engine
      .create_database_budget(
        org_id,
        db.name.as_str(),
        role.role_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let recreated_id = recreated.db_id;
    assert_ne!(recreated_id, db_id);
    engine.mark_db_stale(org_id, recreated_id, 0, None);
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(org_id, recreated_id)
        .is_some()
    );

    // Fill the map past the cap with pure tombstones whose timestamps are all
    // newer than the recreated database's stale drop timestamp. The live
    // recreated entry occupies one of the 4096 retained slots.
    for offset in 1..=4_096_u64 {
      let other = DatabaseId::new(100_000 + offset);
      engine.apply_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::DatabaseDropped {
          org_id,
          db_id: other,
        },
        Tso::new(drop_ts.get().saturating_add(offset)),
      ));
    }
    assert_eq!(
      engine.db_tombstone_cnt(),
      4_095,
      "the cap must trim only pure tombstones"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(org_id, recreated_id)
        .is_some(),
      "the recreated active database must not be trimmed as a tombstone"
    );

    // The stale drop of the previous generation stays causally older than the
    // recreation, so it must not evict the recreated database.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(org_id, recreated_id)
        .is_some(),
      "a stale drop must not evict the recreated database"
    );
    Ok(())
  }))
}
