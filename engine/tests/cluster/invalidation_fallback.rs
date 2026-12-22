//! Cross-core invalidation fallback and bounded tombstone retention.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_org::{EnabledEngineSet, OrgMeta};
use anydb_pg_engine::{
  EngineCtx, RuntimeInvalidation,
  instance::topology::{CoreReport, NodeCoordinator},
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_chan::{MAsyncRx, mpmc, oneshot};
use hio_exec::timeout;

use crate::{support, topology::run_mock_topology};

type TestResult = Result<(), String>;

fn engine() -> Result<EngineCtx<ScopedMemKvStore>, String> {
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
/// the merged database bucket fence first, then still delivers its targeted key.
#[test]
fn worker_mesh_overflow_merges_into_database_bucket() -> TestResult {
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
        "a same-database overflow must never degrade into a global All mark"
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
      "every worker must receive the merged database fence and the targeted key"
    );
    let fence = InvalidationKey::Database {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
    };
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
        Some(&fence),
        "core {core} must receive the merged database fence first"
      );
      assert!(
        !key_li.contains(&InvalidationKey::All),
        "backpressure must not clear unrelated tenant caches"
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

#[test]
fn cold_org_filter_advances_node_watermark_without_stalling_active_cores() -> TestResult {
  let mut coord = NodeCoordinator::new(4, Vec::new());
  let org_a = OrgId::new(1);
  let org_b = OrgId::new(2);
  let cold = OrgId::new(99);
  coord.set_org_interest(1, org_a, true);
  coord.set_org_interest(2, org_b, true);
  assert!(coord.has_org_interest(1, org_a));
  assert!(!coord.has_org_interest(2, org_a));

  coord.advance_filtered_org_watermark(cold, 500);
  assert_eq!(
    coord.summary().map(|summary| summary.min1),
    Some(500),
    "cold-org events must still advance the node watermark"
  );

  coord.advance_filtered_org_watermark(org_a, 700);
  assert_eq!(
    coord.summary().map(|summary| summary.min1),
    Some(500),
    "the interested core must prove its own applied watermark"
  );
  coord.advance_watermark(1, 700);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(700));
  coord.set_org_interest(2, org_b, false);
  assert!(!coord.has_org_interest(2, org_b));
  let (ack_tx, _ack_rx) = oneshot::channel::<()>();
  coord.apply_report(CoreReport::OrgCacheInterestSync { ack_tx });
  Ok(())
}

#[test]
fn filtered_org_event_cannot_overtake_unconsumed_dispatched_invalidation() -> TestResult {
  let mut coord = NodeCoordinator::new(4, Vec::new());
  let org_a = OrgId::new(1);
  let org_b = OrgId::new(2);
  coord.set_org_interest(1, org_a, true);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(0));

  // Core 1 lags behind while the other cores have already consumed earlier
  // control changes.
  for core_idx in [0, 2, 3] {
    coord.advance_watermark(core_idx, 50);
  }
  coord.advance_watermark(1, 50);

  // org_a@100 is actually dispatched to interested core 1 but not consumed yet.
  coord.advance_filtered_org_watermark(org_a, 100);
  assert_eq!(
    coord.summary().map(|summary| summary.min1),
    Some(50),
    "the interested core must ack the dispatched event itself"
  );

  // An unrelated cold-org event at 101 must not jump over core 1's hole at 100.
  coord.advance_filtered_org_watermark(org_b, 101);
  assert_eq!(
    coord.summary().map(|summary| summary.min1),
    Some(50),
    "filtered advancement must preserve the dispatched prefix"
  );

  // A partial ack below the dispatched timestamp still leaves the hole open.
  coord.advance_watermark(1, 99);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(99));

  // Acknowledging the dispatched prefix lets the staged filtered event apply.
  coord.advance_watermark(1, 100);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(101));
  Ok(())
}

#[test]
fn broadcast_dispatch_blocks_filtered_org_advancement_until_acked() -> TestResult {
  let mut coord = NodeCoordinator::new(3, Vec::new());
  let org_a = OrgId::new(1);
  let org_b = OrgId::new(2);
  coord.set_org_interest(1, org_a, true);
  for core_idx in [0, 2] {
    coord.advance_watermark(core_idx, 100);
  }
  coord.advance_watermark(1, 50);
  coord.record_broadcast_dispatched(100);
  coord.advance_filtered_org_watermark(org_b, 101);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(50));
  coord.advance_watermark(1, 100);
  assert_eq!(coord.summary().map(|summary| summary.min1), Some(101));
  Ok(())
}

#[test]
fn four_core_org_routing_drops_cold_orgs_and_hits_only_active_cores() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      worker_core_cnt: 3,
      ..AnyDbConfig::default()
    };
    let (source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
    let (_stop_tx, stop_rx) = mpmc::null_async();
    let (ready_tx, ready_rx) = mpmc::bounded_async::<(usize, OrgId, DatabaseId)>(8);
    let (go1_tx, go1_rx) = mpmc::bounded_async::<()>(1);
    let (go2_tx, go2_rx) = mpmc::bounded_async::<()>(1);
    let source_tx = source_tx.clone();
    let ready_rx = ready_rx.clone();
    let ready_tx = ready_tx.clone();
    let _boot_li = run_mock_topology(
      cfg,
      &stop_rx,
      &source_rx,
      move |core, engine, mut invalidation| {
        let ready_tx = ready_tx.clone();
        let ready_rx = ready_rx.clone();
        let source_tx = source_tx.clone();
        let go1_tx = go1_tx.clone();
        let go2_tx = go2_tx.clone();
        let go1_rx = go1_rx.clone();
        let go2_rx = go2_rx.clone();
        async move {
          match core {
            1 => {
              let (org, db, _) = engine
                .seed("route_a", "db_a", "admin", TimeoutCeiling::default())
                .await
                .map_err(|err| err.to_string())?;
              engine
                .ensure_db_loaded(org.org_id, db.db_id, TimeoutBudget::empty())
                .await
                .map_err(|err| err.to_string())?;
              ready_tx
                .send((1, org.org_id, db.db_id))
                .await
                .map_err(|_| String::from("ready channel closed"))?;
              go1_rx
                .recv()
                .await
                .map_err(|_| String::from("core 1 go channel closed"))?;
              let event = loop {
                let ev = timeout(Duration::from_secs(5), invalidation.recv())
                  .await
                  .map_err(|_| String::from("core 1 did not receive active-org invalidation"))?
                  .map_err(|err| err.to_string())?;
                if ev.key != InvalidationKey::NodeLease {
                  break ev;
                }
              };
              let expected = InvalidationKey::Table {
                org_id: org.org_id,
                db_id: db.db_id,
                schema_id: SchemaId::new(1),
                table_id: TableId::new(9_001),
                new_epoch: 7,
              };
              if event.key != expected {
                return Err(format!(
                  "core 1 received unexpected invalidation: {:?}",
                  event.key
                ));
              }
              if let Ok(Ok(extra)) = timeout(Duration::from_millis(80), invalidation.recv()).await
                && extra.key != InvalidationKey::NodeLease
              {
                return Err(String::from(
                  "core 1 received an unrelated or cold-org invalidation",
                ));
              }
            }
            2 => {
              let (org, db, _) = engine
                .seed("route_b", "db_b", "admin", TimeoutCeiling::default())
                .await
                .map_err(|err| err.to_string())?;
              engine
                .ensure_db_loaded(org.org_id, db.db_id, TimeoutBudget::empty())
                .await
                .map_err(|err| err.to_string())?;
              ready_tx
                .send((2, org.org_id, db.db_id))
                .await
                .map_err(|_| String::from("ready channel closed"))?;
              go2_rx
                .recv()
                .await
                .map_err(|_| String::from("core 2 go channel closed"))?;
              let event = loop {
                let ev = timeout(Duration::from_secs(5), invalidation.recv())
                  .await
                  .map_err(|_| String::from("core 2 did not receive active-org invalidation"))?
                  .map_err(|err| err.to_string())?;
                if ev.key != InvalidationKey::NodeLease {
                  break ev;
                }
              };
              let expected = InvalidationKey::Table {
                org_id: org.org_id,
                db_id: db.db_id,
                schema_id: SchemaId::new(1),
                table_id: TableId::new(9_002),
                new_epoch: 7,
              };
              if event.key != expected {
                return Err(format!(
                  "core 2 received unexpected invalidation: {:?}",
                  event.key
                ));
              }
              if let Ok(Ok(extra)) = timeout(Duration::from_millis(80), invalidation.recv()).await
                && extra.key != InvalidationKey::NodeLease
              {
                return Err(String::from(
                  "core 2 received an unrelated or cold-org invalidation",
                ));
              }
            }
            3 => {
              let mut org_a = None;
              let mut org_b = None;
              for _ in 0..2 {
                let (which, org_id, db_id) = ready_rx
                  .recv()
                  .await
                  .map_err(|_| String::from("ready receiver closed"))?;
                if which == 1 {
                  org_a = Some((org_id, db_id));
                } else {
                  org_b = Some((org_id, db_id));
                }
              }
              for seq in 1..=10_000_u64 {
                let org_id = 3 + (seq % 24);
                source_tx
                  .send(CatalogInvalidation::Table {
                    org_id,
                    db_id: 1,
                    schema_id: 1,
                    table_id: seq,
                    new_epoch: 0,
                  })
                  .await
                  .map_err(|_| String::from("source channel closed"))?;
              }
              let (org_a, db_a) = org_a.ok_or_else(|| String::from("missing org A"))?;
              let (org_b, db_b) = org_b.ok_or_else(|| String::from("missing org B"))?;
              source_tx
                .send(CatalogInvalidation::Table {
                  org_id: org_a.get(),
                  db_id: db_a.get(),
                  schema_id: 1,
                  table_id: 9_001,
                  new_epoch: 7,
                })
                .await
                .map_err(|_| String::from("source channel closed"))?;
              source_tx
                .send(CatalogInvalidation::Table {
                  org_id: org_b.get(),
                  db_id: db_b.get(),
                  schema_id: 1,
                  table_id: 9_002,
                  new_epoch: 7,
                })
                .await
                .map_err(|_| String::from("source channel closed"))?;
              go1_tx
                .send(())
                .await
                .map_err(|_| String::from("core 1 go sender closed"))?;
              go2_tx
                .send(())
                .await
                .map_err(|_| String::from("core 2 go sender closed"))?;
            }
            _ => {}
          }
          Ok(())
        }
      },
    )
    .map_err(|err| err.to_string())?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
  .map_err(|err| err.to_string())?;
  Ok(())
}
