//! Forward-only watermark advances and full-domain table invalidation.

use std::rc::Rc;

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, KvAutoIdStore};
use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::RuntimeInvalidation;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), String>;

fn cache() -> Result<BoundedAutoIdCache<KvAutoIdStore<ScopedMemKvStore>>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  BoundedAutoIdCache::new(
    KvAutoIdStore::new(engine.kv_backend()),
    AutoIdCfg::default(),
  )
  .map_err(|e| e.to_string())
}

#[test]
fn table_component_invalidates_embedded_table_window() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cache = cache()?;
    for table_id in [(1_u64 << 31), (1_u64 << 32) + 7, u64::MAX] {
      let key = AutoIdKey::column(1, 1, table_id, 3);
      assert_eq!(key.column_table_id(), table_id);

      for _ in 0..2 {
        cache
          .alloc_one_budget(key, AutoIdKind::Int8, 0, TimeoutBudget::empty())
          .await
          .map_err(|e| e.to_string())?;
      }
      assert!(cache.slot_of(key).is_some());
      assert_eq!(
        cache.invalidate_table(1, 1, table_id),
        1,
        "the exact 64-bit table id must find the embedded table window"
      );
      assert!(cache.slot_of(key).is_none());
    }
    Ok(())
  })
}

#[test]
fn cdc_invalidation_isolates_64bit_column_and_system_oid_windows() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let col_edge = AutoIdKey::column(1, 1, u64::MAX, u32::MAX);
    let col_high = AutoIdKey::column(1, 1, (1_u64 << 32) + 7, 1);
    let sys_oid = AutoIdKey::system(AutoIdKind::Oid, 1, 1);

    let cache = &engine.probe().auto_id.0;
    assert_eq!(
      cache
        .alloc_one_budget(col_edge, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(col_high, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      1
    );
    let oid_first = cache
      .alloc_one_budget(sys_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(oid_first, i64::from(anydb_catalog::FIRST_USER_OID));

    let slot_edge = cache
      .slot_of(col_edge)
      .ok_or_else(|| String::from("missing edge slot"))?;
    // A newer downward watermark on col_edge drops only col_edge and keeps col_high and sys_oid.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::AutoId {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        kind: col_edge.kind(),
        object_id: col_edge.object_id(),
        sub_id: col_edge.sub_id(),
        watermark: Some(0),
      },
      Tso::new(slot_edge.commit_ts.saturating_add(1)),
    ));
    assert!(cache.slot_of(col_edge).is_none());
    assert!(cache.slot_of(col_high).is_some());
    assert!(cache.slot_of(sys_oid).is_some());
    assert_eq!(
      cache
        .alloc_one_budget(col_high, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      2
    );
    let oid_second = cache
      .alloc_one_budget(sys_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(oid_second, oid_first + 1);

    // Invalidating system OID via CDC drops only the OID window, keeping col_high.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::AutoId {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        kind: sys_oid.kind(),
        object_id: sys_oid.object_id(),
        sub_id: sys_oid.sub_id(),
        watermark: None,
      },
      Tso::new(slot_edge.commit_ts.saturating_add(2)),
    ));
    assert!(cache.slot_of(sys_oid).is_none());
    assert!(cache.slot_of(col_high).is_some());
    assert_eq!(
      cache
        .alloc_one_budget(sys_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      oid_first + 8
    );
    Ok(())
  })
}
