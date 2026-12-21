//! Raw usage snapshot aggregation and display helpers.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_sysview::{SessionAuth, UsageCounter, UsageSnapshot, pg_size_pretty};

#[test]
fn size_pretty_unit_li() {
  assert_eq!(pg_size_pretty(512), "512 bytes");
  assert_eq!(pg_size_pretty(10_240), "10 kB");
  assert_eq!(pg_size_pretty(10 * 1024 * 1024), "10 MB");
}

fn session() -> SessionAuth {
  SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
}

#[test]
fn current_for_sums_raw_counters_across_nodes() {
  let snapshot = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000,
        read_row_cnt: 3,
        write_row_cnt: 5,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 2_000,
        read_row_cnt: 4,
        write_row_cnt: 6,
        ..UsageCounter::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let total = snapshot.current_for(&session(), OrgId::new(1), DatabaseId::new(1), 1_700_000_000);
  assert_eq!(total.storage_byte, 3_000);
  assert_eq!(total.read_row_cnt, 7);
  assert_eq!(total.write_row_cnt, 11);
}

#[test]
fn current_for_rejects_unscoped_org() {
  let snapshot = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(2),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000,
      read_row_cnt: 3,
      write_row_cnt: 5,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let total = snapshot.current_for(&session(), OrgId::new(2), DatabaseId::new(1), 1_700_000_000);
  assert_eq!(
    total,
    UsageCounter {
      org_id: OrgId::new(2),
      db_id: DatabaseId::new(1),
      ..UsageCounter::default()
    }
  );
}
