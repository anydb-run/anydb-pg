//! Billing arithmetic helpers.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_sysview::{
  SessionAuth, UsageCounter, UsageSnapshot, carried_byte_sec, pg_size_pretty,
};

#[test]
fn carry_forward_multiplies_idle_size() {
  assert_eq!(carried_byte_sec(1_000, 10, 1_000, 1_060), 60_010);
}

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
fn heterogeneous_rollup_timestamps_carry_each_node_independently() {
  let now = 1_700_000_000;
  let snapshot = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000,
        last_rollup_ts: now - 10,
        ..UsageCounter::default()
      },
      UsageCounter {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 2_000,
        last_rollup_ts: now - 5,
        ..UsageCounter::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let total = snapshot.current_for(&session(), OrgId::new(1), DatabaseId::new(1), now);
  assert_eq!(total.storage_byte, 3_000);
  assert_eq!(
    total.storage_byte_sec, 20_000,
    "each node carries its own idle interval"
  );
}

#[test]
fn never_rolled_counter_does_not_bill_its_whole_lifetime() {
  let now = 1_700_000_000;
  let snapshot = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000,
      storage_byte_sec: 500,
      last_rollup_ts: 0,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let total = snapshot.current_for(&session(), OrgId::new(1), DatabaseId::new(1), now);
  assert_eq!(total.storage_byte_sec, 500);
}
