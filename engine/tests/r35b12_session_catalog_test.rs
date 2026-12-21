//! Replication-slot statement detection regression migrated from inline session/catalog tests.

use anydb_pg_engine::sql::sql_reads_replication_slots;

#[test]
fn replication_slot_needle_is_case_insensitive() {
  assert!(sql_reads_replication_slots(
    "SELECT * FROM PG_CATALOG.pg_replication_slots"
  ));
  assert!(!sql_reads_replication_slots("SELECT 1"));
  assert!(!sql_reads_replication_slots(
    "SELECT * FROM pg_replication_slot"
  ));
}
