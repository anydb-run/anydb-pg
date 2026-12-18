//! Structured sequence options and row-security toggles in the offline binder.

use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{Error, SchemaSnapshot};

#[test]
fn sequence_options_round_trip_into_the_catalog() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE SEQUENCE s AS int8 INCREMENT BY 2 START WITH 10 \
     MINVALUE 1 MAXVALUE 100 CACHE 3 CYCLE;",
  )?;
  let [meta] = schema.sequence_li() else {
    panic!("expected one sequence");
  };
  assert_eq!(meta.name.as_str(), "s");
  assert_eq!(meta.start, 10);
  assert_eq!(meta.increment, 2);
  assert_eq!(meta.min_value, 1);
  assert_eq!(meta.max_value, 100);
  assert!(meta.cycle);
  Ok(())
}

#[test]
fn sequence_bounds_follow_explicit_and_negated_options() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE SEQUENCE s INCREMENT -1 START 9 NO MINVALUE NO MAXVALUE NO CYCLE OWNED BY NONE;",
  )?;
  let [meta] = schema.sequence_li() else {
    panic!("expected one sequence");
  };
  assert_eq!(meta.increment, -1);
  assert_eq!(meta.start, 9);
  assert_eq!(meta.min_value, i64::MIN);
  assert_eq!(meta.max_value, i64::MAX);
  assert!(!meta.cycle);
  Ok(())
}

#[test]
fn sequence_defaults_stay_stable_without_options() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE SEQUENCE s;")?;
  let [meta] = schema.sequence_li() else {
    panic!("expected one sequence");
  };
  assert_eq!(meta.start, 1);
  assert_eq!(meta.increment, 1);
  assert_eq!(meta.min_value, i64::MIN);
  assert_eq!(meta.max_value, i64::MAX);
  assert!(!meta.cycle);
  Ok(())
}

#[test]
fn row_security_toggles_drive_the_table_meta() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE t (id int8);\
     ALTER TABLE t ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE t FORCE ROW LEVEL SECURITY;",
  )?;
  let [table] = schema.table_li() else {
    panic!("expected one table");
  };
  assert!(table.meta.rls);
  assert!(table.meta.force_rls);

  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE t (id int8);\
     ALTER TABLE t ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE t NO FORCE ROW LEVEL SECURITY;",
  )?;
  let [table] = schema.table_li() else {
    panic!("expected one table");
  };
  assert!(table.meta.rls);
  assert!(!table.meta.force_rls);

  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE t (id int8);\
     ALTER TABLE t ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE t DISABLE ROW LEVEL SECURITY;",
  )?;
  let [table] = schema.table_li() else {
    panic!("expected one table");
  };
  assert!(!table.meta.rls);
  Ok(())
}
