//! Binder tests for explicit column and table constraint binding (r17p3).

use anydb_catalog::ConstraintKind;
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::SchemaSnapshot;

#[test]
fn create_table_binds_inline_column_constraints_explicitly() {
  let snap = SchemaSnapshot::from_ddl(
    "CREATE TABLE parent (id int PRIMARY KEY);
     CREATE TABLE child (
       id int PRIMARY KEY,
       code text UNIQUE,
       score int CHECK (score > 0),
       parent_id int REFERENCES parent(id)
     );",
  )
  .expect("valid DDL should bind cleanly");
  let child = snap
    .table_li()
    .iter()
    .find(|tbl| tbl.meta.name.as_str() == "child")
    .expect("child table missing");
  assert!(
    child
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::PrimaryKey)
  );
  assert!(
    child
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::Unique)
  );
  assert!(
    child
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::Check)
  );
  assert!(
    child
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::ForeignKey)
  );
}

#[test]
fn create_table_rejects_unsupported_column_constraints() {
  let err_partial = SchemaSnapshot::from_ddl(
    "CREATE TABLE p (id int PRIMARY KEY);
     CREATE TABLE c (id int REFERENCES p(id) MATCH PARTIAL);",
  )
  .expect_err("MATCH PARTIAL must be rejected");
  assert_eq!(err_partial.sqlstate(), "0A000");

  let err_collate = SchemaSnapshot::from_ddl("CREATE TABLE t (s text COLLATE \"C\");")
    .expect_err("COLLATE column constraint must be rejected");
  assert_eq!(err_collate.sqlstate(), "0A000");
}
