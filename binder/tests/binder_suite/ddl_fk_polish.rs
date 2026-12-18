//! `r4e1c2` regression: foreign-key polish around `REFERENCES` targets.
//!
//! Covers the schema qualifier of the declaration row (`ForeignKey.ref_schema`),
//! the stored catalog row of a self-referencing target and the accepted-but-
//! unmodeled `NOT VALID` attribute.

use anydb_catalog::FkAction;

use crate::support::{snapshot, table_of};

#[test]
fn unqualified_target_carries_no_schema() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES parent (id));",
  );
  let fk = &table_of(&schema, "child").fk_li[0];
  // A single-part target must not leak the table name as a schema.
  assert_eq!(fk.ref_schema, None);
}

#[test]
fn qualified_target_keeps_its_schema() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES public.parent (id));",
  );
  let fk = &table_of(&schema, "child").fk_li[0];
  assert_eq!(
    fk.ref_schema.as_ref().map(|name| name.as_str()),
    Some("public")
  );
}

#[test]
fn three_part_target_keeps_the_schema() {
  let schema = snapshot(
    "CREATE SCHEMA app; \
     CREATE TABLE app.parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES dev.app.parent (id));",
  );
  let fk = &table_of(&schema, "child").fk_li[0];
  assert_eq!(
    fk.ref_schema.as_ref().map(|name| name.as_str()),
    Some("app")
  );
}

#[test]
fn self_reference_keeps_the_stored_row() {
  let schema = snapshot(
    "CREATE TABLE node (id bigint PRIMARY KEY, \
     parent_id bigint REFERENCES node (id) ON DELETE SET NULL);",
  );
  let node = table_of(&schema, "node");
  assert_eq!(node.fk_li.len(), 1, "one declaration fk expected");
  let stored = &node.meta.foreign_key_li;
  assert_eq!(
    stored.len(),
    1,
    "self-referencing target must store its row"
  );
  let stored = &stored[0];
  // The pg_constraint conf* characters come from these actions.
  assert_eq!(stored.on_delete.as_char(), 'n');
  assert_eq!(stored.ref_table_id, node.meta.table_id);
  assert_eq!(stored.ref_schema_id, node.meta.schema_id);
  assert_eq!(stored.ref_col_li, vec![node.meta.column_li[0].col_id]);
  assert_eq!(stored.col_li, vec![node.meta.column_li[1].col_id]);
}

#[test]
fn column_not_valid_is_accepted() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES parent (id) \
     ON DELETE SET NULL NOT VALID);",
  );
  let child = table_of(&schema, "child");
  assert_eq!(child.fk_li.len(), 1, "one declaration fk expected");
  assert_eq!(child.fk_li[0].on_delete, FkAction::SetNull);
  let stored = &child.meta.foreign_key_li[0];
  assert_eq!(stored.on_delete.as_char(), 'n');
}

#[test]
fn table_level_not_valid_is_accepted() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint, \
     CONSTRAINT child_pid_fkey FOREIGN KEY (pid) REFERENCES parent (id) NOT VALID);",
  );
  let child = table_of(&schema, "child");
  assert_eq!(child.fk_li.len(), 1, "one declaration fk expected");
  assert_eq!(child.meta.foreign_key_li.len(), 1);
}
