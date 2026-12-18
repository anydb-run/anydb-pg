//! `r4e1c1` regression: foreign-key referential actions persist to the catalog.
//!
//! The declaration row (`TableSnapshot.fk_li`) and the stored catalog row
//! (`TableMeta.foreign_key_li`) both carry the actions; the latter drives the
//! `pg_constraint` `confupdtype`/`confdeltype`/`confmatchtype` characters and
//! the deparse `REFERENCES` rendering, where silent defaults stay unrendered
//! like PostgreSQL.

use anydb_catalog::{FkAction, FkMatch};
use anydb_plan::TableSnapshot;

use crate::support::{snapshot, table_of};

/// The single stored catalog foreign-key row of `table`.
fn stored_fk_of(table: &TableSnapshot) -> &anydb_catalog::ForeignKeyMeta {
  assert_eq!(table.meta.foreign_key_li.len(), 1, "one stored fk expected");
  &table.meta.foreign_key_li[0]
}

#[test]
fn explicit_actions_persist_to_the_catalog() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES parent (id) \
     MATCH FULL ON UPDATE CASCADE ON DELETE SET NULL);",
  );
  let child = table_of(&schema, "child");
  assert_eq!(child.fk_li.len(), 1, "one declaration fk expected");
  let fk = &child.fk_li[0];
  assert_eq!(fk.name.as_str(), "pid_fkey");
  assert_eq!(fk.on_update, FkAction::Cascade);
  assert_eq!(fk.on_delete, FkAction::SetNull);
  assert_eq!(fk.match_type, FkMatch::Full);

  let stored = stored_fk_of(child);
  assert_eq!(stored.name.as_str(), "pid_fkey");
  // The pg_constraint conf* characters come from these actions.
  assert_eq!(stored.on_update.as_char(), 'c');
  assert_eq!(stored.on_delete.as_char(), 'n');
  assert_eq!(stored.match_type, FkMatch::Full);
  let parent = table_of(&schema, "parent");
  assert_eq!(stored.ref_table_id, parent.meta.table_id);
  assert_eq!(stored.ref_schema_id, parent.meta.schema_id);
  assert_eq!(stored.ref_col_li, vec![parent.meta.column_li[0].col_id]);
}

#[test]
fn implicit_actions_store_the_silent_defaults() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint REFERENCES parent (id));",
  );
  let child = table_of(&schema, "child");
  let fk = &child.fk_li[0];
  assert_eq!(fk.on_update, FkAction::NoAction);
  assert_eq!(fk.on_delete, FkAction::NoAction);
  assert_eq!(fk.match_type, FkMatch::Simple);
  let stored = stored_fk_of(child);
  // PostgreSQL renders neither `NO ACTION` nor `MATCH SIMPLE`.
  assert_eq!(stored.on_update.as_char(), 'a');
  assert_eq!(stored.on_delete.as_char(), 'a');
  assert_eq!(stored.match_type, FkMatch::Simple);
}

#[test]
fn table_level_actions_persist_to_the_catalog() {
  let schema = snapshot(
    "CREATE TABLE parent (id bigint PRIMARY KEY); \
     CREATE TABLE child (id bigint, pid bigint, \
     CONSTRAINT child_pid_fkey FOREIGN KEY (pid) REFERENCES public.parent (id) \
     ON UPDATE RESTRICT ON DELETE SET DEFAULT);",
  );
  let child = table_of(&schema, "child");
  let fk = &child.fk_li[0];
  assert_eq!(fk.name.as_str(), "child_pid_fkey");
  assert_eq!(fk.on_update, FkAction::Restrict);
  assert_eq!(fk.on_delete, FkAction::SetDefault);
  let stored = stored_fk_of(child);
  assert_eq!(stored.on_update.as_char(), 'r');
  assert_eq!(stored.on_delete.as_char(), 'd');
}

#[test]
fn unresolved_targets_skip_the_stored_row() {
  // PostgreSQL rejects a foreign key whose target does not exist; the
  // declaration row still carries the actions for the planner.
  let schema = snapshot(
    "CREATE TABLE child (id bigint, pid bigint REFERENCES parent (id) ON DELETE CASCADE);",
  );
  let child = table_of(&schema, "child");
  assert_eq!(child.fk_li.len(), 1);
  assert_eq!(child.fk_li[0].on_delete, FkAction::Cascade);
  assert!(child.meta.foreign_key_li.is_empty());
}
