//! r5p1: composite field selections name their output column after the field.

use anydb_base::RoleId;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE t (id int8, note text)")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn output_name_li(plan: &PlanIr) -> Vec<&str> {
  let plan_ref = PlanIr::as_ref(plan);
  plan
    .output_li()
    .iter()
    .map(|col| plan_ref.name(col.name_id))
    .collect()
}

#[test]
fn direct_field_selection_uses_the_field_name() -> Result<(), Error> {
  let plan = bind("SELECT (ROW(1, 'ok')).f2")?;
  assert_eq!(output_name_li(&plan), ["f2"]);
  Ok(())
}

#[test]
fn field_selection_through_a_nested_row_uses_the_field_name() -> Result<(), Error> {
  let plan = bind("SELECT (ROW(ROW(1, 2), 'x')).f2")?;
  assert_eq!(output_name_li(&plan), ["f2"]);
  Ok(())
}

#[test]
fn quoted_field_selection_keeps_the_quoted_text() -> Result<(), Error> {
  let plan = bind("SELECT (ROW(1, 2)).\"f2\"")?;
  assert_eq!(output_name_li(&plan), ["f2"]);
  Ok(())
}

#[test]
fn explicit_alias_wins_over_the_field_name() -> Result<(), Error> {
  let plan = bind("SELECT (ROW(1, 2)).f2 AS custom")?;
  assert_eq!(output_name_li(&plan), ["custom"]);
  Ok(())
}

#[test]
fn arithmetic_target_keeps_the_anonymous_label() -> Result<(), Error> {
  let plan = bind("SELECT 1 + 2")?;
  assert_eq!(output_name_li(&plan), ["?column?"]);
  Ok(())
}

#[test]
fn outer_query_can_reference_the_derived_field_name() -> Result<(), Error> {
  let plan = bind("SELECT q.f2 FROM (SELECT (ROW(1, 'ok')).f2 FROM t) q")?;
  assert_eq!(output_name_li(&plan), ["f2"]);
  Ok(())
}
