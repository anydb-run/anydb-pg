//! SQLancer `IN (subquery)` coercion regressions.

use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{Error, PlanIr, SchemaSnapshot, Slot, SubqueryKind};

use crate::support::bind;

fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE t (id numeric(12, 2), n int4, big int8);\
     CREATE TABLE u (id int4, wide int8);",
  )
}

fn has_in_subquery(plan: &PlanIr) -> bool {
  plan
    .slot_li()
    .iter()
    .any(|slot| matches!(slot, Slot::Subquery(reference) if reference.kind == SubqueryKind::In))
}

#[test]
fn in_subquery_resolves_numeric_and_integer_width_pairs() -> Result<(), Error> {
  let schema = schema()?;
  // The left operand keeps `numeric`/`int8` instead of being forced down to
  // the subquery's `int4` output, which PostgreSQL would reject.
  for sql in [
    "SELECT id IN (SELECT id FROM u) FROM t",
    "SELECT big IN (SELECT id FROM u) FROM t",
    "SELECT n IN (SELECT wide FROM u) FROM t",
    "SELECT n NOT IN (SELECT id FROM u) FROM t",
  ] {
    let plan = bind(&schema, sql)?;
    assert!(has_in_subquery(&plan), "{sql}");
  }
  Ok(())
}

#[test]
fn in_subquery_still_rejects_unrelated_types() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT id IN (SELECT id::text FROM u) FROM t")
    .expect_err("numeric and text are not implicitly comparable");
  assert!(err.to_string().contains("cannot cast"), "{err}");
  Ok(())
}
