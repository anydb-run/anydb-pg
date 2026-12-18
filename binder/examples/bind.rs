//! Binds one query against an offline schema snapshot.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{BindContext, PlanNode, RoleContext, SchemaSnapshot};

fn main() -> Result<(), anydb_plan::Error> {
  let schema =
    SchemaSnapshot::from_ddl("CREATE TABLE account (id int8 PRIMARY KEY, name text NOT NULL);")?;
  let ctx = BindContext::new(OrgId::new(1), DatabaseId::new(1), "anydb", "alice");
  let plan = bind_sql(
    &schema,
    ctx,
    RoleContext::role(RoleId::new(1)),
    "SELECT id, name FROM account WHERE id > $1",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  assert!(matches!(
    plan.node(plan.root()),
    Some(PlanNode::Project { .. })
  ));
  Ok(())
}
