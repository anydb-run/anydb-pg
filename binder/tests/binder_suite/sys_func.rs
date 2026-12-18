//! System-function registration for shared advisory locks and notification.

use anydb_base::RoleId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int8);")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn sys_call(plan: &PlanIr, name: &str) -> bool {
  plan.expr_node_li.iter().enumerate().any(|(index, node)| {
    matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc)
      && plan.func_name(ExprId(u32::try_from(index).unwrap_or(u32::MAX))) == Some(name)
  })
}

#[test]
fn shared_advisory_and_listening_channel_functions_bind() -> Result<(), Error> {
  for (sql, name) in [
    (
      "SELECT pg_advisory_lock_shared(1)",
      "pg_advisory_lock_shared",
    ),
    (
      "SELECT pg_try_advisory_lock_shared(1, 2)",
      "pg_try_advisory_lock_shared",
    ),
    (
      "SELECT pg_advisory_xact_lock_shared(1)",
      "pg_advisory_xact_lock_shared",
    ),
    (
      "SELECT pg_try_advisory_xact_lock_shared(1)",
      "pg_try_advisory_xact_lock_shared",
    ),
    (
      "SELECT pg_advisory_unlock_shared(1)",
      "pg_advisory_unlock_shared",
    ),
    ("SELECT pg_listening_channels()", "pg_listening_channels"),
  ] {
    let plan = bind(sql)?;
    assert!(sys_call(&plan, name), "{name}");
  }
  Ok(())
}
