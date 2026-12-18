//! PostgreSQL 19 binder features: text search, grouping sets and `RETURNING
//! WITH`.

use anydb_base::{RoleId, SQLSTATE_SYNTAX_ERROR};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{BoundValue, Error, PlanNode, RoleContext, SchemaSnapshot, Slot};

use crate::support::ctx;

fn schema() -> SchemaSnapshot {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE fts (a text, b text);\
     CREATE TABLE grp (a int8, b int8);\
     CREATE TABLE t (id int8, name text);",
  )
  .expect("schema")
}

fn bind(sql: &str) -> Result<anydb_plan::PlanIr, Error> {
  let schema = schema();
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn find_aggregate(
  plan: &anydb_plan::PlanIr,
  id: anydb_plan::PlanId,
) -> Option<&anydb_plan::AggregateNode> {
  match plan.node(id)? {
    PlanNode::Aggregate(agg) => Some(agg),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. } => find_aggregate(plan, *input),
    _ => None,
  }
}

#[test]
fn text_search_operator_maps_to_tsvector_match() {
  let plan = bind("SELECT a @@ b FROM fts").expect("@@ binds");
  assert!(
    plan
      .func_name_li()
      .iter()
      .any(|name| name.as_str() == "pg_catalog.tsvector_match")
  );
}

#[test]
fn rollup_binds_grouping_sets() {
  let plan = bind("SELECT a, b, count(*) FROM grp GROUP BY ROLLUP(a, b)").expect("rollup binds");
  let agg = find_aggregate(&plan, plan.root()).expect("aggregate");
  assert_eq!(agg.grouping_set_li, vec![vec![0, 1], vec![0], Vec::new()]);
}

#[test]
fn grouping_sets_keep_composite_sets() {
  let plan = bind("SELECT a, b, count(*) FROM grp GROUP BY GROUPING SETS ((a, b), (a))")
    .expect("grouping sets bind");
  let agg = find_aggregate(&plan, plan.root()).expect("aggregate");
  assert_eq!(agg.grouping_set_li, vec![vec![0, 1], vec![0]]);
}

#[test]
fn on_conflict_do_select_requires_returning() {
  let error = bind("INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO SELECT").expect_err("42601");
  assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
}

#[test]
fn returning_with_marks_old_and_new_explicit() {
  let plan = bind(
    "INSERT INTO t (id, name) VALUES (1, 'a') \
     RETURNING WITH (OLD AS o, NEW AS n) o.id, n.id",
  )
  .expect("RETURNING WITH binds");
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    panic!("expected insert root");
  };
  let old_new = insert.returning_old_new.as_ref().expect("old/new aliases");
  assert!(old_new.explicit);
  assert_eq!(old_new.old_alias, "o");
  assert_eq!(old_new.new_alias, "n");
  assert_eq!(plan.output_li().len(), 2);

  // Unqualified names and `*` follow the NEW side.
  let plan = bind("UPDATE t SET name = 'b' RETURNING WITH (OLD AS o, NEW AS n) name")
    .expect("unqualified RETURNING WITH binds");
  assert_eq!(plan.output_li().len(), 1);
  let plan = bind("UPDATE t SET name = 'b' RETURNING WITH (OLD AS o, NEW AS n) *")
    .expect("star RETURNING WITH binds");
  assert_eq!(plan.output_li().len(), 2);
}

#[test]
fn lag_unknown_first_arg_does_not_fail_default_cast() {
  let plan = bind("SELECT lag(NULL, 1, 0) OVER (ORDER BY id) FROM t").expect("lag(NULL, 1, 0)");
  assert_eq!(plan.output_li().len(), 1);
}

#[test]
fn text_search_config_strips_pg_catalog() {
  let plan = bind("SELECT to_tsvector('pg_catalog.english', a) FROM fts").expect("binds");
  let config = plan
    .expr_node_li
    .iter()
    .find_map(|node| match node {
      ExprNode::FuncCall { id, arg_li } if *id == FuncId::ToTsvector => Some(arg_li.start),
      _ => None,
    })
    .and_then(|start| plan.expr_arg_li.get(start as usize))
    .and_then(|arg| plan.expr_node_li.get(arg.index()))
    .and_then(|node| match node {
      ExprNode::Param(slot) => plan.slot_li.get(*slot as usize),
      _ => None,
    })
    .and_then(|slot| match slot {
      Slot::Literal(BoundValue::Text(text)) => Some(text.as_str()),
      _ => None,
    });
  assert_eq!(config, Some("english"));
}
