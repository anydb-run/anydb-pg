//! Shared fixtures for the optimizer integration tests.

use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{Error, PlanId, PlanIr, PlanNode, SchemaSnapshot};

pub use super::support::{bind, ctx};

pub fn plain_schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE plain (id int8 NOT NULL, name text, v int8, score float8, emb vector);",
  )
}

pub fn first_node(plan: &PlanIr, pred: impl Fn(&PlanNode) -> bool) -> Option<&PlanNode> {
  (0..64)
    .filter_map(|index| plan.node(PlanId(index)))
    .find(|node| pred(node))
}

pub fn filter_pred(plan: &PlanIr, id: PlanId) -> Option<anydb_expr::ExprId> {
  match plan.node(id)? {
    PlanNode::Filter { pred, .. } => Some(*pred),
    PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => filter_pred(plan, *input),
    PlanNode::Aggregate(agg) => filter_pred(plan, agg.input),
    PlanNode::Window(window) => filter_pred(plan, window.input),
    _ => None,
  }
}
