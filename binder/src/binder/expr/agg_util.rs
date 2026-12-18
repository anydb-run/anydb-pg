//! Aggregate tree inspection helpers.

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{catalog::CatalogView, ir::Slot};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn contains_aggregate(&self, id: ExprId) -> bool {
    let Some(node) = self.plan.expr_node_li.get(id.index()) else {
      return false;
    };
    match node {
      ExprNode::Param(slot) => matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Aggregate(_))
      ),
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.contains_aggregate(*arg)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.contains_aggregate(*left) || self.contains_aggregate(*right)
      }
      ExprNode::Case { when_li, default } => {
        (when_li.start..when_li.end).any(|index| {
          self
            .plan
            .expr_arg_li
            .get(index as usize)
            .is_some_and(|arg| self.contains_aggregate(*arg))
        }) || self.contains_aggregate(*default)
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        (range.start..range.end).any(|index| {
          self
            .plan
            .expr_arg_li
            .get(index as usize)
            .is_some_and(|arg| self.contains_aggregate(*arg))
        })
      }
      _ => false,
    }
  }
}
