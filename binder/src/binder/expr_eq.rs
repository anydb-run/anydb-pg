//! Structural equality of bound expressions.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{catalog::CatalogView, ir::Slot};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Structural equality of two bound expressions.
  pub(crate) fn expr_eq(&self, left: ExprId, right: ExprId) -> bool {
    let mut stack = vec![(left, right)];
    while let Some((cur_left, cur_right)) = stack.pop() {
      if cur_left == cur_right {
        continue;
      }
      let (Some(a), Some(b)) = (
        self.plan.expr_node_li.get(cur_left.index()),
        self.plan.expr_node_li.get(cur_right.index()),
      ) else {
        return false;
      };
      match (a, b) {
        (ExprNode::Unary { op: ao, arg: aa }, ExprNode::Unary { op: bo, arg: ba }) if ao == bo => {
          stack.push((*aa, *ba));
        }
        (
          ExprNode::Binary {
            op: ao,
            left: al,
            right: ar,
          },
          ExprNode::Binary {
            op: bo,
            left: bl,
            right: br,
          },
        ) if ao == bo => {
          stack.push((*ar, *br));
          stack.push((*al, *bl));
        }
        (ExprNode::And(al, ar), ExprNode::And(bl, br))
        | (ExprNode::Or(al, ar), ExprNode::Or(bl, br))
        | (ExprNode::NullIf(al, ar), ExprNode::NullIf(bl, br)) => {
          stack.push((*ar, *br));
          stack.push((*al, *bl));
        }
        (ExprNode::Not(aa), ExprNode::Not(ba)) => stack.push((*aa, *ba)),
        (
          ExprNode::IsDistinct {
            left: al,
            right: ar,
            negated: an,
          },
          ExprNode::IsDistinct {
            left: bl,
            right: br,
            negated: bn,
          },
        ) if an == bn => {
          stack.push((*ar, *br));
          stack.push((*al, *bl));
        }
        (
          ExprNode::Case {
            when_li: aw,
            default: ad,
          },
          ExprNode::Case {
            when_li: bw,
            default: bd,
          },
        ) => {
          if !self.push_arg_range_eq(aw, bw, &mut stack) {
            return false;
          }
          stack.push((*ad, *bd));
        }
        (ExprNode::Coalesce(ar), ExprNode::Coalesce(br)) => {
          if !self.push_arg_range_eq(ar, br, &mut stack) {
            return false;
          }
        }
        (
          ExprNode::Cast {
            arg: aa, to: at, ..
          },
          ExprNode::Cast {
            arg: ba, to: bt, ..
          },
        ) if at == bt => {
          stack.push((*aa, *ba));
        }
        (ExprNode::FuncCall { id: ai, arg_li: ar }, ExprNode::FuncCall { id: bi, arg_li: br })
          if ai == bi =>
        {
          if !self.push_arg_range_eq(ar, br, &mut stack) {
            return false;
          }
        }
        (ExprNode::Param(sa), ExprNode::Param(sb)) => {
          let eq = match (
            self.plan.slot_li.get(*sa as usize),
            self.plan.slot_li.get(*sb as usize),
          ) {
            (Some(a), Some(b)) => self.slot_eq(a, b),
            _ => sa == sb,
          };
          if !eq {
            return false;
          }
        }
        _ => {
          if a != b {
            return false;
          }
        }
      }
    }
    true
  }

  fn push_arg_range_eq(
    &self,
    left: &Range<u32>,
    right: &Range<u32>,
    stack: &mut Vec<(ExprId, ExprId)>,
  ) -> bool {
    if left.end.saturating_sub(left.start) != right.end.saturating_sub(right.start) {
      return false;
    }
    let count = left.end.saturating_sub(left.start);
    for offset in 0..count {
      let left_arg = self
        .plan
        .expr_arg_li
        .get(left.start.saturating_add(offset) as usize);
      let right_arg = self
        .plan
        .expr_arg_li
        .get(right.start.saturating_add(offset) as usize);
      match (left_arg, right_arg) {
        (Some(&left_id), Some(&right_id)) => stack.push((left_id, right_id)),
        _ => return false,
      }
    }
    true
  }

  pub(super) fn slot_eq(&self, left: &Slot, right: &Slot) -> bool {
    match (left, right) {
      (Slot::Literal(a), Slot::Literal(b)) => a == b,
      (Slot::Param(a), Slot::Param(b)) => a == b,
      (Slot::OuterRef(a), Slot::OuterRef(b)) => a == b,
      (Slot::Aggregate(a), Slot::Aggregate(b)) => a == b,
      (Slot::Window(a), Slot::Window(b)) => a == b,
      (Slot::Subquery(a), Slot::Subquery(b)) => a == b,
      _ => false,
    }
  }

  /// Returns the slot of a bare column expression.
  pub(crate) fn bare_slot(&self, id: ExprId) -> Option<u32> {
    match self.plan.expr_node_li.get(id.index())? {
      ExprNode::Column(slot) => Some(*slot),
      _ => None,
    }
  }
}
