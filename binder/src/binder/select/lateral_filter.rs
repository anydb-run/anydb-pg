//! Predicate pushdown below a lateral join.
//!
//! A `WHERE` conjunct that reads only the left side of a lateral join can run
//! before the right side is evaluated once per left row. PostgreSQL performs
//! this pushdown, and it is observable when the right side raises an error on
//! rows the predicate would have rejected first (for example a JSON table
//! function over a non-JSON column).

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, Slot},
  opt::conjunct_li,
};
use anydb_sql_ir::JoinKind;

use super::super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Splits a `WHERE` predicate around a lateral join.
  ///
  /// Conjuncts that reference only the left output columns move below the
  /// join; the rest keep their original position above it.
  pub(super) fn lateral_filter_build(
    &mut self,
    plan: PlanId,
    pred: ExprId,
    total_width: u32,
  ) -> Result<PlanId> {
    // A correlated table function makes the binder wrap the whole `FROM` join
    // in an extra `Lateral`; push through it so the inner join is reached.
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(plan).cloned()
      && let Some(inner) = self.push_join_filter(input, pred, total_width)?
    {
      return self.make_node(PlanNode::Lateral {
        input: inner,
        depth,
      });
    }
    match self.push_join_filter(plan, pred, total_width)? {
      Some(plan) => Ok(plan),
      None => self.make_node(PlanNode::Filter { input: plan, pred }),
    }
  }

  /// Splits `pred` around one lateral join, or returns `None` when `plan` is
  /// not such a join or no conjunct can move.
  fn push_join_filter(
    &mut self,
    plan: PlanId,
    pred: ExprId,
    total_width: u32,
  ) -> Result<Option<PlanId>> {
    let Some(PlanNode::Join(join)) = self.plan.node(plan).cloned() else {
      return Ok(None);
    };
    if !matches!(join.kind, JoinKind::Inner | JoinKind::Cross) {
      return Ok(None);
    }
    let Some(PlanNode::Lateral { input, .. }) = self.plan.node(join.right).cloned() else {
      return Ok(None);
    };
    let Some(right_width) = self.plan_width(input) else {
      return Ok(None);
    };
    let left_width = total_width.saturating_sub(right_width);
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut push_li = Vec::new();
    let mut stay_li = Vec::new();
    for conjunct in conjunct_li(&plan_ref, pred) {
      if self.left_only_expr(conjunct, left_width) {
        push_li.push(conjunct);
      } else {
        stay_li.push(conjunct);
      }
    }
    if push_li.is_empty() {
      return Ok(None);
    }
    let push_pred = self.and_chain(&push_li)?;
    let left = self.make_node(PlanNode::Filter {
      input: join.left,
      pred: push_pred,
    })?;
    let joined = self.make_node(PlanNode::Join(JoinNode { left, ..join }))?;
    match self.and_chain_opt(&stay_li)? {
      Some(stay_pred) => Ok(Some(self.make_node(PlanNode::Filter {
        input: joined,
        pred: stay_pred,
      })?)),
      None => Ok(Some(joined)),
    }
  }

  /// Whether `expr` reads only columns in `[0, width)`.
  fn left_only_expr(&self, expr: ExprId, width: u32) -> bool {
    let Some(node) = self.plan.expr_node_li.get(expr.index()) else {
      return false;
    };
    match node {
      ExprNode::Column(slot) => *slot < width,
      ExprNode::Param(slot) => !matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Subquery(_))
      ),
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.left_only_expr(*arg, width)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.left_only_expr(*left, width) && self.left_only_expr(*right, width)
      }
      ExprNode::Case { when_li, default } => {
        let mut ok = self.left_only_expr(*default, width);
        for index in when_li.start..when_li.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            ok &= self.left_only_expr(arg, width);
          }
        }
        ok
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let ExprNode::FuncCall { id, .. } = node
          && id.is_volatile()
        {
          return false;
        }
        let mut ok = true;
        for index in range.start..range.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            ok &= self.left_only_expr(arg, width);
          }
        }
        ok
      }
      _ => true,
    }
  }

  fn and_chain(&mut self, conjunct_li: &[ExprId]) -> Result<ExprId> {
    self
      .and_chain_opt(conjunct_li)?
      .ok_or_else(|| Error::Internal("empty conjunct list"))
  }

  fn and_chain_opt(&mut self, conjunct_li: &[ExprId]) -> Result<Option<ExprId>> {
    let Some((&first, rest)) = conjunct_li.split_first() else {
      return Ok(None);
    };
    let mut acc = first;
    for &next in rest {
      acc = self.make_expr(
        ExprNode::And(acc, next),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )?;
    }
    Ok(Some(acc))
  }

  /// Output width of one plan node, or `None` when it is not a row source the
  /// pushdown can reason about.
  fn plan_width(&self, id: PlanId) -> Option<u32> {
    match self.plan.node(id)? {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(scan) => Some(
        scan.col_li.end.saturating_sub(scan.col_li.start)
          + u32::try_from(scan.sys_col_li.len()).unwrap_or(u32::MAX),
      ),
      PlanNode::IndexScan(scan) => Some(scan.col_li.end.saturating_sub(scan.col_li.start)),
      PlanNode::Values(node) => Some(node.col_len),
      PlanNode::TableFunc(tf) => Some(tf.col_len),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.plan_width(*input),
      PlanNode::Project { item_li, .. } => Some(item_li.end.saturating_sub(item_li.start)),
      PlanNode::Aggregate(agg) => Some(
        agg.group_li.end.saturating_sub(agg.group_li.start)
          + agg.agg_li.end.saturating_sub(agg.agg_li.start),
      ),
      PlanNode::Window(window) => Some(
        window
          .input_col_len
          .saturating_add(window.window_li.end.saturating_sub(window.window_li.start)),
      ),
      PlanNode::Join(join) => Some(
        self
          .plan_width(join.left)?
          .saturating_add(self.plan_width(join.right)?),
      ),
      PlanNode::SetOp { left, .. } => self.plan_width(*left),
      _ => None,
    }
  }
}
