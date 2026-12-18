//! Window `PARTITION BY` / `ORDER BY` key projection.
//!
//! The window executor sorts materialized rows by column, while SQL allows any
//! expression as a window key. Before the `Window` node, a projection appends
//! each non-column key so the executor can read it as an ordinary column.

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  Error, Result, agg_result_type,
  catalog::CatalogView,
  ir::{AggFunc, ExprTy, PlanId, PlanNode, ProjectItem},
};

use super::{super::Binder, BoundColumn};

impl<C: CatalogView> Binder<'_, C> {
  /// Appends a projection for every non-column window key.
  ///
  /// `base_ty_li` describes the current window input columns. The returned
  /// count is the number of appended columns, which the caller adds to the
  /// window input width so the window result lane moves after them.
  pub(super) fn window_key_project(
    &mut self,
    plan: PlanId,
    base_ty_li: Vec<ExprTy>,
    window_index_li: &[u32],
  ) -> Result<(PlanId, u32)> {
    let extra_li = self.window_key_extra_li(window_index_li);
    if extra_li.is_empty() {
      return Ok((plan, 0));
    }
    let base_len = u32::try_from(base_ty_li.len())
      .map_err(|_| Error::Internal("window input width exceeds u32"))?;
    let name_id = self.make_name("?column?")?;
    let start = self.plan.mark_project_item();
    for (slot, ty) in base_ty_li.into_iter().enumerate() {
      let col = u32::try_from(slot).map_err(|_| Error::Internal("window column exceeds u32"))?;
      let expr = self.make_expr(ExprNode::Column(col), ty)?;
      self.plan.push_project_item(ProjectItem { expr, name_id })?;
    }
    for &expr in &extra_li {
      self.plan.push_project_item(ProjectItem { expr, name_id })?;
    }
    let item_li = self.plan.project_range_tail(start)?;
    let plan = self.make_node(PlanNode::Project {
      input: plan,
      item_li,
    })?;
    self.window_key_rewrite(window_index_li, base_len, &extra_li)?;
    let extra_len =
      u32::try_from(extra_li.len()).map_err(|_| Error::Internal("window key count exceeds u32"))?;
    Ok((plan, extra_len))
  }

  /// Collects the unique non-column expressions used by window keys.
  fn window_key_extra_li(&self, window_index_li: &[u32]) -> Vec<ExprId> {
    let mut out = Vec::new();
    for &win_idx in window_index_li {
      let Some(item) = self.plan.window_item_li.get(win_idx as usize) else {
        continue;
      };
      for index in item.partition_li.start..item.partition_li.end {
        if let Some(&expr) = self.plan.expr_ref_li.get(index as usize) {
          self.window_key_push(expr, &mut out);
        }
      }
      for index in item.order_li.start..item.order_li.end {
        if let Some(key) = self.plan.sort_key_li.get(index as usize) {
          self.window_key_push(key.expr, &mut out);
        }
      }
    }
    out
  }

  fn window_key_push(&self, expr: ExprId, out: &mut Vec<ExprId>) {
    if self.window_key_is_column(expr) || out.iter().any(|item| self.expr_eq(*item, expr)) {
      return;
    }
    out.push(expr);
  }

  fn window_key_is_column(&self, expr: ExprId) -> bool {
    matches!(
      self.plan.expr_node_li.get(expr.index()),
      Some(ExprNode::Column(_))
    )
  }

  /// Rewrites every non-column window key to the appended projection column.
  fn window_key_rewrite(
    &mut self,
    window_index_li: &[u32],
    base_len: u32,
    extra_li: &[ExprId],
  ) -> Result<()> {
    for &win_idx in window_index_li {
      let Some(item) = self.plan.window_item_li.get(win_idx as usize).cloned() else {
        continue;
      };
      let part_slice = self
        .plan
        .expr_ref_li
        .get(item.partition_li.start as usize..item.partition_li.end as usize)
        .unwrap_or(&[])
        .to_vec();
      let part_start = self.plan.mark_expr_ref();
      for expr in part_slice {
        let rewritten = self.window_key_column(expr, base_len, extra_li)?;
        self.plan.push_expr_ref(rewritten)?;
      }
      let new_part_li = self.plan.range_tail(part_start)?;
      let order_slice = self
        .plan
        .sort_key_li
        .get(item.order_li.start as usize..item.order_li.end as usize)
        .unwrap_or(&[])
        .to_vec();
      let order_start = self.plan.mark_sort_key();
      for mut key in order_slice {
        key.expr = self.window_key_column(key.expr, base_len, extra_li)?;
        self.plan.push_sort_key(key)?;
      }
      let new_order_li = self.plan.sort_range_tail(order_start)?;
      if let Some(slot) = self.plan.window_item_li.get_mut(win_idx as usize) {
        slot.partition_li = new_part_li;
        slot.order_li = new_order_li;
      }
    }
    Ok(())
  }

  fn window_key_column(
    &mut self,
    expr: ExprId,
    base_len: u32,
    extra_li: &[ExprId],
  ) -> Result<ExprId> {
    if self.window_key_is_column(expr) {
      return Ok(expr);
    }
    let pos = extra_li
      .iter()
      .position(|item| self.expr_eq(*item, expr))
      .ok_or_else(|| Error::Internal("window key expression is not projected"))?;
    let pos = u32::try_from(pos)
      .ok()
      .and_then(|pos| base_len.checked_add(pos))
      .ok_or_else(|| Error::Internal("window key column exceeds u32"))?;
    self.make_expr(ExprNode::Column(pos), self.ty_of(expr))
  }

  /// Describes the columns emitted by an aggregate window input.
  pub(super) fn agg_window_input_ty(
    &self,
    group_expr_li: &[ExprId],
    agg_index_li: &[u32],
  ) -> Vec<ExprTy> {
    let mut out = Vec::with_capacity(group_expr_li.len().saturating_add(agg_index_li.len()));
    out.extend(group_expr_li.iter().map(|expr| self.ty_of(*expr)));
    for &index in agg_index_li {
      let Some(item) = self.plan.agg_item_li.get(index as usize) else {
        continue;
      };
      let arg_ty = item.arg.map_or(
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
        |expr| self.ty_of(expr),
      );
      out.push(ExprTy {
        sql_type: agg_result_type(item.func, arg_ty.sql_type),
        nullable: !matches!(item.func, AggFunc::Count),
      });
    }
    out
  }

  /// Describes the columns emitted by a `FROM` window input.
  pub(super) fn window_input_ty_from(&self, col_li: &[BoundColumn]) -> Vec<ExprTy> {
    col_li
      .iter()
      .map(|col| ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      })
      .collect()
  }
}
