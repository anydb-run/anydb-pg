//! Two-stage projection splitting for nested set-returning expressions.

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{PlanId, PlanNode, ProjectItem},
};
use ihash::{HashMap, HashMapExt};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Builds one `Project` or two stacked `Project` nodes when any item nests a
  /// set-returning call inside another expression such as `(aclexplode(x)).field`.
  pub(super) fn build_srf_aware_project(
    &mut self,
    input: PlanId,
    item_li: Vec<ProjectItem>,
    hidden_item_li: Vec<ProjectItem>,
  ) -> Result<PlanId> {
    let needs_split = item_li
      .iter()
      .chain(&hidden_item_li)
      .any(|item| self.has_nested_srf(item.expr));
    if !needs_split {
      return self.emit_project(input, item_li.into_iter().chain(hidden_item_li));
    }
    let mut lower_item_li = Vec::new();
    let mut lower_map: HashMap<u32, u32> = HashMap::new();
    let mut upper_item_li = Vec::with_capacity(item_li.len() + hidden_item_li.len());
    for item in item_li.into_iter().chain(hidden_item_li) {
      let expr = self.split_srf_root(item.expr, &mut lower_item_li, &mut lower_map)?;
      upper_item_li.push(ProjectItem {
        expr,
        name_id: item.name_id,
      });
    }
    let lower_plan = self.emit_project(input, lower_item_li)?;
    self.emit_project(lower_plan, upper_item_li)
  }

  fn emit_project(
    &mut self,
    input: PlanId,
    item_li: impl IntoIterator<Item = ProjectItem>,
  ) -> Result<PlanId> {
    let item_start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let range = self.plan.project_range_tail(item_start)?;
    self.make_node(PlanNode::Project {
      input,
      item_li: range,
    })
  }

  fn has_nested_srf(&self, id: ExprId) -> bool {
    if self.plan.as_ref().is_set_returning(id) {
      return false;
    }
    self.expr_contains_srf(id)
  }

  fn expr_contains_srf(&self, id: ExprId) -> bool {
    if self.plan.as_ref().is_set_returning(id) {
      return true;
    }
    let Some(node) = self.plan.expr_node_li.get(id.index()).cloned() else {
      return false;
    };
    self
      .expr_child_li(&node)
      .any(|child| self.expr_contains_srf(child))
  }

  fn expr_reads_column(&self, id: ExprId) -> bool {
    let Some(node) = self.plan.expr_node_li.get(id.index()).cloned() else {
      return false;
    };
    if matches!(node, ExprNode::Column(_)) {
      return true;
    }
    self
      .expr_child_li(&node)
      .any(|child| self.expr_reads_column(child))
  }

  fn expr_child_li(&self, node: &ExprNode) -> impl Iterator<Item = ExprId> {
    let mut item_li = Vec::new();
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        item_li.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        item_li.push(*left);
        item_li.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        item_li.extend_from_slice(
          self
            .plan
            .expr_arg_li
            .get(when_li.start as usize..when_li.end as usize)
            .unwrap_or(&[]),
        );
        item_li.push(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        item_li.extend_from_slice(
          self
            .plan
            .expr_arg_li
            .get(range.start as usize..range.end as usize)
            .unwrap_or(&[]),
        );
      }
      _ => {}
    }
    item_li.into_iter()
  }

  fn push_lower_expr(
    &mut self,
    id: ExprId,
    lower_item_li: &mut Vec<ProjectItem>,
    lower_map: &mut HashMap<u32, u32>,
  ) -> Result<ExprId> {
    let ty = self.ty_of(id);
    if let Some(&slot) = lower_map.get(&id.0) {
      return self.make_expr(ExprNode::Column(slot), ty);
    }
    let slot = u32::try_from(lower_item_li.len())
      .map_err(|_| Error::Internal("srf split slot exceeds u32"))?;
    let name_id = self.make_name(&format!("_srf_{slot}"))?;
    lower_item_li.push(ProjectItem { expr: id, name_id });
    lower_map.insert(id.0, slot);
    self.make_expr(ExprNode::Column(slot), ty)
  }

  fn split_srf_root(
    &mut self,
    id: ExprId,
    lower_item_li: &mut Vec<ProjectItem>,
    lower_map: &mut HashMap<u32, u32>,
  ) -> Result<ExprId> {
    if !self.expr_contains_srf(id) {
      return self.push_lower_expr(id, lower_item_li, lower_map);
    }
    self.split_srf_expr(id, lower_item_li, lower_map)
  }

  fn split_srf_expr(
    &mut self,
    id: ExprId,
    lower_item_li: &mut Vec<ProjectItem>,
    lower_map: &mut HashMap<u32, u32>,
  ) -> Result<ExprId> {
    if self.plan.as_ref().is_set_returning(id) {
      return self.push_lower_expr(id, lower_item_li, lower_map);
    }
    if !self.expr_contains_srf(id) {
      if self.expr_reads_column(id) {
        return self.push_lower_expr(id, lower_item_li, lower_map);
      }
      return Ok(id);
    }
    let Some(node) = self.plan.expr_node_li.get(id.index()).cloned() else {
      return Ok(id);
    };
    let ty = self.ty_of(id);
    let new_id = match node {
      ExprNode::Unary { op, arg } => {
        let new_arg = self.split_srf_expr(arg, lower_item_li, lower_map)?;
        self.make_expr(ExprNode::Unary { op, arg: new_arg }, ty)?
      }
      ExprNode::Not(arg) => {
        let new_arg = self.split_srf_expr(arg, lower_item_li, lower_map)?;
        self.make_expr(ExprNode::Not(new_arg), ty)?
      }
      ExprNode::Cast { arg, to, type_mod } => {
        let new_arg = self.split_srf_expr(arg, lower_item_li, lower_map)?;
        self.make_expr(
          ExprNode::Cast {
            arg: new_arg,
            to,
            type_mod,
          },
          ty,
        )?
      }
      ExprNode::Binary { op, left, right } => {
        let new_left = self.split_srf_expr(left, lower_item_li, lower_map)?;
        let new_right = self.split_srf_expr(right, lower_item_li, lower_map)?;
        self.make_expr(
          ExprNode::Binary {
            op,
            left: new_left,
            right: new_right,
          },
          ty,
        )?
      }
      ExprNode::And(left, right) => {
        let new_left = self.split_srf_expr(left, lower_item_li, lower_map)?;
        let new_right = self.split_srf_expr(right, lower_item_li, lower_map)?;
        self.make_expr(ExprNode::And(new_left, new_right), ty)?
      }
      ExprNode::Or(left, right) => {
        let new_left = self.split_srf_expr(left, lower_item_li, lower_map)?;
        let new_right = self.split_srf_expr(right, lower_item_li, lower_map)?;
        self.make_expr(ExprNode::Or(new_left, new_right), ty)?
      }
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => {
        let new_left = self.split_srf_expr(left, lower_item_li, lower_map)?;
        let new_right = self.split_srf_expr(right, lower_item_li, lower_map)?;
        self.make_expr(
          ExprNode::IsDistinct {
            left: new_left,
            right: new_right,
            negated,
          },
          ty,
        )?
      }
      ExprNode::NullIf(left, right) => {
        let new_left = self.split_srf_expr(left, lower_item_li, lower_map)?;
        let new_right = self.split_srf_expr(right, lower_item_li, lower_map)?;
        self.make_expr(ExprNode::NullIf(new_left, new_right), ty)?
      }
      ExprNode::Case { when_li, default } => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(when_li.start as usize..when_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        for arg in arg_li {
          new_arg_li.push(self.split_srf_expr(arg, lower_item_li, lower_map)?);
        }
        let new_default = self.split_srf_expr(default, lower_item_li, lower_map)?;
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(
          ExprNode::Case {
            when_li: new_when_li,
            default: new_default,
          },
          ty,
        )?
      }
      ExprNode::Coalesce(range) => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(range.start as usize..range.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        for arg in arg_li {
          new_arg_li.push(self.split_srf_expr(arg, lower_item_li, lower_map)?);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(ExprNode::Coalesce(new_range), ty)?
      }
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      } => {
        let arg_slice = self
          .plan
          .expr_arg_li
          .get(arg_li.start as usize..arg_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_slice.len());
        for arg in arg_slice {
          new_arg_li.push(self.split_srf_expr(arg, lower_item_li, lower_map)?);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let built = self.make_expr(
          ExprNode::FuncCall {
            id: func_id,
            arg_li: new_range,
          },
          ty,
        )?;
        if let Some(name) = self.plan.func_name(id).map(str::to_owned) {
          self.plan.set_func_name(built, &name)?;
        }
        built
      }
      _ => id,
    };
    let rk = self.expr_record_key(id);
    if rk != 0 {
      self.set_expr_record(new_id, rk);
    }
    Ok(new_id)
  }
}
