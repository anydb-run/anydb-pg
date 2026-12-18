//! The `SELECT` core: `FROM`, `WHERE`, grouping, windows and output ordering.

use anydb_expr::ExprNode;
use anydb_pg_parser::{AstArena, Distinct, ExprAstId, Node, NodeList, SelectCore};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{AggregateNode, ExprTy, PlanNode, SortKey, WindowNode},
};

use super::{Binder, BodyOut, Scope, TargetCtx};

impl<C: CatalogView> Binder<'_, C> {
  #[inline(never)]
  pub(super) fn bind_select_core(
    &mut self,
    arena: &AstArena<'_>,
    core: &SelectCore,
    order_li: NodeList,
  ) -> Result<BodyOut> {
    if core.into.is_some() {
      return Err(Error::Unsupported("SELECT INTO"));
    }
    let outer_before = self.uses_outer;
    self.query_level = self.query_level.saturating_add(1);
    let from = self.bind_from_li(arena, core.from_li)?;
    let from_col_len = u32::try_from(from.col_li.len()).unwrap_or(u32::MAX);
    let mut plan = from.plan;
    let from_outer = from.uses_outer;
    self.uses_outer = false;
    self.push_scope(Scope {
      col_li: from.col_li,
      relation_li: from.relation_li,
      query_level: self.query_level,
    });
    self.window_def_level_li.push(core.window_li);
    if let Some(expr) = core.where_clause {
      let pred = self.bind_expr(arena, expr)?;
      let pred = self.coerce_bool(pred)?;
      plan = self.lateral_filter_build(plan, pred, from_col_len)?;
    }
    self.push_agg_scope();
    self.push_window_scope();
    let (item_li, col_li, target_expr_li, target_name_li) =
      self.bind_target_li(arena, core.target_li)?;
    let target_agg_li = self.pop_agg_scope();
    let target_window_li = self.pop_window_scope();
    let visible_count = item_li.len();
    let (mut group_expr_li, mut group_col_li, grouping_set_li) = self.bind_group_li(
      arena,
      core.group_li,
      core.group_distinct,
      &target_expr_li,
      &target_name_li,
    )?;
    let dep_col_li = if grouping_set_li.is_empty() && !group_col_li.is_empty() {
      self.func_dep_col_li(&group_col_li)
    } else {
      Vec::new()
    };
    let valid_group_col_li = if dep_col_li.is_empty() {
      group_col_li.clone()
    } else {
      let mut merged = group_col_li.clone();
      merged.extend_from_slice(&dep_col_li);
      merged
    };
    self.push_agg_scope();
    self.push_window_scope();
    let having = match core.having {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let qualify = match core.qualify {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let grouped = !target_agg_li.is_empty()
      || self
        .agg_scope_li
        .last()
        .is_some_and(|level| !level.is_empty())
      || !group_expr_li.is_empty();
    let mut hidden_item_li = Vec::new();
    let mut distinct_expr_li = Vec::new();
    let mut sort_key_li = Vec::new();
    {
      let mut ctx = TargetCtx {
        target_expr_li: &target_expr_li,
        target_name_li: &target_name_li,
        col_li: &col_li,
        visible_count,
        hidden_item_li: &mut hidden_item_li,
        distinct: matches!(core.distinct, Distinct::Distinct),
      };
      if let Distinct::On(expr_li) = core.distinct {
        for &expr_id in arena.list_slice(expr_li) {
          if !matches!(arena.node(expr_id), Node::Expr(_)) {
            continue;
          }
          let (output, bound) = self.bind_distinct_expr(arena, ExprAstId(expr_id.0), &mut ctx)?;
          if grouped {
            self.validate_group(bound, &group_expr_li, &valid_group_col_li)?;
          }
          distinct_expr_li.push(output);
        }
      }
      for &node_id in arena.list_slice(order_li) {
        let Node::OrderBy(item) = arena.node(node_id) else {
          continue;
        };
        let (output, bound) = self.bind_order_expr(arena, item, &mut ctx)?;
        if grouped {
          self.validate_group(bound, &group_expr_li, &valid_group_col_li)?;
        }
        sort_key_li.push(SortKey {
          expr: output,
          dir: item.dir,
          null_order: item.null_order,
        });
      }
    }
    let mut agg_index_li = target_agg_li;
    agg_index_li.extend(self.pop_agg_scope());
    let mut window_index_li = target_window_li;
    window_index_li.extend(self.pop_window_scope());
    let has_agg = !agg_index_li.is_empty();
    let agg_col_cnt = agg_index_li.len();
    if has_agg || !group_expr_li.is_empty() {
      for expr in &target_expr_li {
        self.validate_group(*expr, &group_expr_li, &valid_group_col_li)?;
      }
      if let Some(having) = having {
        self.validate_group(having, &group_expr_li, &valid_group_col_li)?;
      }
    }
    let mut item_li = item_li;
    let is_grouped = has_agg || !group_expr_li.is_empty();
    if is_grouped && !dep_col_li.is_empty() {
      let mut needed_dep_li = Vec::new();
      for &expr in &target_expr_li {
        self.collect_dep_col_li_in_expr(expr, &dep_col_li, &mut needed_dep_li);
      }
      for item in &hidden_item_li {
        self.collect_dep_col_li_in_expr(item.expr, &dep_col_li, &mut needed_dep_li);
      }
      if let Some(having) = having {
        self.collect_dep_col_li_in_expr(having, &dep_col_li, &mut needed_dep_li);
      }
      if let Some(qualify) = qualify {
        self.collect_dep_col_li_in_expr(qualify, &dep_col_li, &mut needed_dep_li);
      }
      for &win_idx in &window_index_li {
        if let Some(win) = self.plan.window_item_li.get(win_idx as usize).cloned() {
          if let Some(arg) = win.arg {
            self.collect_dep_col_li_in_expr(arg, &dep_col_li, &mut needed_dep_li);
          }
          for idx in win.partition_li.start..win.partition_li.end {
            if let Some(&expr) = self.plan.expr_ref_li.get(idx as usize) {
              self.collect_dep_col_li_in_expr(expr, &dep_col_li, &mut needed_dep_li);
            }
          }
          for idx in win.order_li.start..win.order_li.end {
            if let Some(key) = self.plan.sort_key_li.get(idx as usize) {
              self.collect_dep_col_li_in_expr(key.expr, &dep_col_li, &mut needed_dep_li);
            }
          }
        }
      }
      needed_dep_li.sort_unstable();
      for slot in needed_dep_li {
        if group_col_li.contains(&slot) {
          continue;
        }
        if let Some(col) = self
          .scope_li
          .last()
          .and_then(|scope| scope.col_li.get(slot as usize))
        {
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          group_expr_li.push(expr);
          group_col_li.push(slot);
        }
      }
    }
    let qualify = if is_grouped {
      qualify
        .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li, &agg_index_li))
        .transpose()?
    } else {
      qualify
    };
    if is_grouped {
      let rewritten_having = having
        .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li, &agg_index_li))
        .transpose()?;
      let group_start = self.plan.mark_expr_ref();
      for expr in &group_expr_li {
        self.plan.push_expr_ref(*expr)?;
      }
      let group_li = self.plan.range_tail(group_start)?;
      let agg_start = self.plan.mark_agg_ref();
      for &index in &agg_index_li {
        self.plan.push_agg_ref(index)?;
      }
      let agg_li = self.plan.agg_range_tail(agg_start)?;
      plan = self.make_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: plan,
        group_li,
        agg_li,
        having: rewritten_having,
        grouping_set_li,
      })))?;
      for item in &mut item_li {
        item.expr = self.rewrite_post_agg_expr(item.expr, &group_expr_li, &agg_index_li)?;
      }
      for item in &mut hidden_item_li {
        item.expr = self.rewrite_post_agg_expr(item.expr, &group_expr_li, &agg_index_li)?;
      }
    } else if let Some(having) = having {
      plan = self.make_node(PlanNode::Filter {
        input: plan,
        pred: having,
      })?;
    }
    if !window_index_li.is_empty() || qualify.is_some() {
      if is_grouped {
        for &win_idx in &window_index_li {
          let Some(item) = self.plan.window_item_li.get(win_idx as usize).cloned() else {
            continue;
          };
          let new_arg = item
            .arg
            .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li, &agg_index_li))
            .transpose()?;
          let part_slice = self
            .plan
            .expr_ref_li
            .get(item.partition_li.start as usize..item.partition_li.end as usize)
            .unwrap_or(&[])
            .to_vec();
          let part_start = self.plan.mark_expr_ref();
          for expr in part_slice {
            let rewritten = self.rewrite_post_agg_expr(expr, &group_expr_li, &agg_index_li)?;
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
            key.expr = self.rewrite_post_agg_expr(key.expr, &group_expr_li, &agg_index_li)?;
            self.plan.push_sort_key(key)?;
          }
          let new_order_li = self.plan.sort_range_tail(order_start)?;
          if let Some(slot) = self.plan.window_item_li.get_mut(win_idx as usize) {
            slot.arg = new_arg;
            slot.partition_li = new_part_li;
            slot.order_li = new_order_li;
          }
        }
      }
      // An aggregate between `FROM` and the window replaces the row with its
      // grouping columns followed by the aggregate results.
      let base_ty_li = if is_grouped {
        self.agg_window_input_ty(&group_expr_li, &agg_index_li)
      } else {
        let col_li = self
          .scope_li
          .last()
          .map(|scope| scope.col_li.as_slice())
          .unwrap_or(&[]);
        self.window_input_ty_from(col_li)
      };
      let (window_plan, extra_cnt) = self.window_key_project(plan, base_ty_li, &window_index_li)?;
      plan = window_plan;
      let window_start = self.plan.mark_window_ref();
      for &index in &window_index_li {
        self.plan.push_window_ref(index)?;
      }
      let window_li = self.plan.window_range_tail(window_start)?;
      let window_input_col_len = if is_grouped {
        u32::try_from(group_expr_li.len().saturating_add(agg_col_cnt)).unwrap_or(u32::MAX)
      } else {
        from_col_len
      }
      .saturating_add(extra_cnt);
      plan = self.make_node(PlanNode::Window(WindowNode {
        input: plan,
        window_li,
        input_col_len: window_input_col_len,
        qualify,
      }))?;
    }
    plan = self.build_srf_aware_project(plan, item_li, hidden_item_li)?;
    if matches!(core.distinct, Distinct::Distinct | Distinct::On(_)) {
      let on_start = self.plan.mark_expr_ref();
      for expr in &distinct_expr_li {
        self.plan.push_expr_ref(*expr)?;
      }
      let on_li = self.plan.range_tail(on_start)?;
      plan = self.make_node(PlanNode::Distinct { input: plan, on_li })?;
    }
    if !sort_key_li.is_empty() {
      let key_start = self.plan.mark_sort_key();
      for key in sort_key_li {
        self.plan.push_sort_key(key)?;
      }
      let key_li = self.plan.sort_range_tail(key_start)?;
      plan = self.make_node(PlanNode::Sort {
        input: plan,
        key_li,
      })?;
    }
    let uses_outer = self.uses_outer;
    self.window_def_level_li.pop();
    self.pop_scope()?;
    self.query_level = self.query_level.saturating_sub(1);
    self.uses_outer = outer_before || uses_outer || from_outer;
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: from_outer || uses_outer,
    })
  }
}
