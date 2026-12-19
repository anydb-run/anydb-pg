//! `UPDATE` and `DELETE` binding.

use anydb_pg_parser::{AstArena, DeleteStmt, Node, UpdateStmt};
use anydb_plan::{
  Result,
  catalog::CatalogView,
  ir::{DeleteNode, PlanId, PlanNode, SystemColumn, UpdateNode},
  shared::push_table_source,
};
use anydb_sql_ir::PolicyCommand;

use super::{Binder, OutCol, ReturningScope, Scope};

impl<'c, C: CatalogView> Binder<'c, C> {
  #[inline(never)]
  pub(crate) fn bind_update(
    &mut self,
    arena: &AstArena<'_>,
    update: &UpdateStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, update.with.as_ref())?;
    let table = self.resolve_dml_table(arena, update.relation)?;
    let alias = update
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let from = if update.from_li.is_empty() {
      None
    } else {
      Some(self.bind_from_li(arena, update.from_li)?)
    };
    let target_relation = Self::target_relation(table, &alias);
    let (col_li, relation_li, from_plan_li) =
      Self::combine_scope(target_bound_li.clone(), target_relation, from);
    push_table_source(&mut self.plan, table)?;
    let from_start = self.plan.mark_plan_ref();
    for plan in from_plan_li {
      self.plan.push_plan_ref(plan)?;
    }
    let from_plan_li = self.plan.plan_range_tail(from_start)?;
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let user_filter = match update.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    // Row-security predicates stay on the left so the security barrier
    // short-circuits before any user predicate observes a protected row.
    let rls_update = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Update)?;
    // UPDATE reads every candidate row, so the SELECT policy also applies.
    let rls_select = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
    let rls_filter = self.combine_and(rls_update, rls_select)?;
    let filter = self.combine_and(rls_filter, user_filter)?;
    let start = self.plan.mark_assignment();
    for &node_id in arena.list_slice(update.set_li) {
      let Node::Assign(assign) = arena.node(node_id) else {
        continue;
      };
      self.bind_assignment(arena, assign, table)?;
    }
    let assignment_li = self.plan.assignment_range_tail(start)?;
    let mut check = self.rls_check_pred(table, &target_bound_li, PolicyCommand::Update)?;
    if !update.returning_li.is_empty() {
      let rls_select = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
      check = self.combine_and(check, rls_select)?;
    }
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let returning = self.bind_returning(
      arena,
      update.returning_li,
      ReturningScope {
        col_li: &col_li,
        relation_li,
        target_len: target_bound_li.len(),
        sys_col_li: &SystemColumn::ALL,
        deny_excluded: false,
      },
      update.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Update(Box::new(UpdateNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      assignment_li,
      from_plan_li,
      filter,
      check,
      returning_li: returning.range,
      returning_into_li: Vec::new(),
      returning_old_new: returning.old_new,
      sys_col_li: SystemColumn::ALL.to_vec(),
      fk_li,
    })))?;
    if pushed {
      self.finish_cte_level();
    }
    Ok((plan, returning.col_li))
  }

  #[inline(never)]
  pub(crate) fn bind_delete(
    &mut self,
    arena: &AstArena<'_>,
    delete: &DeleteStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, delete.with.as_ref())?;
    let table = self.resolve_dml_table(arena, delete.relation)?;
    let alias = delete
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let using = if delete.using_li.is_empty() {
      None
    } else {
      Some(self.bind_from_li(arena, delete.using_li)?)
    };
    let target_relation = Self::target_relation(table, &alias);
    let (col_li, relation_li, using_plan_li) =
      Self::combine_scope(target_bound_li.clone(), target_relation, using);
    push_table_source(&mut self.plan, table)?;
    let using_start = self.plan.mark_plan_ref();
    for plan in using_plan_li {
      self.plan.push_plan_ref(plan)?;
    }
    let using_plan_li = self.plan.plan_range_tail(using_start)?;
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let user_filter = match delete.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    // Row-security predicates stay on the left so the security barrier
    // short-circuits before any user predicate observes a protected row.
    let rls_delete = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Delete)?;
    // DELETE reads every candidate row, so the SELECT policy also applies.
    let rls_select = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
    let rls_filter = self.combine_and(rls_delete, rls_select)?;
    let filter = self.combine_and(rls_filter, user_filter)?;
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let returning = self.bind_returning(
      arena,
      delete.returning_li,
      ReturningScope {
        col_li: &col_li,
        relation_li,
        target_len: target_bound_li.len(),
        sys_col_li: &SystemColumn::ALL,
        deny_excluded: false,
      },
      delete.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Delete(Box::new(DeleteNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      using_plan_li,
      filter,
      returning_li: returning.range,
      returning_into_li: Vec::new(),
      returning_old_new: returning.old_new,
      sys_col_li: SystemColumn::ALL.to_vec(),
      fk_li,
    })))?;
    if pushed {
      self.finish_cte_level();
    }
    Ok((plan, returning.col_li))
  }
}
