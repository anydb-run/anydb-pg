//! `MERGE` binding.

use anydb_pg_parser::{AstArena, ExprAstId, MergeAction, MergeSource, MergeStmt, Node};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{MergeActionPlan, MergeNode, MergeWhenPlan, PlanId, PlanNode, SystemColumn},
  shared::{column_id_by_name, push_table_source},
};
use anydb_sql_ir::PolicyCommand;

use super::{Binder, OutCol, RelationBinding, ReturningScope, Scope, column_name_text};

impl<'c, C: CatalogView> Binder<'c, C> {
  #[inline(never)]
  pub(crate) fn bind_merge(
    &mut self,
    arena: &AstArena<'_>,
    merge: &MergeStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, merge.with.as_ref())?;
    let table = self.resolve_dml_table(arena, merge.target)?;
    let alias = merge
      .target_alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let mut source = match &merge.source {
      MergeSource::Relation(name_li) => self.bind_relation(arena, *name_li)?,
      MergeSource::Item(node_id) => self.bind_from_node(arena, *node_id, None)?,
      MergeSource::Query(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        let col_li = self.out_to_bound(&out.col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        super::FromOut {
          plan: out.plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from("source"),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: out.uses_outer,
        }
      }
    };
    self.apply_alias_with(&mut source, merge.source_alias.as_ref(), arena)?;
    let source_plan = source.plan;
    let (col_li, relation_li, _) = Self::combine_scope(
      target_bound_li.clone(),
      Self::target_relation(table, &alias),
      Some(source),
    );
    push_table_source(&mut self.plan, table)?;
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let on = self.bind_expr(arena, merge.on)?;
    let on = self.coerce_bool(on)?;
    // Scan-level RLS visibility for MERGE target rows follows `SELECT` policies;
    // branch-specific `UPDATE`/`DELETE` `USING` checks live on each `MergeWhenPlan`.
    let select_using = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
    let using_filter = select_using;
    let start = self.plan.mark_merge_when();
    for &when_id in arena.list_slice(merge.when_li) {
      let Node::MergeWhen(when) = arena.node(when_id) else {
        continue;
      };
      let condition = match when.condition {
        Some(expr) => {
          let pred = self.bind_expr(arena, expr)?;
          Some(self.coerce_bool(pred)?)
        }
        None => None,
      };
      let action = match &when.action {
        MergeAction::DoNothing => MergeActionPlan::Nothing,
        MergeAction::Delete => MergeActionPlan::Delete,
        MergeAction::Update(set_li) => {
          let assignment_start = self.plan.mark_assignment();
          for &node_id in arena.list_slice(*set_li) {
            let Node::Assign(assign) = arena.node(node_id) else {
              continue;
            };
            self.bind_assignment(arena, assign, table)?;
          }
          MergeActionPlan::Update {
            assignment_li: self.plan.assignment_range_tail(assignment_start)?,
          }
        }
        MergeAction::Insert {
          column_li,
          value_li,
          default_values,
        } => {
          let target_col_li = if column_li.is_empty() {
            table.active_col_li().map(|col| col.col_id).collect()
          } else {
            let mut col_li = Vec::new();
            for name in column_name_text(arena, *column_li) {
              col_li.push(column_id_by_name(table, name, true)?);
            }
            col_li
          };
          let col_start = self.plan.mark_col_ref();
          for col_id in &target_col_li {
            self.plan.push_col_ref(*col_id)?;
          }
          let col_range = self.plan.col_range_tail(col_start)?;
          let value_start = self.plan.mark_expr_ref();
          if !default_values {
            let expr_id_li: Vec<ExprAstId> = arena
              .list_slice(*value_li)
              .iter()
              .filter(|id| matches!(arena.node(**id), Node::Expr(_)))
              .map(|id| ExprAstId(id.0))
              .collect();
            if expr_id_li.len() != target_col_li.len() {
              return Err(Error::ColumnCount {
                expected: target_col_li.len(),
                found: expr_id_li.len(),
              });
            }
            for (&value_id, &col_id) in expr_id_li.iter().zip(target_col_li.iter()) {
              let col = table
                .col_by_id(col_id)
                .ok_or(Error::Internal("MERGE target column vanished"))?;
              let value = self.bind_expr(arena, value_id)?;
              let value = self.cast_dml_col_value(value, col)?;
              self.plan.push_expr_ref(value)?;
            }
          }
          let value_range = self.plan.range_tail(value_start)?;
          MergeActionPlan::Insert {
            col_li: col_range,
            value_li: value_range,
          }
        }
      };
      let using_filter = match &when.action {
        MergeAction::Update(_) => {
          self.rls_using_pred(table, &target_bound_li, PolicyCommand::Update)?
        }
        MergeAction::Delete => {
          self.rls_using_pred(table, &target_bound_li, PolicyCommand::Delete)?
        }
        MergeAction::Insert { .. } | MergeAction::DoNothing => None,
      };
      let mut check = match &when.action {
        MergeAction::Update(_) => {
          self.rls_check_pred(table, &target_bound_li, PolicyCommand::Update)?
        }
        MergeAction::Insert { .. } => {
          self.rls_check_pred(table, &target_bound_li, PolicyCommand::Insert)?
        }
        MergeAction::Delete | MergeAction::DoNothing => None,
      };
      // RETURNING must not expose a new row that the SELECT policy hides.
      if !merge.returning_li.is_empty()
        && matches!(
          &when.action,
          MergeAction::Update(_) | MergeAction::Insert { .. }
        )
      {
        check = self.combine_and(check, select_using)?;
      }
      self.plan.push_merge_when(MergeWhenPlan {
        matched: when.matched,
        condition,
        using_filter,
        check,
        action,
      })?;
    }
    let when_li = self.plan.merge_range_tail(start)?;
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let mut returning_relation = Self::target_relation(table, &alias);
    returning_relation.col_len =
      u32::try_from(target_bound_li.len().saturating_add(6)).unwrap_or(u32::MAX);
    let returning = self.bind_returning(
      arena,
      merge.returning_li,
      ReturningScope {
        col_li: &target_bound_li,
        relation_li: vec![returning_relation],
        target_len: target_bound_li.len(),
        sys_col_li: &SystemColumn::ALL,
        deny_excluded: false,
      },
      merge.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Merge(Box::new(MergeNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      source: source_plan,
      on,
      using_filter,
      when_li,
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
