//! `INSERT` binding and insert-value coercion.

use core::slice;

use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_catalog::GeneratedKind;
use anydb_expr::{CastContext, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, InsertSource, InsertStmt, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, TableSnapshot},
  ir::{
    BoundValue, ConflictAction, ExprTy, InsertNode, PlanId, PlanNode, ProjectItem, Slot,
    SystemColumn,
  },
  shared::{column_id_by_name, push_table_source},
};
use anydb_sql_ir::PolicyCommand;

use super::{Binder, OutCol, ReturningScope, column_name_text};

impl<'c, C: CatalogView> Binder<'c, C> {
  pub(super) fn insert_target_col_li(
    &self,
    arena: &AstArena<'_>,
    insert: &InsertStmt<'_>,
    table: &TableSnapshot,
  ) -> Result<Vec<ColId>> {
    if insert.column_li.is_empty() {
      return Ok(
        table
          .active_col_li()
          .filter(|col| col.attgenerated == GeneratedKind::None)
          .map(|col| col.col_id)
          .collect(),
      );
    }
    let mut col_li = Vec::new();
    for name in column_name_text(arena, insert.column_li) {
      col_li.push(column_id_by_name(table, name, true)?);
    }
    Ok(col_li)
  }

  pub(super) fn bind_value_row_source(
    &mut self,
    arena: &AstArena<'_>,
    row_li: NodeList,
    table: &TableSnapshot,
    target_col_li: &[ColId],
  ) -> Result<()> {
    for &row_id in arena.list_slice(row_li) {
      let element_slice = match arena.node(row_id) {
        Node::Expr(Expr::Row { element_li, .. }) => arena.list_slice(*element_li),
        Node::Expr(_) => slice::from_ref(&row_id),
        _ => continue,
      };
      if element_slice.len() != target_col_li.len() {
        return Err(Error::ColumnCount {
          expected: target_col_li.len(),
          found: element_slice.len(),
        });
      }
      for (&element, &col_id) in element_slice.iter().zip(target_col_li.iter()) {
        let col = table
          .col_by_id(col_id)
          .ok_or(Error::Internal("target column vanished"))?;
        let value = match arena.node(element) {
          Node::Expr(Expr::Default { .. }) => {
            if let Some(default) = col.default_val.as_ref() {
              let raw = self.bind_default_datum(default, col.pg_type)?;
              self.cast_dml_col_value(raw, col)?
            } else {
              self.make_expr(
                ExprNode::Null,
                ExprTy {
                  sql_type: col.pg_type,
                  nullable: true,
                },
              )?
            }
          }
          Node::Expr(_) => {
            let value = self.bind_expr(arena, ExprAstId(element.0))?;
            self.cast_dml_col_value(value, col)?
          }
          _ => return Err(Error::InvalidParameter("unsupported DEFAULT value")),
        };
        self.plan.push_expr_ref(value)?;
      }
    }
    Ok(())
  }

  pub(super) fn bind_default_datum(
    &mut self,
    datum: &OwnedDatum,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    let ty = ExprTy {
      sql_type,
      nullable: datum.is_null(),
    };
    let node = match datum {
      OwnedDatum::Null => ExprNode::Null,
      OwnedDatum::Bool(v) => ExprNode::Bool(*v),
      OwnedDatum::Int1(v) => ExprNode::Int1(*v),
      OwnedDatum::Uint1(v) => ExprNode::Uint1(*v),
      OwnedDatum::Int2(v) => ExprNode::Int2(*v),
      OwnedDatum::Uint2(v) => ExprNode::Uint2(*v),
      OwnedDatum::Int4(v) => ExprNode::Int4(*v),
      OwnedDatum::Uint4(v) => ExprNode::Uint4(*v),
      OwnedDatum::Int8(v) => ExprNode::Int8(*v),
      OwnedDatum::Uint8(v) => ExprNode::Uint8(*v),
      OwnedDatum::Int128(v) => ExprNode::Int128(*v),
      OwnedDatum::Uint128(v) => ExprNode::Uint128(*v),
      OwnedDatum::Float4(v) => ExprNode::Float4(*v),
      OwnedDatum::Float8(v) => ExprNode::Float8(*v),
      OwnedDatum::Uuid(v) => ExprNode::Uuid(*v.as_bytes()),
      _ => return self.datum_param_expr(datum.clone(), sql_type),
    };
    self.make_expr(node, ty)
  }

  pub(super) fn datum_param_expr(
    &mut self,
    datum: OwnedDatum,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    let val = match &datum {
      OwnedDatum::Text(text) => BoundValue::Text(text.as_str().to_owned()),
      OwnedDatum::Bytea(raw) => BoundValue::Bytea(raw.as_slice().to_vec()),
      OwnedDatum::Numeric(num) => BoundValue::Numeric(num.to_string()),
      other => BoundValue::Text(format!("{other:?}")),
    };
    let id = self.plan.push_slot(Slot::Literal(val))?;
    self.make_expr(
      ExprNode::Param(id),
      ExprTy {
        sql_type,
        nullable: false,
      },
    )
  }

  pub(super) fn cast_insert_source(
    &mut self,
    plan: PlanId,
    col_li: &[OutCol],
    table: &TableSnapshot,
    target_col_li: &[ColId],
  ) -> Result<PlanId> {
    let start = self.plan.mark_project_item();
    for (index, (col, &target_id)) in col_li.iter().zip(target_col_li.iter()).enumerate() {
      let target_col = table
        .col_by_id(target_id)
        .ok_or(Error::Internal("target column vanished"))?;
      let target = target_col.pg_type;
      let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
      let expr =
        if col.sql_type == SqlType::Unknown && self.constrain_source_param(plan, index, target) {
          self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: target,
              nullable: col.nullable,
            },
          )?
        } else if col.sql_type == SqlType::Text && target != SqlType::AnyArray {
          let mut source_li = Vec::new();
          self.collect_source_item(plan, index, &mut source_li);
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          if !source_li.is_empty() && source_li.iter().all(|&id| self.is_text_literal_or_null(id)) {
            let expr = self.cast_expr_mod(expr, target, target_col.typmod, CastContext::Explicit)?;
            self.trim_stored_bpchar(expr, target)?
          } else {
            self.cast_dml_col_value(expr, target_col)?
          }
        } else {
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          self.cast_dml_col_value(expr, target_col)?
        };
      self.plan.push_project_item(ProjectItem {
        expr,
        name_id: col.name_id,
      })?;
    }
    let item_li = self.plan.project_range_tail(start)?;
    self.make_node(PlanNode::Project {
      input: plan,
      item_li,
    })
  }

  pub(super) fn constrain_source_param(
    &mut self,
    plan: PlanId,
    index: usize,
    target: SqlType,
  ) -> bool {
    let mut source_li = Vec::new();
    self.collect_source_item(plan, index, &mut source_li);
    let mut constrained = false;
    for source in source_li {
      let Some(ExprNode::Param(slot)) = self.plan.expr_node_li.get(source.index()).cloned() else {
        continue;
      };
      let Some(Slot::Param(param)) = self.plan.slot_li.get(slot as usize).cloned() else {
        continue;
      };
      self.constrain_param(param, target);
      if let Some(ty) = self.plan.expr_ty_li.get_mut(source.index()) {
        ty.sql_type = target;
      }
      constrained = true;
    }
    constrained
  }

  pub(super) fn collect_source_item(&self, plan: PlanId, index: usize, out: &mut Vec<ExprId>) {
    let Some(node) = self.plan.node_li.get(plan.index()) else {
      return;
    };
    match node {
      PlanNode::Project { item_li, .. } => {
        let Some(offset) = u32::try_from(index).ok() else {
          return;
        };
        let Some(item) = item_li.start.checked_add(offset) else {
          return;
        };
        if item < item_li.end
          && let Some(project) = self.plan.project_item_li.get(item as usize)
        {
          out.push(project.expr);
        }
      }
      PlanNode::Values(value_node) => {
        let col_len = value_node.col_len as usize;
        if col_len == 0 || index >= col_len {
          return;
        }
        let start = value_node.item_li.start as usize;
        let end = value_node.item_li.end as usize;
        let mut row_start = start;
        while row_start.saturating_add(index) < end {
          if let Some(&expr) = self.plan.expr_ref_li.get(row_start + index) {
            out.push(expr);
          }
          row_start = row_start.saturating_add(col_len);
        }
      }
      PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. } => self.collect_source_item(*input, index, out),
      PlanNode::SetOp { left, right, .. } => {
        self.collect_source_item(*left, index, out);
        self.collect_source_item(*right, index, out);
      }
      _ => {}
    }
  }

  #[inline(never)]
  pub(crate) fn bind_insert(
    &mut self,
    arena: &AstArena<'_>,
    insert: &InsertStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, insert.with.as_ref())?;
    let table = self.resolve_dml_table(arena, insert.relation)?;
    let alias = insert
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_col_li = self.insert_target_col_li(arena, insert, table)?;
    let target_bound_li = Self::table_col_li(table);
    push_table_source(&mut self.plan, table)?;
    let mut source_plan = None;
    let mut row_len = u32::try_from(target_col_li.len()).unwrap_or(u32::MAX);
    let source_start = self.plan.mark_expr_ref();
    match &insert.source {
      InsertSource::Values(row_li) => {
        self.bind_value_row_source(arena, *row_li, table, &target_col_li)?;
      }
      InsertSource::Query(stmt_id) => {
        let out = self.bind_query_stmt_keep_unknown(arena, *stmt_id)?;
        if out.col_li.len() != target_col_li.len() {
          return Err(Error::ColumnCount {
            expected: target_col_li.len(),
            found: out.col_li.len(),
          });
        }
        row_len = u32::try_from(out.col_li.len()).unwrap_or(u32::MAX);
        source_plan =
          Some(self.cast_insert_source(out.plan, &out.col_li, table, &target_col_li)?);
      }
      InsertSource::DefaultValues => {
        row_len = 0;
      }
    }
    let source_li = self.plan.range_tail(source_start)?;
    let mut check = self.rls_check_pred(table, &target_bound_li, PolicyCommand::Insert)?;
    // RETURNING exposes the inserted row through the SELECT policy as well.
    if !insert.returning_li.is_empty() {
      let rls_select = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
      check = self.combine_and(check, rls_select)?;
    }
    let fk_li = self.collect_fk_scan(table)?;
    let mut target_relation = Self::target_relation(table, &alias);
    target_relation.col_len =
      u32::try_from(target_bound_li.len().saturating_add(6)).unwrap_or(u32::MAX);
    let relation_li = vec![target_relation];
    let deny_excluded = insert.on_conflict.is_some()
      && !relation_li.iter().any(|relation| {
        relation.alias.eq_ignore_ascii_case("excluded")
          || relation
            .table_name
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case("excluded"))
      });
    let returning = self.bind_returning(
      arena,
      insert.returning_li,
      ReturningScope {
        col_li: &target_bound_li,
        relation_li,
        target_len: target_bound_li.len(),
        sys_col_li: &SystemColumn::ALL,
        deny_excluded,
      },
      insert.returning.as_ref(),
      // PostgreSQL 18 exposes `OLD`/`NEW` in the RETURNING clause of an
      // upsert; plain inserts keep the older restriction.
      insert.on_conflict.is_some(),
    )?;
    let supplied_col_li: &[ColId] = if matches!(&insert.source, InsertSource::DefaultValues) {
      &[]
    } else {
      &target_col_li
    };
    let (on_conflict, deferred_auto_id_li) = self.bind_on_conflict(
      arena,
      insert.on_conflict.as_ref(),
      table,
      &alias,
      supplied_col_li,
    )?;
    // PostgreSQL 19 only allows `ON CONFLICT ... DO SELECT` when the command
    // returns the conflicting rows.
    if on_conflict
      .as_ref()
      .is_some_and(|plan| matches!(plan.action, ConflictAction::Select { .. }))
      && returning.range.start == returning.range.end
    {
      return Err(Error::OnConflictSelectWithoutReturning);
    }
    let col_start = self.plan.mark_col_ref();
    for col_id in &target_col_li {
      self.plan.push_col_ref(*col_id)?;
    }
    let target_col_range = self.plan.col_range_tail(col_start)?;
    let plan = self.make_node(PlanNode::Insert(Box::new(InsertNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      col_li: target_col_range,
      source_plan,
      source_li,
      row_len,
      check,
      returning_li: returning.range,
      returning_into_li: Vec::new(),
      returning_old_new: returning.old_new,
      deferred_auto_id_li,
      on_conflict,
      sys_col_li: SystemColumn::ALL.to_vec(),
      fk_li,
    })))?;
    if pushed {
      self.finish_cte_level();
    }
    Ok((plan, returning.col_li))
  }
}
