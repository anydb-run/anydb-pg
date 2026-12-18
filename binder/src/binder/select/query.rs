//! CTEs, recursive CTEs and set operations.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_pg_parser::{
  AstArena, Cte, Node, NodeId, NodeList, SetExpr, SetOp as AstSetOp, Stmt, StmtId, WithClause,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{CtePlan, ExprTy, PlanId, PlanNode, ProjectItem},
};
use anydb_sql_ir::SetOpKind;

use super::{Binder, BodyOut, CteBinding, OutCol, QueryOut, name_text};
use crate::binder::sys_func::PgSysFunc;

impl<C: CatalogView> Binder<'_, C> {
  pub(crate) fn bind_with_clause(
    &mut self,
    arena: &AstArena<'_>,
    with: Option<&WithClause>,
  ) -> Result<bool> {
    let Some(with) = with else {
      return Ok(false);
    };
    self.cte_level_li.push(Vec::new());
    for &cte_id in arena.list_slice(with.cte_li) {
      let Node::Cte(cte) = arena.node(cte_id) else {
        continue;
      };
      self.bind_cte(arena, cte, with.recursive)?;
    }
    Ok(true)
  }

  pub(super) fn bind_cte(
    &mut self,
    arena: &AstArena<'_>,
    cte: &Cte<'_>,
    recursive: bool,
  ) -> Result<()> {
    let name = String::from(cte.name.as_str());
    let alias_li = name_text(arena, cte.column_li);
    if recursive && is_union_body(arena, cte.query) {
      return self.bind_recursive_cte(arena, cte, &name, &alias_li);
    }
    let expr_start = self.plan.expr_node_li.len();
    let is_select = matches!(arena.stmt(cte.query), Stmt::Select(_));
    let out = match arena.stmt(cte.query) {
      Stmt::Select(_) => self.bind_query_stmt(arena, cte.query)?,
      Stmt::Insert(insert) => {
        let (plan, col_li) = self.bind_insert(arena, insert)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Update(update) => {
        let (plan, col_li) = self.bind_update(arena, update)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Delete(delete) => {
        let (plan, col_li) = self.bind_delete(arena, delete)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Merge(merge) => {
        let (plan, col_li) = self.bind_merge(arena, merge)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      _ => return Err(Error::Unsupported("CTE statement")),
    };
    if !is_select {
      let ty_li = out.col_li.iter().map(|col| col.sql_type).collect();
      self.plan.dml_cte_li.push((out.plan, ty_li));
    }
    let mut col_li = out.col_li;
    if !alias_li.is_empty() {
      if alias_li.len() != col_li.len() {
        return Err(Error::ColumnCount {
          expected: alias_li.len(),
          found: col_li.len(),
        });
      }
      for (col, alias) in col_li.iter_mut().zip(alias_li.iter()) {
        col.name_id = self.make_name(alias)?;
      }
    }
    let volatile = is_select && self.cte_expr_volatile(expr_start);
    let cte_index = if is_select {
      let out_ty = col_li.iter().map(|col| col.sql_type).collect();
      let materialized = cte.materialized == Some(true) || (cte.materialized.is_none() && volatile);
      Some(self.plan.push_cte_plan(CtePlan {
        body: out.plan,
        out_ty,
        materialized,
      })?)
    } else {
      None
    };
    self.push_cte(CteBinding {
      name,
      plan: out.plan,
      col_li,
      cte_index,
      ref_cnt: 0,
      hint: cte.materialized,
      volatile,
    });
    Ok(())
  }

  pub(super) fn bind_recursive_cte(
    &mut self,
    arena: &AstArena<'_>,
    cte: &Cte<'_>,
    name: &str,
    alias_li: &[&str],
  ) -> Result<()> {
    let select = match arena.stmt(cte.query) {
      Stmt::Select(select) => select,
      _ => return Err(Error::Unsupported("recursive CTE body")),
    };
    if select.with.is_some()
      || !select.order_li.is_empty()
      || select.limit.is_some()
      || select.offset.is_some()
      || select.fetch.is_some()
      || !select.locking_li.is_empty()
    {
      return Err(Error::Unsupported("recursive CTE clause"));
    }
    let Node::SetExpr(SetExpr::SetOp {
      op: AstSetOp::Union,
      all,
      left,
      right,
      ..
    }) = arena.node(select.body)
    else {
      return Err(Error::Unsupported("recursive CTE without UNION"));
    };
    let BodyOut {
      plan: left_plan,
      col_li: mut left_col_li,
      ..
    } = self.bind_set_node(arena, *left, true)?;
    if !alias_li.is_empty() {
      if alias_li.len() != left_col_li.len() {
        return Err(Error::ColumnCount {
          expected: alias_li.len(),
          found: left_col_li.len(),
        });
      }
      for (col, alias) in left_col_li.iter_mut().zip(alias_li.iter()) {
        col.name_id = self.make_name(alias)?;
      }
    }
    let cte_ref = self.make_node(PlanNode::CteRef(PlanId(u32::MAX)))?;
    self.push_cte(CteBinding {
      name: String::from(name),
      plan: cte_ref,
      col_li: left_col_li.clone(),
      cte_index: None,
      ref_cnt: 0,
      hint: None,
      volatile: false,
    });
    let BodyOut {
      plan: right_plan,
      col_li: right_col_li,
      ..
    } = self.bind_set_node(arena, *right, true)?;
    if right_col_li.len() != left_col_li.len() {
      return Err(Error::ColumnCount {
        expected: left_col_li.len(),
        found: right_col_li.len(),
      });
    }
    let target_li: Vec<SqlType> = left_col_li
      .iter()
      .zip(right_col_li.iter())
      .map(|(left, right)| {
        if left.sql_type == SqlType::Unknown {
          right.sql_type
        } else {
          left.sql_type
        }
      })
      .collect();
    let left_plan = self.cast_body_output(left_plan, &left_col_li, &target_li)?;
    let right_plan = self.cast_body_output(right_plan, &right_col_li, &target_li)?;
    for (col, sql_type) in left_col_li.iter_mut().zip(target_li.iter()) {
      col.sql_type = *sql_type;
    }
    let plan = self.make_node(PlanNode::SetOp {
      op: SetOpKind::Union,
      all: *all,
      left: left_plan,
      right: right_plan,
    })?;
    if let Some(node) = self.plan.node_li.get_mut(cte_ref.index()) {
      *node = PlanNode::CteRef(plan);
    }
    self.plan.mark_recursive_cte(plan, cte_ref);
    for (col, right_col) in left_col_li.iter_mut().zip(right_col_li.iter()) {
      col.nullable = col.nullable || right_col.nullable;
    }
    if let Some(level) = self.cte_level_li.last_mut()
      && let Some(entry) = level.iter_mut().rev().find(|entry| entry.name == name)
    {
      entry.plan = plan;
      entry.col_li = left_col_li;
    }
    Ok(())
  }

  pub(super) fn push_cte(&mut self, cte: CteBinding) {
    if let Some(level) = self.cte_level_li.last_mut() {
      level.push(cte);
    }
  }

  /// Finalizes the innermost CTE level and pops it.
  pub(crate) fn finish_cte_level(&mut self) {
    let Some(level) = self.cte_level_li.pop() else {
      return;
    };
    for cte in level {
      let Some(index) = cte.cte_index else {
        continue;
      };
      let Some(entry) = self.plan.cte_li.get_mut(index as usize) else {
        continue;
      };
      entry.materialized = match cte.hint {
        Some(hint) => hint,
        None => cte.ref_cnt > 1 || cte.volatile,
      };
    }
  }

  /// Whether any expression appended since `start` may observe or change state.
  fn cte_expr_volatile(&self, start: usize) -> bool {
    let Some(node_li) = self.plan.expr_node_li.get(start..) else {
      return false;
    };
    node_li.iter().enumerate().any(|(offset, node)| {
      let ExprNode::FuncCall { id, .. } = node else {
        return false;
      };
      if id.is_volatile() {
        return true;
      }
      if *id != FuncId::ExtFunc {
        return false;
      }
      let index = start.saturating_add(offset);
      u32::try_from(index)
        .ok()
        .map(ExprId)
        .and_then(|expr| self.plan.func_name(expr))
        .is_some_and(is_volatile_sys_func)
    })
  }

  #[inline(never)]
  pub(super) fn bind_set_node(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    default_unknown: bool,
  ) -> Result<BodyOut> {
    self.check_stack()?;
    match arena.node(node_id) {
      Node::SetExpr(SetExpr::Select(core)) => self.bind_select_core(arena, core, NodeList::EMPTY),
      Node::SetExpr(SetExpr::SetOp {
        op,
        all,
        left,
        right,
        ..
      }) => self.bind_set_op(arena, *op, *all, (*left, *right), default_unknown),
      Node::SetExpr(SetExpr::Values { row_li, .. }) => self.bind_value_row(arena, *row_li),
      Node::SetExpr(SetExpr::Paren { query, .. }) => {
        let out = self.bind_query_stmt_mode(arena, *query, default_unknown)?;
        Ok(BodyOut {
          plan: out.plan,
          col_li: out.col_li,
          uses_outer: out.uses_outer,
        })
      }
      _ => Err(Error::Internal("set expression node expected")),
    }
  }

  #[inline(never)]
  pub(super) fn bind_set_op(
    &mut self,
    arena: &AstArena<'_>,
    op: AstSetOp,
    all: bool,
    side: (NodeId, NodeId),
    default_unknown: bool,
  ) -> Result<BodyOut> {
    let (left, right) = side;
    let left = self.bind_set_node(arena, left, default_unknown)?;
    let right = self.bind_set_node(arena, right, default_unknown)?;
    if left.col_li.len() != right.col_li.len() {
      return Err(Error::ColumnCount {
        expected: left.col_li.len(),
        found: right.col_li.len(),
      });
    }
    let mut col_li = Vec::with_capacity(left.col_li.len());
    let mut common_li = Vec::with_capacity(left.col_li.len());
    for (left, right) in left.col_li.iter().zip(right.col_li.iter()) {
      let sql_type = common_type(left.sql_type, right.sql_type)?;
      common_li.push(sql_type);
      let same_meta = left.sql_type == sql_type
        && right.sql_type == sql_type
        && left.elem_type == right.elem_type
        && left.enum_type_oid == right.enum_type_oid;
      col_li.push(OutCol {
        name_id: left.name_id,
        sql_type,
        typmod: -1,
        elem_type: same_meta.then_some(left.elem_type).flatten(),
        enum_type_oid: same_meta.then_some(left.enum_type_oid).flatten(),
        nullable: left.nullable || right.nullable,
        record_key: 0,
      });
    }
    let left_plan = self.cast_body_output(left.plan, &left.col_li, &common_li)?;
    let right_plan = self.cast_body_output(right.plan, &right.col_li, &common_li)?;
    let op = match op {
      AstSetOp::Union => SetOpKind::Union,
      AstSetOp::Intersect => SetOpKind::Intersect,
      AstSetOp::Except => SetOpKind::Except,
    };
    let plan = self.make_node(PlanNode::SetOp {
      op,
      all,
      left: left_plan,
      right: right_plan,
    })?;
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: left.uses_outer || right.uses_outer,
    })
  }

  pub(super) fn cast_body_output(
    &mut self,
    plan: PlanId,
    col_li: &[OutCol],
    common_li: &[SqlType],
  ) -> Result<PlanId> {
    if col_li
      .iter()
      .zip(common_li.iter())
      .all(|(col, common)| col.sql_type == *common)
    {
      return Ok(plan);
    }
    let start = self.plan.mark_project_item();
    for (index, col) in col_li.iter().enumerate() {
      let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
      let expr = self.make_expr(
        ExprNode::Column(slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      let to = common_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("common type vanished"))?;
      let expr = self.cast_expr(expr, to, CastContext::Assignment)?;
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
}

/// Whether a PostgreSQL system function observes or mutates session state.
fn is_volatile_sys_func(name: &str) -> bool {
  matches!(
    PgSysFunc::from_name(name),
    Some(
      PgSysFunc::NextVal
        | PgSysFunc::SetVal
        | PgSysFunc::PgAdvisoryLock
        | PgSysFunc::PgTryAdvisoryLock
        | PgSysFunc::PgAdvisoryUnlock
        | PgSysFunc::PgAdvisoryUnlockAll
        | PgSysFunc::PgAdvisoryXactLock
        | PgSysFunc::PgTryAdvisoryXactLock
        | PgSysFunc::PgAdvisoryLockShared
        | PgSysFunc::PgTryAdvisoryLockShared
        | PgSysFunc::PgAdvisoryUnlockShared
        | PgSysFunc::PgAdvisoryXactLockShared
        | PgSysFunc::PgTryAdvisoryXactLockShared
        | PgSysFunc::PgCancelBackend
        | PgSysFunc::PgTerminateBackend
    )
  )
}

/// Whether a CTE body is a `UNION [ALL]` set expression.
pub(super) fn is_union_body(arena: &AstArena<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = arena.stmt(stmt_id) else {
    return false;
  };
  matches!(
    arena.node(select.body),
    Node::SetExpr(SetExpr::SetOp {
      op: AstSetOp::Union,
      ..
    })
  )
}
