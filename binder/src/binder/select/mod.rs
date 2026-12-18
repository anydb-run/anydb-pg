//! `SELECT`, set operations, scope construction and row-source binding.

use anydb_base::SqlType;
use anydb_expr::ExprId;
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, Literal, Node, NodeList, NumKind, SelectStmt, SetExpr, Stmt, StmtId,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{LockSpec, PlanId, PlanNode, ProjectItem},
};

use super::{Binder, ResolvedRelation, name_text};
pub(super) use super::{
  BodyOut, BoundColumn, CteBinding, FromOut, OutCol, QueryOut, RelationBinding, Scope,
};

mod from;
mod group;
mod join;
mod lateral_filter;
mod order;
mod query;
mod select_core;
mod srf_split;
mod table_func;
mod target;
mod window_key;

pub(crate) use target::{star_qualifier, target_name};

/// PostgreSQL caps the expanded grouping-set count at 4096.
const MAX_GROUPING_SETS: usize = 4_096;

pub(super) type TargetOut = (Vec<ProjectItem>, Vec<OutCol>, Vec<ExprId>, Vec<String>);
pub(super) type GroupOut = (Vec<ExprId>, Vec<u32>, Vec<Vec<u32>>);

/// Bound output metadata used while resolving `ORDER BY` and `DISTINCT ON`.
struct TargetCtx<'a> {
  target_expr_li: &'a [ExprId],
  target_name_li: &'a [String],
  col_li: &'a [OutCol],
  visible_count: usize,
  hidden_item_li: &'a mut Vec<ProjectItem>,
  distinct: bool,
}

/// Join predicate supplied either as an AST expression or already bound.
enum OnPred {
  Ast(ExprAstId),
  Bound(ExprId),
}
impl<C: CatalogView> Binder<'_, C> {
  pub(crate) fn bind_query_stmt(
    &mut self,
    arena: &AstArena<'_>,
    stmt_id: StmtId,
  ) -> Result<QueryOut> {
    self.bind_query_stmt_mode(arena, stmt_id, true)
  }

  /// Binds a query whose output types stay `unknown` so an enclosing `INSERT`
  /// can constrain bare parameters to the target column types.
  pub(crate) fn bind_query_stmt_keep_unknown(
    &mut self,
    arena: &AstArena<'_>,
    stmt_id: StmtId,
  ) -> Result<QueryOut> {
    self.bind_query_stmt_mode(arena, stmt_id, false)
  }

  #[inline(never)]
  pub(super) fn bind_query_stmt_mode(
    &mut self,
    arena: &AstArena<'_>,
    stmt_id: StmtId,
    default_unknown: bool,
  ) -> Result<QueryOut> {
    self.check_stack()?;
    // A subquery has its own `excluded` namespace, so the restriction only
    // applies to the `RETURNING` list that encloses it.
    let saved = self.deny_excluded;
    self.deny_excluded = false;
    let out = match arena.stmt(stmt_id) {
      Stmt::Select(select) => self.bind_select_stmt(arena, select, default_unknown),
      _ => Err(Error::Unsupported("subquery statement")),
    };
    self.deny_excluded = saved;
    out
  }

  /// Binds a `SELECT` statement including its CTEs, ordering and limits.
  #[inline(never)]
  pub(crate) fn bind_select_stmt(
    &mut self,
    arena: &AstArena<'_>,
    stmt: &SelectStmt,
    default_unknown: bool,
  ) -> Result<QueryOut> {
    if !stmt.locking_li.is_empty()
      && let Some(relation) = self.virtual_lock_target(arena, stmt.body)?
    {
      return Err(Error::InsufficientPrivilege(Box::new(
        anydb_plan::InsufficientPrivilegeError {
          relation,
          reason: "row locking is not allowed on a system or billing view",
        },
      )));
    }
    let pushed = self.bind_with_clause(arena, stmt.with.as_ref())?;
    let mut body = match arena.node(stmt.body) {
      Node::SetExpr(SetExpr::Select(core)) => self.bind_select_core(arena, core, stmt.order_li)?,
      _ => {
        let mut body = self.bind_set_node(arena, stmt.body, default_unknown)?;
        if !stmt.order_li.is_empty() {
          body = self.bind_order_li(arena, stmt.order_li, body)?;
        }
        body
      }
    };
    // A bare `unknown` output has no wire type; PostgreSQL reports `text`.
    // Resolve it once for the whole body, after any set operation has had the
    // chance to unify its branches against the other side.
    if default_unknown
      && body
        .col_li
        .iter()
        .any(|col| col.sql_type == SqlType::Unknown)
    {
      let target_li: Vec<SqlType> = body
        .col_li
        .iter()
        .map(|col| {
          if col.sql_type == SqlType::Unknown {
            SqlType::Text
          } else {
            col.sql_type
          }
        })
        .collect();
      body.plan = self.cast_body_output(body.plan, &body.col_li, &target_li)?;
      for (col, sql_type) in body.col_li.iter_mut().zip(target_li.iter()) {
        col.sql_type = *sql_type;
      }
    }
    body = self.bind_limit(arena, stmt.limit, stmt.offset, stmt.fetch, body)?;
    self.bind_locking(arena, stmt.locking_li, body.plan)?;
    if pushed {
      self.finish_cte_level();
    }
    Ok(QueryOut {
      plan: body.plan,
      col_li: body.col_li,
      uses_outer: body.uses_outer,
    })
  }

  /// Records `FOR UPDATE` / `FOR SHARE` requests against the base-table scans
  /// the clause names, leaving the locking decision to the storage leaf.
  pub(super) fn bind_locking(
    &mut self,
    arena: &AstArena<'_>,
    locking_li: NodeList,
    root: PlanId,
  ) -> Result<()> {
    if locking_li.is_empty() {
      return Ok(());
    }
    let mut scan_id_li = Vec::new();
    self.collect_scan_id_li(root, &mut scan_id_li, &mut Vec::new());
    for &node_id in arena.list_slice(locking_li) {
      let Node::Locking(clause) = arena.node(node_id) else {
        continue;
      };
      let mut target_li = Vec::new();
      for &name_id in arena.list_slice(clause.of_li) {
        let part_li = match arena.node(name_id) {
          Node::Ident(ident) => vec![ident.as_str()],
          Node::Name { part_li, .. } => name_text(arena, *part_li),
          _ => Vec::new(),
        };
        if part_li.is_empty() {
          continue;
        }
        let Ok(relation) = self.resolve_relation(&part_li) else {
          continue;
        };
        if let ResolvedRelation::Table(table) = self.relation_of(&relation)? {
          target_li.push(table.meta.table_id);
        }
      }
      for &scan_id in &scan_id_li {
        let Some(PlanNode::Scan(scan)) = self.plan.node(scan_id) else {
          continue;
        };
        if target_li.is_empty() || target_li.contains(&scan.table_id) {
          self.plan.push_lock(LockSpec {
            plan: scan_id,
            strength: clause.strength,
            wait: clause.wait,
          });
        }
      }
    }
    Ok(())
  }

  /// Collects the base-table scans reachable from `root` without looping
  /// through a recursive CTE reference.
  pub(super) fn collect_scan_id_li(
    &self,
    root: PlanId,
    out: &mut Vec<PlanId>,
    seen: &mut Vec<PlanId>,
  ) {
    if seen.contains(&root) {
      return;
    }
    seen.push(root);
    let Some(node) = self.plan.node(root) else {
      return;
    };
    match node {
      PlanNode::Scan(_) => out.push(root),
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.collect_scan_id_li(*input, out, seen),
      PlanNode::Aggregate(agg) => self.collect_scan_id_li(agg.input, out, seen),
      PlanNode::Window(window) => self.collect_scan_id_li(window.input, out, seen),
      PlanNode::Join(join) => {
        self.collect_scan_id_li(join.left, out, seen);
        self.collect_scan_id_li(join.right, out, seen);
      }
      PlanNode::SetOp { left, right, .. } => {
        self.collect_scan_id_li(*left, out, seen);
        self.collect_scan_id_li(*right, out, seen);
      }
      _ => {}
    }
  }
}

pub(super) fn ordinal_of(arena: &AstArena<'_>, expr: ExprAstId) -> Option<usize> {
  let Expr::Literal {
    lit: Literal::Number { text, kind },
    ..
  } = arena.expr(expr)
  else {
    return None;
  };
  if *kind == NumKind::Float {
    return None;
  }
  text.replace('_', "").parse::<usize>().ok()
}
