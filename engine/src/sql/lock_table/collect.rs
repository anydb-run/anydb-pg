//! Static collection of implicit table-lock requests from statement ASTs.

use anydb_pg_parser::{
  AlterObject, AstArena, ConflictAction, CopyDirection, CreateObject, Distinct, DropKind, Expr,
  ExprAstId, FromKind, GroupingSet, InsertSource, Limit, MergeAction, MergeSource, Node, NodeId,
  NodeList, SetExpr, Stmt, StmtId, TableLockMode, TablePartition, WithClause,
};

use super::exec::{lock_parts, node_list_parts};

/// Kind of physical target an implicit lock request resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum LockTargetKind {
  Relation,
  MaterializedView,
  Index,
}
type ImplicitLockReq = (Vec<String>, TableLockMode, LockTargetKind);

fn push_relation_req(out_li: &mut Vec<ImplicitLockReq>, parts: Vec<String>, mode: TableLockMode) {
  out_li.push((parts, mode, LockTargetKind::Relation));
}

/// Extracts the savepoint name of a `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` statement.
pub(in crate::sql) fn lock_savepoint_name(
  arena: &AstArena<'_>,
  txn: &anydb_pg_parser::TransactionStmt,
) -> Option<String> {
  let list = txn.savepoint?;
  let first = *arena.list_slice(list).first()?;
  match arena.node(first) {
    Node::Ident(ident) if !ident.as_str().is_empty() => Some(ident.as_str().to_owned()),
    _ => None,
  }
}

/// Collects relation references from one join node.
fn collect_join(
  arena: &AstArena<'_>,
  join: &anydb_pg_parser::Join,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_from(arena, join.left, mode, out_li);
  collect_from(arena, join.right, mode, out_li);
  if let Some(on) = join.on {
    collect_expr(arena, on, TableLockMode::AccessShare, out_li);
  }
}

/// Collects relation references from one `FROM` item.
fn collect_from(
  arena: &AstArena<'_>,
  node_id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(node_id) {
    Node::From(item) => match &item.kind {
      FromKind::Relation(list) => {
        let parts = node_list_parts(arena, *list);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, mode);
        }
      }
      FromKind::Function(expr) => collect_expr(arena, *expr, TableLockMode::AccessShare, out_li),
      FromKind::Join(join) => {
        if let Node::Join(join) = arena.node(*join) {
          collect_join(arena, join, mode, out_li);
        }
      }
      FromKind::Subquery(stmt_id) => {
        let sub_mode = if from_subquery_pullup(arena, *stmt_id) {
          mode
        } else {
          TableLockMode::AccessShare
        };
        collect_subquery(arena, *stmt_id, sub_mode, out_li);
      }
      FromKind::Values(node) => collect_node(arena, *node, mode, out_li),
      FromKind::RowsFrom(list) => collect_node_list(arena, *list, mode, out_li),
      FromKind::Paren(inner) => collect_from(arena, *inner, mode, out_li),
    },
    Node::Join(join) => collect_join(arena, join, mode, out_li),
    _ => {}
  }
}

/// Whether a `FROM` subquery can be pulled up so an outer row-locking clause
/// reaches its base relations.
fn from_subquery_pullup(arena: &AstArena<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = arena.stmt(stmt_id) else {
    return false;
  };
  if select.with.is_some()
    || !arena.list_slice(select.order_li).is_empty()
    || select.limit.is_some()
    || select.offset.is_some()
    || select.fetch.is_some()
  {
    return false;
  }
  let Node::SetExpr(SetExpr::Select(core)) = arena.node(select.body) else {
    return false;
  };
  if !matches!(core.distinct, Distinct::All)
    || core.into.is_some()
    || !arena.list_slice(core.group_li).is_empty()
    || core.having.is_some()
    || !arena.list_slice(core.window_li).is_empty()
    || core.qualify.is_some()
  {
    return false;
  }
  !node_list_blocks_pullup(arena, core.target_li)
}

/// Whether any node in a list contains a call that cannot be confirmed scalar
/// at lock collection time.
fn node_list_blocks_pullup(arena: &AstArena<'_>, list: NodeList) -> bool {
  arena
    .list_slice(list)
    .iter()
    .any(|&id| node_blocks_pullup(arena, id))
}

/// Whether one node contains a call that cannot be confirmed scalar at the
/// current query level; nested subqueries are deliberately not entered.
fn node_blocks_pullup(arena: &AstArena<'_>, id: NodeId) -> bool {
  match arena.node(id) {
    Node::Expr(_) => expr_blocks_pullup(arena, ExprAstId(id.0)),
    Node::Target(target) => expr_blocks_pullup(arena, target.expr),
    Node::OrderBy(item) => expr_blocks_pullup(arena, item.expr),
    Node::NamedArg(arg) => expr_blocks_pullup(arena, arg.value),
    Node::When(when) => {
      expr_blocks_pullup(arena, when.when) || expr_blocks_pullup(arena, when.then)
    }
    Node::Window(window) => {
      node_list_blocks_pullup(arena, window.partition_li)
        || node_list_blocks_pullup(arena, window.order_li)
    }
    Node::Grouping(GroupingSet::Expr { expr, .. }) => expr_blocks_pullup(arena, *expr),
    Node::Grouping(
      GroupingSet::Rollup { item_li, .. }
      | GroupingSet::Cube { item_li, .. }
      | GroupingSet::SetList { item_li, .. },
    ) => node_list_blocks_pullup(arena, *item_li),
    Node::Assign(assign) => {
      expr_blocks_pullup(arena, assign.target) || expr_blocks_pullup(arena, assign.value)
    }
    Node::FuncArg(arg) => arg
      .default
      .is_some_and(|default| expr_blocks_pullup(arena, default)),
    _ => false,
  }
}

/// Whether one expression contains a function call without descending into
/// scalar subqueries. Aggregates and set-returning functions cannot be
/// identified reliably before binding, so every call conservatively blocks
/// pull-up.
fn expr_blocks_pullup(arena: &AstArena<'_>, id: ExprAstId) -> bool {
  match arena.expr(id) {
    Expr::ColumnRef { .. }
    | Expr::Literal { .. }
    | Expr::Param { .. }
    | Expr::NamedParam { .. }
    | Expr::Default { .. }
    | Expr::Subquery { .. }
    | Expr::Exists { .. } => false,
    Expr::Unary { expr, .. }
    | Expr::IsNull { expr, .. }
    | Expr::IsBool { expr, .. }
    | Expr::IsPredicate { expr, .. }
    | Expr::Cast { expr, .. }
    | Expr::Field { expr, .. }
    | Expr::Collate { expr, .. } => expr_blocks_pullup(arena, *expr),
    Expr::Binary { left, right, .. } => {
      expr_blocks_pullup(arena, *left) || expr_blocks_pullup(arena, *right)
    }
    Expr::IsDistinct { expr, other, .. } => {
      expr_blocks_pullup(arena, *expr) || expr_blocks_pullup(arena, *other)
    }
    Expr::Between {
      expr, low, high, ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || expr_blocks_pullup(arena, *low)
        || expr_blocks_pullup(arena, *high)
    }
    Expr::InList { expr, value_li, .. } => {
      expr_blocks_pullup(arena, *expr) || node_list_blocks_pullup(arena, *value_li)
    }
    Expr::InSubquery { expr, .. } => expr_blocks_pullup(arena, *expr),
    Expr::Quantified { expr, array, .. } => {
      expr_blocks_pullup(arena, *expr) || expr_blocks_pullup(arena, *array)
    }
    Expr::Like {
      expr,
      pattern,
      escape,
      ..
    }
    | Expr::Similar {
      expr,
      pattern,
      escape,
      ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || expr_blocks_pullup(arena, *pattern)
        || escape.is_some_and(|escape| expr_blocks_pullup(arena, escape))
    }
    Expr::Subscript {
      expr, lower, upper, ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || lower.is_some_and(|lower| expr_blocks_pullup(arena, lower))
        || upper.is_some_and(|upper| expr_blocks_pullup(arena, upper))
    }
    Expr::Func { .. } => true,
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      operand.is_some_and(|operand| expr_blocks_pullup(arena, operand))
        || node_list_blocks_pullup(arena, *when_li)
        || else_expr.is_some_and(|else_expr| expr_blocks_pullup(arena, else_expr))
    }
    Expr::Array { element_li, .. } => node_list_blocks_pullup(arena, *element_li),
    Expr::Row { element_li, .. } => node_list_blocks_pullup(arena, *element_li),
    Expr::AtTimeZone { expr, zone, .. } => {
      expr_blocks_pullup(arena, *expr) || zone.is_some_and(|zone| expr_blocks_pullup(arena, zone))
    }
  }
}

/// Collects relation references from a list of `FROM` items.
fn collect_from_list(
  arena: &AstArena<'_>,
  list: NodeList,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &id in arena.list_slice(list) {
    collect_from(arena, id, mode, out_li);
  }
}

/// Collects relation references from a `WITH` clause.
fn collect_with(
  arena: &AstArena<'_>,
  with: Option<&WithClause>,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  let Some(with) = with else {
    return;
  };
  for &id in arena.list_slice(with.cte_li) {
    if let Node::Cte(cte) = arena.node(id) {
      collect_subquery(arena, cte.query, mode, out_li);
    }
  }
}

/// Collects relation references from one set expression node.
fn collect_set_expr(
  arena: &AstArena<'_>,
  node_id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(node_id) {
    Node::SetExpr(SetExpr::Select(core)) => {
      collect_from_list(arena, core.from_li, mode, out_li);
      collect_node_list(arena, core.target_li, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, core.group_li, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, core.window_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = core.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = core.having {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = core.qualify {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
    }
    Node::SetExpr(SetExpr::SetOp { left, right, .. }) => {
      collect_set_expr(arena, *left, mode, out_li);
      collect_set_expr(arena, *right, mode, out_li);
    }
    Node::SetExpr(SetExpr::Paren { query, .. }) => {
      collect_subquery(arena, *query, mode, out_li);
    }
    Node::SetExpr(SetExpr::Values { row_li, .. }) => {
      collect_node_list(arena, *row_li, TableLockMode::AccessShare, out_li);
    }
    _ => {}
  }
}

/// Collects relation references from one `SELECT` statement.
fn collect_select(
  arena: &AstArena<'_>,
  select: &anydb_pg_parser::SelectStmt,
  base_mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_with(arena, select.with.as_ref(), base_mode, out_li);
  let mode = if !select.locking_li.is_empty() {
    TableLockMode::RowShare
  } else {
    base_mode
  };
  collect_set_expr(arena, select.body, mode, out_li);
  collect_node_list(arena, select.order_li, TableLockMode::AccessShare, out_li);
  if let Some(Limit::Expr(expr)) = select.limit {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
  if let Some(expr) = select.offset {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
  if let Some(fetch) = select.fetch
    && let Some(expr) = fetch.count
  {
    collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
  }
}

/// Collects relation references from a nested query statement.
fn collect_subquery(
  arena: &AstArena<'_>,
  stmt_id: StmtId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.stmt(stmt_id) {
    Stmt::Select(select) => collect_select(arena, select, mode, out_li),
    stmt => collect_stmt(arena, stmt, out_li),
  }
}

/// Collects relation references from nodes stored inside expression and clause lists.
fn collect_node(
  arena: &AstArena<'_>,
  id: NodeId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.node(id) {
    Node::Expr(_) => collect_expr(arena, ExprAstId(id.0), mode, out_li),
    Node::Stmt(_) => collect_subquery(arena, StmtId(id.0), mode, out_li),
    Node::SetExpr(_) => collect_set_expr(arena, id, mode, out_li),
    Node::From(_) | Node::Join(_) => collect_from(arena, id, mode, out_li),
    Node::Target(target) => collect_expr(arena, target.expr, mode, out_li),
    Node::OrderBy(item) => collect_expr(arena, item.expr, mode, out_li),
    Node::When(when) => {
      collect_expr(arena, when.when, mode, out_li);
      collect_expr(arena, when.then, mode, out_li);
    }
    Node::Window(window) => {
      collect_node_list(arena, window.partition_li, mode, out_li);
      collect_node_list(arena, window.order_li, mode, out_li);
    }
    Node::Grouping(grouping) => match grouping {
      GroupingSet::Expr { expr, .. } => collect_expr(arena, *expr, mode, out_li),
      GroupingSet::Rollup { item_li, .. }
      | GroupingSet::Cube { item_li, .. }
      | GroupingSet::SetList { item_li, .. } => collect_node_list(arena, *item_li, mode, out_li),
      GroupingSet::Empty(_) => {}
    },
    Node::NamedArg(arg) => collect_expr(arena, arg.value, mode, out_li),
    Node::Assign(assign) => {
      collect_expr(arena, assign.target, mode, out_li);
      collect_expr(arena, assign.value, mode, out_li);
    }
    Node::FuncArg(arg) => {
      if let Some(default) = arg.default {
        collect_expr(arena, default, mode, out_li);
      }
    }
    Node::Cte(cte) => collect_subquery(arena, cte.query, mode, out_li),
    Node::MergeWhen(when) => {
      if let Some(condition) = when.condition {
        collect_expr(arena, condition, mode, out_li);
      }
      match &when.action {
        MergeAction::Update(set_li) => collect_node_list(arena, *set_li, mode, out_li),
        MergeAction::Insert { value_li, .. } => {
          collect_node_list(arena, *value_li, mode, out_li);
        }
        MergeAction::Delete | MergeAction::DoNothing => {}
      }
    }
    Node::Locking(locking) => collect_node_list(arena, locking.of_li, mode, out_li),
    _ => {}
  }
}

/// Collects relation references from a node list.
fn collect_node_list(
  arena: &AstArena<'_>,
  list: NodeList,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  for &id in arena.list_slice(list) {
    collect_node(arena, id, mode, out_li);
  }
}

/// Collects relation references from one expression node.
fn collect_expr(
  arena: &AstArena<'_>,
  id: ExprAstId,
  mode: TableLockMode,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  match arena.expr(id) {
    Expr::ColumnRef { .. }
    | Expr::Literal { .. }
    | Expr::Param { .. }
    | Expr::NamedParam { .. }
    | Expr::Default { .. } => {}
    Expr::Unary { expr, .. }
    | Expr::IsNull { expr, .. }
    | Expr::IsBool { expr, .. }
    | Expr::IsPredicate { expr, .. }
    | Expr::Cast { expr, .. }
    | Expr::Field { expr, .. }
    | Expr::Collate { expr, .. } => collect_expr(arena, *expr, mode, out_li),
    Expr::Binary { left, right, .. } => {
      collect_expr(arena, *left, mode, out_li);
      collect_expr(arena, *right, mode, out_li);
    }
    Expr::IsDistinct { expr, other, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *other, mode, out_li);
    }
    Expr::Between {
      expr, low, high, ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *low, mode, out_li);
      collect_expr(arena, *high, mode, out_li);
    }
    Expr::InList { expr, value_li, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_node_list(arena, *value_li, mode, out_li);
    }
    Expr::InSubquery { expr, query, .. } => {
      collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
      collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
    }
    Expr::Quantified { expr, array, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *array, mode, out_li);
    }
    Expr::Like {
      expr,
      pattern,
      escape,
      ..
    }
    | Expr::Similar {
      expr,
      pattern,
      escape,
      ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      collect_expr(arena, *pattern, mode, out_li);
      if let Some(escape) = escape {
        collect_expr(arena, *escape, mode, out_li);
      }
    }
    Expr::Subscript {
      expr, lower, upper, ..
    } => {
      collect_expr(arena, *expr, mode, out_li);
      if let Some(lower) = lower {
        collect_expr(arena, *lower, mode, out_li);
      }
      if let Some(upper) = upper {
        collect_expr(arena, *upper, mode, out_li);
      }
    }
    Expr::Func {
      arg_li,
      order_li,
      filter,
      over,
      ..
    } => {
      collect_node_list(arena, *arg_li, mode, out_li);
      collect_node_list(arena, *order_li, mode, out_li);
      if let Some(filter) = filter {
        collect_expr(arena, *filter, mode, out_li);
      }
      if let Some(over) = over {
        collect_node(arena, *over, mode, out_li);
      }
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      if let Some(operand) = operand {
        collect_expr(arena, *operand, mode, out_li);
      }
      collect_node_list(arena, *when_li, mode, out_li);
      if let Some(else_expr) = else_expr {
        collect_expr(arena, *else_expr, mode, out_li);
      }
    }
    Expr::Array {
      element_li, query, ..
    } => {
      collect_node_list(arena, *element_li, mode, out_li);
      if let Some(query) = query {
        collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
      }
    }
    Expr::Row { element_li, .. } => collect_node_list(arena, *element_li, mode, out_li),
    Expr::Subquery { query, .. } | Expr::Exists { query, .. } => {
      collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
    }
    Expr::AtTimeZone { expr, zone, .. } => {
      collect_expr(arena, *expr, mode, out_li);
      if let Some(zone) = zone {
        collect_expr(arena, *zone, mode, out_li);
      }
    }
  }
}

/// Collects implicit table locks required by one statement node.
fn collect_stmt(arena: &AstArena<'_>, stmt: &Stmt<'_>, out_li: &mut Vec<ImplicitLockReq>) {
  match stmt {
    Stmt::Select(select) => collect_select(arena, select, TableLockMode::AccessShare, out_li),
    Stmt::Insert(insert) => {
      collect_with(
        arena,
        insert.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, insert.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      match &insert.source {
        InsertSource::Values(list) => {
          collect_node_list(arena, *list, TableLockMode::AccessShare, out_li);
        }
        InsertSource::Query(query) => {
          collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
        }
        InsertSource::DefaultValues => {}
      }
      if let Some(on_conflict) = &insert.on_conflict {
        if let Some(expr) = on_conflict.where_clause {
          collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
        }
        match &on_conflict.action {
          ConflictAction::Nothing => {}
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            collect_node_list(arena, *set_li, TableLockMode::AccessShare, out_li);
            if let Some(expr) = where_clause {
              collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
            }
          }
          ConflictAction::Select { where_clause, .. } => {
            if let Some(expr) = where_clause {
              collect_expr(arena, *expr, TableLockMode::AccessShare, out_li);
            }
          }
        }
      }
      collect_node_list(
        arena,
        insert.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Update(update) => {
      collect_with(
        arena,
        update.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, update.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      collect_node_list(arena, update.set_li, TableLockMode::AccessShare, out_li);
      collect_from_list(arena, update.from_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = update.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      collect_node_list(
        arena,
        update.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Delete(delete) => {
      collect_with(
        arena,
        delete.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, delete.relation);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      collect_from_list(arena, delete.using_li, TableLockMode::AccessShare, out_li);
      if let Some(expr) = delete.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
      collect_node_list(
        arena,
        delete.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Merge(merge) => {
      collect_with(
        arena,
        merge.with.as_ref(),
        TableLockMode::AccessShare,
        out_li,
      );
      let target = node_list_parts(arena, merge.target);
      if !target.is_empty() {
        push_relation_req(out_li, target, TableLockMode::RowExclusive);
      }
      match &merge.source {
        MergeSource::Relation(list) => {
          let parts = node_list_parts(arena, *list);
          if !parts.is_empty() {
            push_relation_req(out_li, parts, TableLockMode::AccessShare);
          }
        }
        MergeSource::Item(item) => {
          collect_from(arena, *item, TableLockMode::AccessShare, out_li);
        }
        MergeSource::Query(query) => {
          collect_subquery(arena, *query, TableLockMode::AccessShare, out_li);
        }
      }
      collect_expr(arena, merge.on, TableLockMode::AccessShare, out_li);
      collect_node_list(arena, merge.when_li, TableLockMode::AccessShare, out_li);
      collect_node_list(
        arena,
        merge.returning_li,
        TableLockMode::AccessShare,
        out_li,
      );
    }
    Stmt::Copy(copy) => {
      if let Some(list) = copy.relation {
        let parts = node_list_parts(arena, list);
        if !parts.is_empty() {
          let mode = if matches!(copy.direction, CopyDirection::From) {
            TableLockMode::RowExclusive
          } else {
            TableLockMode::AccessShare
          };
          push_relation_req(out_li, parts, mode);
        }
      }
      if let Some(query) = copy.query {
        collect_subquery(arena, query, TableLockMode::AccessShare, out_li);
      }
      if let Some(expr) = copy.where_clause {
        collect_expr(arena, expr, TableLockMode::AccessShare, out_li);
      }
    }
    Stmt::Truncate(truncate) => {
      for &id in arena.list_slice(truncate.table_li) {
        let parts = lock_parts(arena, id);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
      }
    }
    Stmt::RefreshMaterializedView(refresh) => {
      let parts = node_list_parts(arena, refresh.name);
      if !parts.is_empty() {
        // A concurrent refresh only changes row contents, while a full
        // refresh swaps the physical backing table and needs full exclusion.
        let mode = if refresh.concurrently {
          TableLockMode::ShareUpdateExclusive
        } else {
          TableLockMode::AccessExclusive
        };
        out_li.push((parts, mode, LockTargetKind::MaterializedView));
      }
    }
    Stmt::Create(create) => match &create.object {
      CreateObject::Table(def) => {
        if let Some(TablePartition::Of(of)) = &def.partition {
          let parts = node_list_parts(arena, of.parent);
          if !parts.is_empty() {
            push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
          }
        }
        if let Some(query) = def.query {
          collect_subquery(arena, query, TableLockMode::AccessShare, out_li);
        }
      }
      CreateObject::Index(def) => {
        let parts = node_list_parts(arena, def.table);
        if !parts.is_empty() {
          let mode = if def.concurrently {
            TableLockMode::ShareUpdateExclusive
          } else {
            TableLockMode::Share
          };
          push_relation_req(out_li, parts, mode);
        }
      }
      _ => {}
    },
    Stmt::Alter(alter) => match &alter.object {
      AlterObject::Table(t)
      | AlterObject::Index(t)
      | AlterObject::View(t)
      | AlterObject::Sequence(t)
      | AlterObject::Type(t) => {
        let parts = node_list_parts(arena, t.name);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
      }
      AlterObject::Trigger(trigger) => {
        let parts = node_list_parts(arena, trigger.table);
        if !parts.is_empty() {
          push_relation_req(out_li, parts, TableLockMode::AccessExclusive);
        }
      }
      _ => {}
    },
    Stmt::Drop(drop) => {
      let target = match drop.kind {
        DropKind::Table | DropKind::View => Some(LockTargetKind::Relation),
        DropKind::MaterializedView => Some(LockTargetKind::MaterializedView),
        DropKind::Index => Some(LockTargetKind::Index),
        _ => None,
      };
      if let Some(target) = target {
        for &id in arena.list_slice(drop.name_li) {
          let parts = lock_parts(arena, id);
          if !parts.is_empty() {
            out_li.push((parts, TableLockMode::AccessExclusive, target));
          }
        }
      }
    }
    _ => {}
  }
}

/// Collects implicit table locks required by one statement.
#[doc(hidden)]
pub fn statement_lock_reqs(
  arena: &AstArena<'_>,
  stmt_id: StmtId,
  out_li: &mut Vec<ImplicitLockReq>,
) {
  collect_stmt(arena, arena.stmt(stmt_id), out_li);
}
