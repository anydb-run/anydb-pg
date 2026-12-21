//! Read-only transaction checks over parsed ASTs and bound execution plans.

use anydb_expr::{ExprId, ExprNode, FuncId as ExprFuncId};
use anydb_pg_parser::{
  AstArena, CopyDirection, CopyValue, Expr, ExprAstId, FromKind, GroupingSet, Limit, Node, NodeId,
  NodeList, Parsed, SelectStmt, SetExpr, Stmt, StmtId,
};
use anydb_plan::{PlanIr, PlanNode, SequenceCallKind, StmtKind};

use super::ast_writes;

/// Why one statement violates the read-only transaction contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sql) enum ReadOnlyViolation {
  /// The statement mutates data or runs a data-modifying CTE.
  Write,
  /// The statement requests row-level locking.
  RowLock,
  /// The statement calls a sequence-mutating function.
  Sequence(&'static str),
}

/// Returns the read-only violation of one parsed statement, if any.
pub(in crate::sql) fn ast_read_only_violation(
  parsed: &Parsed<'_>,
  stmt_id: StmtId,
) -> Option<ReadOnlyViolation> {
  match parsed.stmt(stmt_id) {
    Stmt::Select(select) => {
      if !parsed.arena.list_slice(select.locking_li).is_empty() {
        return Some(ReadOnlyViolation::RowLock);
      }
      if ast_writes(parsed, stmt_id) {
        return Some(ReadOnlyViolation::Write);
      }
      select_sequence_fn(&parsed.arena, select).map(ReadOnlyViolation::Sequence)
    }
    Stmt::Explain(explain) => explain_analyzes(&parsed.arena, explain.option_li)
      .then(|| ast_read_only_violation(parsed, explain.query))
      .flatten(),
    Stmt::Copy(copy) if copy.direction == CopyDirection::To => copy
      .query
      .and_then(|query| ast_read_only_violation(parsed, query)),
    _ if ast_writes(parsed, stmt_id) => Some(ReadOnlyViolation::Write),
    _ => None,
  }
}

/// Returns the read-only violation of one bound execution plan, if any.
pub(in crate::sql) fn plan_read_only_violation(plan: &PlanIr) -> Option<ReadOnlyViolation> {
  if plan.stmt_kind() == StmtKind::Explain && !plan_explain_analyzes(plan) {
    return None;
  }
  if !plan.dml_cte_li.is_empty() {
    return Some(ReadOnlyViolation::Write);
  }
  let writes = match plan.stmt_kind() {
    StmtKind::Select | StmtKind::Explain | StmtKind::Copy => plan_has_write_node(plan),
    StmtKind::Insert | StmtKind::Update | StmtKind::Delete | StmtKind::Merge | StmtKind::Ddl => {
      true
    }
  };
  if writes {
    return Some(ReadOnlyViolation::Write);
  }
  if !plan.lock_li.is_empty() {
    return Some(ReadOnlyViolation::RowLock);
  }
  plan_mutating_sequence_fn(plan).map(ReadOnlyViolation::Sequence)
}

/// Whether one plan node writes rows, including a `COPY FROM`.
fn plan_has_write_node(plan: &PlanIr) -> bool {
  plan.node_li.iter().any(|node| match node {
    PlanNode::Insert(_)
    | PlanNode::Update(_)
    | PlanNode::Delete(_)
    | PlanNode::Merge(_)
    | PlanNode::Ddl(_) => true,
    PlanNode::Copy(copy) => copy.from_stdin,
    _ => false,
  })
}

/// Whether an `EXPLAIN` plan requests `ANALYZE`.
fn plan_explain_analyzes(plan: &PlanIr) -> bool {
  let Some(PlanNode::Explain(node)) = plan.node(plan.root()) else {
    return false;
  };
  node.option_li.iter().any(|(name, value)| {
    (name.eq_ignore_ascii_case("analyze") || name.eq_ignore_ascii_case("analyse"))
      && bool_text_on(value)
  })
}

/// Name of the sequence-mutating function a plan calls, if any.
fn plan_mutating_sequence_fn(plan: &PlanIr) -> Option<&'static str> {
  for (index, node) in plan.expr_node_li.iter().enumerate() {
    let ExprNode::FuncCall {
      id: ExprFuncId::ExtFunc,
      ..
    } = node
    else {
      continue;
    };
    let Ok(index) = u32::try_from(index) else {
      continue;
    };
    match plan.func_name(ExprId(index)) {
      Some(name) if name.eq_ignore_ascii_case("nextval") => return Some("nextval"),
      Some(name) if name.eq_ignore_ascii_case("setval") => return Some("setval"),
      _ => {}
    }
  }
  let oracle_nextval = plan.sequence_li.iter().any(|(_, sequence)| {
    sequence
      .call_li
      .iter()
      .any(|call| call.kind == SequenceCallKind::NextVal)
  }) || plan.dml_sequence_li.iter().any(|(_, sequence)| {
    sequence
      .call_li
      .iter()
      .any(|call| call.kind == SequenceCallKind::NextVal)
  });
  oracle_nextval.then_some("nextval")
}

/// Whether an `EXPLAIN` option list requests `ANALYZE`.
pub(super) fn explain_analyzes(arena: &AstArena<'_>, option_li: NodeList) -> bool {
  arena.list_slice(option_li).iter().any(|&id| {
    let Node::ExplainOption(option) = arena.node(id) else {
      return false;
    };
    if !(option.name.as_str().eq_ignore_ascii_case("analyze")
      || option.name.as_str().eq_ignore_ascii_case("analyse"))
    {
      return false;
    }
    match &option.value {
      None => true,
      Some(CopyValue::Bool(value)) => *value,
      Some(CopyValue::Name(name)) => bool_text_on(name.as_str()),
      Some(CopyValue::String(text)) => bool_text_on(text.as_str()),
      Some(CopyValue::Number(text)) => bool_text_on(text),
      Some(CopyValue::Column(_)) => false,
    }
  })
}

/// Parses the truthy spellings PostgreSQL accepts for a boolean option.
fn bool_text_on(text: &str) -> bool {
  let text = text.trim();
  text.eq_ignore_ascii_case("on")
    || text.eq_ignore_ascii_case("true")
    || text.eq_ignore_ascii_case("yes")
    || text.eq_ignore_ascii_case("t")
    || text == "1"
}

/// Name of the first sequence-mutating call in one `SELECT` statement.
fn select_sequence_fn(arena: &AstArena<'_>, select: &SelectStmt) -> Option<&'static str> {
  if let Some(with) = &select.with {
    for &node_id in arena.list_slice(with.cte_li) {
      if let Node::Cte(cte) = arena.node(node_id)
        && let Some(name) = stmt_sequence_fn(arena, cte.query)
      {
        return Some(name);
      }
    }
  }
  node_sequence_fn(arena, select.body)
    .or_else(|| node_list_sequence_fn(arena, select.order_li))
    .or_else(|| match select.limit {
      Some(Limit::Expr(expr)) => expr_sequence_fn(arena, expr),
      Some(Limit::All) | None => None,
    })
    .or_else(|| select.offset.and_then(|expr| expr_sequence_fn(arena, expr)))
    .or_else(|| {
      select
        .fetch
        .and_then(|fetch| fetch.count)
        .and_then(|expr| expr_sequence_fn(arena, expr))
    })
}

/// Name of the first sequence-mutating call in one subquery statement.
fn stmt_sequence_fn(arena: &AstArena<'_>, stmt_id: StmtId) -> Option<&'static str> {
  match arena.stmt(stmt_id) {
    Stmt::Select(select) => select_sequence_fn(arena, select),
    Stmt::Explain(explain) => explain_analyzes(arena, explain.option_li)
      .then(|| stmt_sequence_fn(arena, explain.query))
      .flatten(),
    _ => None,
  }
}

/// Name of the first sequence-mutating call in one arena node.
fn node_sequence_fn(arena: &AstArena<'_>, id: NodeId) -> Option<&'static str> {
  match arena.node(id) {
    Node::Expr(_) => expr_sequence_fn(arena, ExprAstId(id.0)),
    Node::Stmt(_) => stmt_sequence_fn(arena, StmtId(id.0)),
    Node::SetExpr(set) => set_sequence_fn(arena, set),
    Node::From(_) | Node::Join(_) => from_sequence_fn(arena, id),
    Node::Target(target) => expr_sequence_fn(arena, target.expr),
    Node::OrderBy(item) => expr_sequence_fn(arena, item.expr),
    Node::When(when) => {
      expr_sequence_fn(arena, when.when).or_else(|| expr_sequence_fn(arena, when.then))
    }
    Node::Window(window) => node_list_sequence_fn(arena, window.partition_li)
      .or_else(|| node_list_sequence_fn(arena, window.order_li)),
    Node::Grouping(grouping) => match grouping {
      GroupingSet::Expr { expr, .. } => expr_sequence_fn(arena, *expr),
      GroupingSet::Rollup { item_li, .. }
      | GroupingSet::Cube { item_li, .. }
      | GroupingSet::SetList { item_li, .. } => node_list_sequence_fn(arena, *item_li),
      GroupingSet::Empty(_) => None,
    },
    Node::NamedArg(arg) => expr_sequence_fn(arena, arg.value),
    Node::Assign(assign) => {
      expr_sequence_fn(arena, assign.target).or_else(|| expr_sequence_fn(arena, assign.value))
    }
    Node::FuncArg(arg) => arg.default.and_then(|expr| expr_sequence_fn(arena, expr)),
    Node::Cte(cte) => stmt_sequence_fn(arena, cte.query),
    _ => None,
  }
}

/// Name of the first sequence-mutating call in one node list.
fn node_list_sequence_fn(arena: &AstArena<'_>, list: NodeList) -> Option<&'static str> {
  arena
    .list_slice(list)
    .iter()
    .find_map(|&id| node_sequence_fn(arena, id))
}

/// Name of the first sequence-mutating call in one set expression.
fn set_sequence_fn(arena: &AstArena<'_>, set: &SetExpr) -> Option<&'static str> {
  match set {
    SetExpr::Select(core) => node_list_sequence_fn(arena, core.target_li)
      .or_else(|| node_list_sequence_fn(arena, core.from_li))
      .or_else(|| {
        core
          .where_clause
          .and_then(|expr| expr_sequence_fn(arena, expr))
      })
      .or_else(|| node_list_sequence_fn(arena, core.group_li))
      .or_else(|| core.having.and_then(|expr| expr_sequence_fn(arena, expr)))
      .or_else(|| node_list_sequence_fn(arena, core.window_li))
      .or_else(|| core.qualify.and_then(|expr| expr_sequence_fn(arena, expr))),
    SetExpr::SetOp { left, right, .. } => {
      node_sequence_fn(arena, *left).or_else(|| node_sequence_fn(arena, *right))
    }
    SetExpr::Values { row_li, .. } => node_list_sequence_fn(arena, *row_li),
    SetExpr::Paren { query, .. } => stmt_sequence_fn(arena, *query),
  }
}

/// Name of the first sequence-mutating call in one `FROM` item.
fn from_sequence_fn(arena: &AstArena<'_>, node_id: NodeId) -> Option<&'static str> {
  match arena.node(node_id) {
    Node::From(item) => match &item.kind {
      FromKind::Relation(_) => None,
      FromKind::Function(expr) => expr_sequence_fn(arena, *expr),
      FromKind::Subquery(stmt_id) => stmt_sequence_fn(arena, *stmt_id),
      FromKind::Join(join) => from_sequence_fn(arena, *join),
      FromKind::Values(node) => node_sequence_fn(arena, *node),
      FromKind::RowsFrom(list) => node_list_sequence_fn(arena, *list),
      FromKind::Paren(inner) => from_sequence_fn(arena, *inner),
    },
    Node::Join(join) => from_sequence_fn(arena, join.left)
      .or_else(|| from_sequence_fn(arena, join.right))
      .or_else(|| join.on.and_then(|expr| expr_sequence_fn(arena, expr))),
    _ => None,
  }
}

/// Name of the first sequence-mutating call in one expression tree.
fn expr_sequence_fn(arena: &AstArena<'_>, id: ExprAstId) -> Option<&'static str> {
  match arena.expr(id) {
    Expr::ColumnRef { .. }
    | Expr::Literal { .. }
    | Expr::Param { .. }
    | Expr::NamedParam { .. }
    | Expr::Default { .. } => None,
    Expr::Unary { expr, .. }
    | Expr::IsNull { expr, .. }
    | Expr::IsBool { expr, .. }
    | Expr::IsPredicate { expr, .. }
    | Expr::Cast { expr, .. }
    | Expr::Field { expr, .. }
    | Expr::Collate { expr, .. } => expr_sequence_fn(arena, *expr),
    Expr::Binary { left, right, .. } => {
      expr_sequence_fn(arena, *left).or_else(|| expr_sequence_fn(arena, *right))
    }
    Expr::IsDistinct { expr, other, .. } => {
      expr_sequence_fn(arena, *expr).or_else(|| expr_sequence_fn(arena, *other))
    }
    Expr::Between {
      expr, low, high, ..
    } => expr_sequence_fn(arena, *expr)
      .or_else(|| expr_sequence_fn(arena, *low))
      .or_else(|| expr_sequence_fn(arena, *high)),
    Expr::InList { expr, value_li, .. } => {
      expr_sequence_fn(arena, *expr).or_else(|| node_list_sequence_fn(arena, *value_li))
    }
    Expr::InSubquery { expr, query, .. } => {
      expr_sequence_fn(arena, *expr).or_else(|| stmt_sequence_fn(arena, *query))
    }
    Expr::Quantified { expr, array, .. } => {
      expr_sequence_fn(arena, *expr).or_else(|| expr_sequence_fn(arena, *array))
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
    } => expr_sequence_fn(arena, *expr)
      .or_else(|| expr_sequence_fn(arena, *pattern))
      .or_else(|| escape.and_then(|expr| expr_sequence_fn(arena, expr))),
    Expr::Subscript {
      expr, lower, upper, ..
    } => expr_sequence_fn(arena, *expr)
      .or_else(|| lower.and_then(|expr| expr_sequence_fn(arena, expr)))
      .or_else(|| upper.and_then(|expr| expr_sequence_fn(arena, expr))),
    Expr::Func {
      name,
      arg_li,
      order_li,
      filter,
      over,
      ..
    } => func_call_sequence_name(arena, *name)
      .or_else(|| node_list_sequence_fn(arena, *arg_li))
      .or_else(|| node_list_sequence_fn(arena, *order_li))
      .or_else(|| filter.and_then(|expr| expr_sequence_fn(arena, expr)))
      .or_else(|| over.and_then(|node| node_sequence_fn(arena, node))),
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => operand
      .and_then(|expr| expr_sequence_fn(arena, expr))
      .or_else(|| node_list_sequence_fn(arena, *when_li))
      .or_else(|| else_expr.and_then(|expr| expr_sequence_fn(arena, expr))),
    Expr::Array {
      element_li, query, ..
    } => node_list_sequence_fn(arena, *element_li)
      .or_else(|| query.and_then(|stmt_id| stmt_sequence_fn(arena, stmt_id))),
    Expr::Row { element_li, .. } => node_list_sequence_fn(arena, *element_li),
    Expr::Subquery { query, .. } | Expr::Exists { query, .. } => stmt_sequence_fn(arena, *query),
    Expr::AtTimeZone { expr, zone, .. } => {
      expr_sequence_fn(arena, *expr).or_else(|| zone.and_then(|expr| expr_sequence_fn(arena, expr)))
    }
  }
}

/// Sequence-mutating built-in name of one function call's name list.
fn func_call_sequence_name(arena: &AstArena<'_>, name: NodeList) -> Option<&'static str> {
  let part_li = arena.list_slice(name);
  if part_li.len() >= 2 {
    let schema = match arena.node(part_li[part_li.len() - 2]) {
      Node::Ident(ident) => ident.as_str(),
      _ => return None,
    };
    if !schema.eq_ignore_ascii_case("pg_catalog") {
      return None;
    }
  }
  let last = *part_li.last()?;
  let Node::Ident(ident) = arena.node(last) else {
    return None;
  };
  if ident.as_str().eq_ignore_ascii_case("nextval") {
    Some("nextval")
  } else if ident.as_str().eq_ignore_ascii_case("setval") {
    Some("setval")
  } else {
    None
  }
}
