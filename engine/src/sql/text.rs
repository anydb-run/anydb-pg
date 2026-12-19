//! SQL text classification and keyword helpers.

use anydb_expr::{ExprId, ExprNode, FuncId as ExprFuncId};
use anydb_pg_parser::{
  AstArena, CopyValue, Distinct, Expr, ExprAstId, FromKind, GroupingSet, Limit, Literal, Node,
  NodeId, NodeList, SelectStmt, SetExpr, Stmt, StmtId, TransactionKind,
};
use anydb_plan::{PlanIr, PlanNode, SequenceCallKind, StmtKind};

use super::*;

/// Strips SQL line comments (`--`) and nested block comments (`/* ... */`)
/// while preserving `'...'`, `"..."` and `$tag$...$tag$` literals intact.
pub(super) fn strip_comment(sql: &str) -> Cow<'_, str> {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return Cow::Borrowed(sql);
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
        idx += 2;
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
        idx += 2;
        if block_depth == 0 {
          out.push(' ');
        }
      } else {
        idx += 1;
      }
      continue;
    }

    if let Some(tag) = dollar_tag {
      if raw[idx] == b'$' && sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }

    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }

    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }

    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < raw.len() && raw[idx] != b'\n' {
        idx += 1;
      }
      if idx < raw.len() {
        out.push('\n');
        idx += 1;
      }
      continue;
    }

    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      idx += 2;
      continue;
    }

    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }

    if raw[idx] == b'\'' {
      in_single = true;
      in_escape_single = false;
      out.push('\'');
      idx += 1;
      continue;
    }

    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }

    if raw[idx] == b'$'
      && let Some(end) = util::parse_dollar_tag(&sql[idx..])
    {
      let tag = &sql[idx..idx + end];
      out.push_str(tag);
      idx += end;
      dollar_tag = Some(tag);
      continue;
    }

    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  Cow::Owned(out)
}

pub(super) fn split_statement(sql: &str) -> Vec<&str> {
  if let Ok(parsed) = parse(sql)
    && !parsed.stmt_li.is_empty()
  {
    let mut out: Vec<&str> = parsed
      .stmt_li
      .iter()
      .map(|id| parsed.stmt(*id).span().slice(sql).trim())
      .filter(|text| !text.is_empty())
      .collect();
    if out.is_empty() {
      out.push("");
    }
    return out;
  }
  let mut out: Vec<&str> = util::split_top_level(sql, ';')
    .into_iter()
    .map(str::trim)
    .filter(|text| !text.is_empty())
    .collect();
  if out.is_empty() {
    out.push("");
  }
  out
}

pub(crate) fn clean_ident(text: &str) -> String {
  let text = text.trim().trim_matches('"');
  text
    .rsplit('.')
    .next()
    .unwrap_or(text)
    .trim_matches('"')
    .to_owned()
}

/// Extracts the language name of a `CREATE FUNCTION` / `PROCEDURE` AST node.
pub(super) fn function_def_is_plpgsql(
  arena: &AstArena<'_>,
  def: &anydb_pg_parser::FunctionDef,
  src: &str,
) -> bool {
  let lang = arena
    .list_slice(def.language)
    .last()
    .and_then(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.name.as_str()),
      Node::Expr(Expr::Literal { span, .. }) => Some(span.slice(src).trim_matches('\'')),
      _ => None,
    });
  lang.is_some_and(|l| l.eq_ignore_ascii_case("plpgsql"))
}

/// Joins an AST identifier list as a dot-separated qualified name.
pub(super) fn dotted_ident_name(arena: &AstArena<'_>, list: NodeList) -> Option<String> {
  let mut parts: Vec<&str> = Vec::new();
  for &id in arena.list_slice(list) {
    let Node::Ident(ident) = arena.node(id) else {
      return None;
    };
    parts.push(ident.as_str());
  }
  (!parts.is_empty()).then(|| parts.join("."))
}

/// Extracts `(function_name_nodes, arg_nodes)` when `stmt_id` is a simple
/// top-level `SELECT [schema.]fn(args...)` routine call.
pub(super) fn select_call_target<'a>(
  parsed: &'a Parsed<'a>,
  stmt_id: StmtId,
) -> Option<(NodeList, NodeList)> {
  let Stmt::Select(select) = parsed.stmt(stmt_id) else {
    return None;
  };
  if select.with.is_some()
    || !parsed.arena.list_slice(select.order_li).is_empty()
    || select.limit.is_some()
    || select.offset.is_some()
    || select.fetch.is_some()
    || !parsed.arena.list_slice(select.locking_li).is_empty()
  {
    return None;
  }
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return None;
  };
  if !matches!(core.distinct, Distinct::All)
    || core.into.is_some()
    || !parsed.arena.list_slice(core.from_li).is_empty()
    || core.where_clause.is_some()
    || !parsed.arena.list_slice(core.group_li).is_empty()
    || core.having.is_some()
    || !parsed.arena.list_slice(core.window_li).is_empty()
    || core.qualify.is_some()
  {
    return None;
  }
  let [target_id] = parsed.arena.list_slice(core.target_li) else {
    return None;
  };
  let Node::Target(target) = parsed.arena.node(*target_id) else {
    return None;
  };
  if target.alias.is_some() {
    return None;
  }
  let Expr::Func {
    name,
    arg_li,
    distinct,
    variadic,
    order_li,
    filter,
    over,
    ..
  } = parsed.arena.expr(target.expr)
  else {
    return None;
  };
  if *distinct
    || *variadic
    || !parsed.arena.list_slice(*order_li).is_empty()
    || filter.is_some()
    || over.is_some()
  {
    return None;
  }
  Some((*name, *arg_li))
}

/// Whether `stmt_id` is handled by the Tier-2 / PL/pgSQL dispatcher.
pub(super) fn is_tier2_stmt(parsed: &Parsed<'_>, stmt_id: StmtId, src: &str) -> bool {
  match parsed.stmt(stmt_id) {
    Stmt::Do(_) | Stmt::Call(_) | Stmt::Listen(_) | Stmt::Unlisten(_) | Stmt::Notify(_) => true,
    Stmt::Create(create) => match &create.object {
      CreateObject::Function(def) => function_def_is_plpgsql(&parsed.arena, def, src),
      _ => false,
    },
    Stmt::Select(_) => select_call_target(parsed, stmt_id).is_some(),
    _ => false,
  }
}

/// Whether `text` parses into a Tier-2 / PL/pgSQL candidate statement.
pub(super) fn is_tier2_candidate(text: &str) -> bool {
  let Ok(parsed) = parse(text) else {
    return false;
  };
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return false;
  };
  is_tier2_stmt(&parsed, stmt_id, text)
}

/// Whether `stmt` is handled by the DDL dispatcher.
pub(super) fn is_ddl_stmt(stmt: &Stmt<'_>) -> bool {
  matches!(
    stmt,
    Stmt::Create(_)
      | Stmt::Alter(_)
      | Stmt::Drop(_)
      | Stmt::Grant(_)
      | Stmt::ReassignOwned(_)
      | Stmt::Truncate(_)
      | Stmt::RefreshMaterializedView(_)
  )
}

pub(super) fn is_query_or_dml_plan(plan: &PlanIr) -> bool {
  matches!(
    plan.stmt_kind(),
    StmtKind::Select
      | StmtKind::Insert
      | StmtKind::Update
      | StmtKind::Delete
      | StmtKind::Merge
      | StmtKind::Copy
  )
}

/// Whether `stmt_id` or one of its common table expressions mutates data.
pub(super) fn ast_writes(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(_)
    | Stmt::Update(_)
    | Stmt::Delete(_)
    | Stmt::Merge(_)
    | Stmt::Create(_)
    | Stmt::Alter(_)
    | Stmt::Drop(_)
    | Stmt::Truncate(_)
    | Stmt::Grant(_)
    | Stmt::ReassignOwned(_)
    | Stmt::Do(_)
    | Stmt::Call(_)
    | Stmt::Comment(_)
    | Stmt::Vacuum(_)
    | Stmt::Analyze(_)
    | Stmt::Reindex(_)
    | Stmt::Cluster(_) => true,
    Stmt::Copy(copy) => copy.direction == CopyDirection::From,
    Stmt::Select(select) => {
      !parsed.arena.list_slice(select.locking_li).is_empty()
        || select.with.as_ref().is_some_and(|with| {
          parsed
            .arena
            .list_slice(with.cte_li)
            .iter()
            .any(|&node| match parsed.arena.node(node) {
              Node::Cte(cte) => ast_writes(parsed, cte.query),
              _ => false,
            })
        })
    }
    Stmt::Explain(explain) => {
      explain_analyzes(&parsed.arena, explain.option_li)
        && ast_writes(parsed, explain.query)
    }
    _ => false,
  }
}

/// Why one statement violates the read-only transaction contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadOnlyViolation {
  /// The statement mutates data or runs a data-modifying CTE.
  Write,
  /// The statement requests row-level locking.
  RowLock,
  /// The statement calls a sequence-mutating function.
  Sequence(&'static str),
}

/// Returns the read-only violation of one parsed statement, if any.
pub(super) fn ast_read_only_violation(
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
pub(super) fn plan_read_only_violation(plan: &PlanIr) -> Option<ReadOnlyViolation> {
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
fn explain_analyzes(arena: &AstArena<'_>, option_li: NodeList) -> bool {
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
    Node::Assign(assign) => expr_sequence_fn(arena, assign.target)
      .or_else(|| expr_sequence_fn(arena, assign.value)),
    Node::FuncArg(arg) => arg
      .default
      .and_then(|expr| expr_sequence_fn(arena, expr)),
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
    SetExpr::SetOp { left, right, .. } => node_sequence_fn(arena, *left)
      .or_else(|| node_sequence_fn(arena, *right)),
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
    Expr::AtTimeZone { expr, zone, .. } => expr_sequence_fn(arena, *expr)
      .or_else(|| zone.and_then(|expr| expr_sequence_fn(arena, expr))),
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

/// Extracts an isolation level from parsed transaction-mode AST nodes.
pub(super) fn isolation_of_nodes(
  arena: &AstArena<'_>,
  mode_li: NodeList,
) -> PgResult<IsolationLevel> {
  let words = mode_word_li(arena, mode_li);
  for idx in 0..words.len() {
    let cur = words[idx].as_str();
    if cur.eq_ignore_ascii_case("serializable") {
      return Ok(IsolationLevel::Serializable);
    }
    if cur.eq_ignore_ascii_case("repeatable")
      && words
        .get(idx + 1)
        .is_some_and(|next| next.eq_ignore_ascii_case("read"))
    {
      return Ok(IsolationLevel::RepeatableRead);
    }
    if cur.eq_ignore_ascii_case("read")
      && words
        .get(idx + 1)
        .is_some_and(|next| next.eq_ignore_ascii_case("committed"))
    {
      return Ok(IsolationLevel::ReadCommitted);
    }
    if cur.eq_ignore_ascii_case("read")
      && words
        .get(idx + 1)
        .is_some_and(|next| next.eq_ignore_ascii_case("uncommitted"))
    {
      // PostgreSQL accepts the standard level and promotes it to read committed.
      return Ok(IsolationLevel::ReadCommitted);
    }
  }
  Err(pg_error(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    "invalid value for parameter \"transaction_isolation\"",
  ))
}

/// Parses an isolation level from a GUC text value.
pub(super) fn isolation_of_text(value: &str) -> PgResult<IsolationLevel> {
  let words: Vec<&str> = value.split_whitespace().collect();
  if let [single] = words.as_slice()
    && single.eq_ignore_ascii_case("serializable")
  {
    return Ok(IsolationLevel::Serializable);
  }
  if let [first, second] = words.as_slice() {
    if first.eq_ignore_ascii_case("repeatable") && second.eq_ignore_ascii_case("read") {
      return Ok(IsolationLevel::RepeatableRead);
    }
    if first.eq_ignore_ascii_case("read")
      && (second.eq_ignore_ascii_case("committed") || second.eq_ignore_ascii_case("uncommitted"))
    {
      return Ok(IsolationLevel::ReadCommitted);
    }
  }
  Err(pg_error(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    "invalid value for parameter \"transaction_isolation\"",
  ))
}

/// Collects identifier and string-literal words from an AST node list.
pub(super) fn mode_word_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    match arena.node(id) {
      Node::Ident(ident) => out.push(ident.as_str().to_owned()),
      Node::Expr(Expr::Literal {
        lit: Literal::String { value, .. },
        ..
      }) => out.push(value.to_string()),
      _ => {}
    }
  }
  out
}

/// Extracts the read-only flag from parsed transaction-mode words.
pub(super) fn transaction_mode_read_only(
  arena: &AstArena<'_>,
  mode_li: NodeList,
) -> Option<bool> {
  let words = mode_word_li(arena, mode_li);
  words.windows(2).find_map(|win| {
    if !win[0].eq_ignore_ascii_case("read") {
      return None;
    }
    if win[1].eq_ignore_ascii_case("only") {
      Some(true)
    } else if win[1].eq_ignore_ascii_case("write") {
      Some(false)
    } else {
      None
    }
  })
}

/// Whether `sql` ends or aborts the current transaction block.
pub(super) fn is_txn_control_sql(sql: &str) -> bool {
  let Ok(parsed) = parse(sql) else {
    return false;
  };
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return false;
  };
  matches!(
    parsed.stmt(stmt_id),
    Stmt::Transaction(txn)
      if matches!(
        txn.kind,
        TransactionKind::Commit
          | TransactionKind::CommitPrepared
          | TransactionKind::Rollback
          | TransactionKind::RollbackPrepared
      )
  )
}

pub(super) fn no_txn_diag(command: &str) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
    format!("{command} can only be used in transaction blocks"),
  )
}

pub(super) fn failed_txn_diag() -> Box<PgDiag> {
  pg_error(
    "25P02",
    "current transaction is aborted, commands ignored until end of transaction block",
  )
}

pub(super) fn parse_bool_text(value: &str) -> PgResult<bool> {
  match value.trim().to_ascii_lowercase().as_str() {
    "on" | "true" | "1" | "yes" => Ok(true),
    "off" | "false" | "0" | "no" => Ok(false),
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid boolean value \"{value}\""),
    )),
  }
}

pub(super) fn is_timeout_guc(key: &str) -> bool {
  matches!(
    key,
    GUC_STMT | GUC_TXN | GUC_LOCK | GUC_IDLE_SESSION | GUC_IDLE_TXN
  )
}
