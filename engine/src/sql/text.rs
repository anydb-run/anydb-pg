//! SQL text classification and keyword helpers.

use anydb_pg_parser::{
  AstArena, Distinct, Expr, Literal, Node, NodeList, SetExpr, Stmt, StmtId, TransactionKind,
};
use anydb_plan::{PlanIr, StmtKind};

use super::*;

mod read_only;

use read_only::explain_analyzes;
pub(super) use read_only::{ReadOnlyViolation, ast_read_only_violation, plan_read_only_violation};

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
