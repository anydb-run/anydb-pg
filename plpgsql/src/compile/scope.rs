//! Compile-time bindings, static type categories and the record-field pre-scan.

use anydb_base::{OidMap, OwnedDatum, SqlType};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{BlockAst, ExprAst, ExprKind, QueryAst, RaiseAst, SqlAst, SqlPiece, Stmt, Target},
  parse::infer_dynamic_out_col_li,
};

/// Coarse static category used only to choose native VM operators over the
/// host-expression escape hatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Ty {
  /// Unknown or compound type.
  #[default]
  Unknown,
  /// Boolean.
  Bool,
  /// Any integer, decimal or floating type.
  Numeric,
  /// Character, date/time, JSON and other text-shaped values.
  Text,
  /// A composite record.
  Record,
  /// A one-dimensional array.
  Array,
}

impl Ty {
  /// Projects a declared type name onto a category.
  pub(super) fn from_type_name(type_name: &str) -> Self {
    let lower = normalize_type_name(type_name);
    if has_array_suffix(&lower) {
      return Self::Array;
    }
    if is_record_normalized(&lower) {
      return Self::Record;
    }
    let base = strip_pg_catalog(&lower);
    match OidMap::sql_type_from_name(base) {
      Some(SqlType::Bool) => Self::Bool,
      Some(ty) if ty.is_array() => Self::Array,
      Some(SqlType::Oid | SqlType::Money) => Self::Numeric,
      Some(ty) if ty.is_numeric() => Self::Numeric,
      Some(_) => Self::Text,
      None => Self::Unknown,
    }
  }

  /// Whether the category is a numeric type.
  pub(super) fn is_numeric(self) -> bool {
    self == Self::Numeric
  }

  /// Whether arithmetic on this category must fall back to the host.
  pub(super) fn blocks_local_arith(self) -> bool {
    matches!(self, Self::Text | Self::Bool)
  }
}

/// One visible binding.
pub(crate) struct VarBind {
  /// Declared spelling.
  pub(super) name: String,
  /// Name of the VM variable the binding resolves to.
  pub(super) vm_name: LocalHipStr<'static>,
  /// Static category.
  pub(super) ty: Ty,
  /// Whether assignments are rejected.
  pub(super) constant: bool,
}

/// One lexical compile-time scope.
#[derive(Default)]
pub(crate) struct ScopeFrame {
  /// Bindings declared in this frame.
  pub(super) bind_li: Vec<VarBind>,
  /// Record-assignment markers installed by this frame.
  ///
  /// Each entry stores the previous mapping so `pop_scope` restores an outer
  /// record that an inner declaration shadowed.
  pub(super) record_flag_saved_li: Vec<(String, Option<LocalHipStr<'static>>)>,
}

fn normalize_type_name(type_name: &str) -> String {
  type_name.trim().to_ascii_lowercase()
}

fn strip_pg_catalog(lower: &str) -> &str {
  let trimmed = lower.trim();
  trimmed
    .strip_prefix("pg_catalog.")
    .map_or(trimmed, str::trim_start)
}

fn has_array_suffix(lower: &str) -> bool {
  let mut rest = lower.trim();
  let mut saw_bracket = false;
  while let Some(inner_base) = rest.strip_suffix(']') {
    let Some(open) = inner_base.rfind('[') else {
      break;
    };
    let bound = &inner_base[open + 1..];
    if !bound
      .chars()
      .all(|ch| ch.is_ascii_digit() || ch.is_ascii_whitespace())
    {
      break;
    }
    saw_bracket = true;
    rest = inner_base[..open].trim_end();
  }
  if saw_bracket {
    return !rest.is_empty();
  }
  rest
    .strip_suffix("array")
    .is_some_and(|prefix| prefix.ends_with(|ch: char| ch.is_ascii_whitespace()))
}

fn is_record_normalized(lower: &str) -> bool {
  if has_array_suffix(lower) {
    return false;
  }
  let base = strip_pg_catalog(lower);
  if base == "record" {
    return true;
  }
  base
    .strip_suffix("rowtype")
    .is_some_and(|prefix| prefix.trim_end().ends_with('%'))
}

/// Whether a declared type text names a composite record.
pub(super) fn is_record_type(type_name: &str) -> bool {
  let lower = normalize_type_name(type_name);
  is_record_normalized(&lower)
}

/// Collects `name.field` accesses so the record can be declared with a schema.
pub(super) fn record_field_li_map(body: &BlockAst) -> HashMap<String, Vec<String>> {
  let mut map = HashMap::new();
  collect_field_li_block(body, &mut map);
  map
}

/// Collects declared record variable names across every nested block.
pub(super) fn record_name_set(body: &BlockAst) -> HashSet<String> {
  let mut set = HashSet::new();
  collect_record_name_li_block(body, &mut set);
  set
}

/// Adds query output columns to record variables populated by `INTO` or `FOR`.
pub(super) fn add_query_field_li(
  body: &BlockAst,
  record_set: &HashSet<String>,
  map: &mut HashMap<String, Vec<String>>,
) {
  add_query_field_li_block(body, record_set, map);
}

fn push_field(map: &mut HashMap<String, Vec<String>>, name: &str, field: &str) {
  let key = name.to_ascii_lowercase();
  let field_li = map.entry(key).or_default();
  if !field_li.iter().any(|item| item.eq_ignore_ascii_case(field)) {
    field_li.push(field.to_owned());
  }
}

fn collect_field_li_block(block: &BlockAst, map: &mut HashMap<String, Vec<String>>) {
  for decl in &block.decl_li {
    if let Some(default) = &decl.default {
      collect_field_li_expr(default, map);
    }
  }
  for stmt in &block.stmt_li {
    collect_field_li_stmt(stmt, map);
  }
  for handler in &block.handler_li {
    for stmt in &handler.body {
      collect_field_li_stmt(stmt, map);
    }
  }
}

fn collect_field_li_stmt(stmt: &Stmt, map: &mut HashMap<String, Vec<String>>) {
  match stmt {
    Stmt::Assign { target, expr } => {
      collect_field_li_target(target, map);
      collect_field_li_expr(expr, map);
    }
    Stmt::Block(block) => collect_field_li_block(block, map),
    Stmt::If { branch_li, else_li } => {
      for (cond, body) in branch_li {
        collect_field_li_expr(cond, map);
        for stmt in body.iter() {
          collect_field_li_stmt(stmt, map);
        }
      }
      for stmt in else_li.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::Case {
      operand,
      when_li,
      else_li,
    } => {
      if let Some(operand) = operand {
        collect_field_li_expr(operand, map);
      }
      for (cond_li, body) in when_li.iter() {
        for cond in cond_li {
          collect_field_li_expr(cond, map);
        }
        for stmt in body.iter() {
          collect_field_li_stmt(stmt, map);
        }
      }
      for stmt in else_li.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::Loop { body, .. } => {
      for stmt in body.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::While { cond, body, .. } => {
      collect_field_li_expr(cond, map);
      for stmt in body.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::ForRange {
      lo, hi, step, body, ..
    } => {
      collect_field_li_expr(lo, map);
      collect_field_li_expr(hi, map);
      if let Some(step) = step {
        collect_field_li_expr(step, map);
      }
      for stmt in body.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::ForQuery {
      query,
      using_li,
      body,
      ..
    } => {
      if let Some(sql) = &query.sql {
        collect_field_li_expr(sql, map);
      }
      for expr in using_li.iter() {
        collect_field_li_expr(expr, map);
      }
      for stmt in body.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::Foreach { array, body, .. } => {
      collect_field_li_expr(array, map);
      for stmt in body.iter() {
        collect_field_li_stmt(stmt, map);
      }
    }
    Stmt::Exit { when, .. } | Stmt::Continue { when, .. } => {
      if let Some(when) = when {
        collect_field_li_expr(when, map);
      }
    }
    Stmt::Return(expr) | Stmt::ReturnNext(expr) => {
      if let Some(expr) = expr {
        collect_field_li_expr(expr, map);
      }
    }
    Stmt::ReturnQuery(query) => collect_field_li_sql(&query.stmt, map),
    Stmt::ReturnQueryExecute { sql, using_li } => {
      collect_field_li_expr(sql, map);
      for expr in using_li.iter() {
        collect_field_li_expr(expr, map);
      }
    }
    Stmt::Raise(raise) => collect_field_li_raise(raise, map),
    Stmt::Execute {
      sql,
      into,
      using_li,
    } => {
      collect_field_li_expr(sql, map);
      if let Some(into) = &into {
        for target in &into.target_li {
          collect_field_li_target(target, map);
        }
      }
      for expr in using_li.iter() {
        collect_field_li_expr(expr, map);
      }
    }
    Stmt::GetDiag { assign_li, .. } => {
      for (target, _) in assign_li {
        collect_field_li_target(target, map);
      }
    }
    Stmt::Perform(query) => collect_field_li_sql(&query.stmt, map),
    Stmt::Sql(sql) => collect_field_li_sql(sql, map),
    Stmt::Commit | Stmt::Rollback | Stmt::Null => {}
  }
}

fn collect_field_li_raise(raise: &RaiseAst, map: &mut HashMap<String, Vec<String>>) {
  if let Some(format) = &raise.format {
    collect_field_li_expr(format, map);
  }
  for expr in &raise.arg_li {
    collect_field_li_expr(expr, map);
  }
  for (_, expr) in &raise.option_li {
    collect_field_li_expr(expr, map);
  }
}

fn collect_field_li_sql(sql: &SqlAst, map: &mut HashMap<String, Vec<String>>) {
  for piece in &sql.piece_li {
    if let SqlPiece::Var {
      name,
      field: Some(field),
      ..
    } = piece
    {
      push_field(map, name, field);
    }
  }
  if let Some(into) = &sql.into {
    for target in &into.target_li {
      collect_field_li_target(target, map);
    }
  }
}

fn collect_field_li_target(target: &Target, map: &mut HashMap<String, Vec<String>>) {
  match target {
    Target::Field { base, field } => push_field(map, base, field),
    Target::Index { index, .. } => collect_field_li_expr(index, map),
    Target::Var(_) => {}
  }
}

fn collect_field_li_expr(root: &ExprAst, map: &mut HashMap<String, Vec<String>>) {
  let mut stack = vec![root];
  while let Some(expr) = stack.pop() {
    match &expr.kind {
      ExprKind::Field(base, field) => {
        if let ExprKind::Var(name) = &base.kind {
          push_field(map, name, field);
        } else {
          stack.push(base);
        }
      }
      ExprKind::Index(base, index) => {
        stack.push(index);
        stack.push(base);
      }
      ExprKind::Call(_, arg_li) | ExprKind::Array(arg_li) => {
        for arg in arg_li.iter().rev() {
          stack.push(arg);
        }
      }
      ExprKind::Query(sql) | ExprKind::Exists(sql) => collect_field_li_sql(sql, map),
      ExprKind::Unary(_, inner)
      | ExprKind::Cast(inner, _)
      | ExprKind::IsNull(inner, _)
      | ExprKind::IsTruth(inner, ..) => {
        stack.push(inner);
      }
      ExprKind::Binary(_, lhs, rhs) => {
        stack.push(rhs);
        stack.push(lhs);
      }
      ExprKind::InList(inner, list, _) => {
        for item in list.iter().rev() {
          stack.push(item);
        }
        stack.push(inner);
      }
      ExprKind::Between(inner, lo, hi, _) => {
        stack.push(hi);
        stack.push(lo);
        stack.push(inner);
      }
      ExprKind::Like { expr, pattern, .. } => {
        stack.push(pattern);
        stack.push(expr);
      }
      ExprKind::Case {
        operand,
        when_li,
        else_expr,
      } => {
        if let Some(else_expr) = else_expr {
          stack.push(else_expr);
        }
        for (cond, result) in when_li.iter().rev() {
          stack.push(result);
          stack.push(cond);
        }
        if let Some(operand) = operand {
          stack.push(operand);
        }
      }
      ExprKind::Const(_) | ExprKind::Var(_) | ExprKind::Arg(_) => {}
    }
  }
}

fn collect_record_name_li_block(block: &BlockAst, set: &mut HashSet<String>) {
  for decl in &block.decl_li {
    if is_record_type(&decl.type_name) {
      set.insert(decl.name.to_ascii_lowercase());
    }
  }
  for stmt in &block.stmt_li {
    collect_record_name_li_stmt(stmt, set);
  }
  for handler in &block.handler_li {
    for stmt in &handler.body {
      collect_record_name_li_stmt(stmt, set);
    }
  }
}

fn collect_record_name_li_stmt(stmt: &Stmt, set: &mut HashSet<String>) {
  match stmt {
    Stmt::Block(block) => collect_record_name_li_block(block, set),
    Stmt::If { branch_li, else_li } => {
      for (_, body) in branch_li {
        for stmt in body.iter() {
          collect_record_name_li_stmt(stmt, set);
        }
      }
      for stmt in else_li.iter() {
        collect_record_name_li_stmt(stmt, set);
      }
    }
    Stmt::Case {
      when_li, else_li, ..
    } => {
      for (_, body) in when_li.iter() {
        for stmt in body.iter() {
          collect_record_name_li_stmt(stmt, set);
        }
      }
      for stmt in else_li.iter() {
        collect_record_name_li_stmt(stmt, set);
      }
    }
    Stmt::Loop { body, .. } => {
      for stmt in body {
        collect_record_name_li_stmt(stmt, set);
      }
    }
    Stmt::While { body, .. } | Stmt::ForRange { body, .. } | Stmt::Foreach { body, .. } => {
      for stmt in body.iter() {
        collect_record_name_li_stmt(stmt, set);
      }
    }
    Stmt::ForQuery { rec, body, .. } => {
      set.insert(rec.to_ascii_lowercase());
      for stmt in body.iter() {
        collect_record_name_li_stmt(stmt, set);
      }
    }
    _ => {}
  }
}

fn add_query_field_li_block(
  block: &BlockAst,
  record_set: &HashSet<String>,
  map: &mut HashMap<String, Vec<String>>,
) {
  for stmt in &block.stmt_li {
    add_query_field_li_stmt(stmt, record_set, map);
  }
  for handler in &block.handler_li {
    for stmt in &handler.body {
      add_query_field_li_stmt(stmt, record_set, map);
    }
  }
}

fn add_query_field_li_stmt(
  stmt: &Stmt,
  record_set: &HashSet<String>,
  map: &mut HashMap<String, Vec<String>>,
) {
  match stmt {
    Stmt::Block(block) => add_query_field_li_block(block, record_set, map),
    Stmt::If { branch_li, else_li } => {
      for (_, body) in branch_li {
        for stmt in body.iter() {
          add_query_field_li_stmt(stmt, record_set, map);
        }
      }
      for stmt in else_li.iter() {
        add_query_field_li_stmt(stmt, record_set, map);
      }
    }
    Stmt::Case {
      when_li, else_li, ..
    } => {
      for (_, body) in when_li.iter() {
        for stmt in body.iter() {
          add_query_field_li_stmt(stmt, record_set, map);
        }
      }
      for stmt in else_li.iter() {
        add_query_field_li_stmt(stmt, record_set, map);
      }
    }
    Stmt::Loop { body, .. } => {
      for stmt in body {
        add_query_field_li_stmt(stmt, record_set, map);
      }
    }
    Stmt::While { body, .. } | Stmt::ForRange { body, .. } | Stmt::Foreach { body, .. } => {
      for stmt in body.iter() {
        add_query_field_li_stmt(stmt, record_set, map);
      }
    }
    Stmt::ForQuery {
      rec, query, body, ..
    } => {
      add_query_col_li(rec.as_str(), query, map);
      for stmt in body.iter() {
        add_query_field_li_stmt(stmt, record_set, map);
      }
    }
    Stmt::Sql(sql) => add_sql_into_col_li(sql, record_set, map),
    Stmt::Execute { sql, into, .. } => {
      let Some(into) = &into else {
        return;
      };
      // A constant dynamic statement still reveals its own column list, so a
      // record declared for it does not have to carry every branch's fields.
      let inferred = match &sql.kind {
        ExprKind::Const(OwnedDatum::Text(text)) => {
          infer_dynamic_out_col_li(text.as_str()).unwrap_or_default()
        }
        _ => Vec::new(),
      };
      for target in &into.target_li {
        if let Target::Var(name) = target
          && record_set.contains(&name.to_ascii_lowercase())
        {
          map.entry(name.to_ascii_lowercase()).or_default();
          for col in &inferred {
            push_field(map, name.as_str(), col);
          }
        }
      }
    }
    _ => {}
  }
}

fn add_query_col_li(rec: &str, query: &QueryAst, map: &mut HashMap<String, Vec<String>>) {
  for col in &query.stmt.out_col_li {
    push_field(map, rec, col);
  }
}

fn add_sql_into_col_li(
  sql: &SqlAst,
  record_set: &HashSet<String>,
  map: &mut HashMap<String, Vec<String>>,
) {
  let Some(into) = &sql.into else {
    return;
  };
  if into.target_li.len() != 1 {
    return;
  }
  let Target::Var(name) = &into.target_li[0] else {
    return;
  };
  let key = name.to_ascii_lowercase();
  if !record_set.contains(&key) {
    return;
  }
  for col in &sql.out_col_li {
    push_field(map, name.as_str(), col);
  }
}

/// Convenience for building a `LocalHipStr` variable name.
pub(super) fn vm_name(name: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(name.to_owned())
}
