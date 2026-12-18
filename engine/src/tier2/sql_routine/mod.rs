//! Parser helpers for SQL-language routine definitions.

use super::*;

/// Parses one `CREATE FUNCTION ... LANGUAGE sql` statement using `default_schema`
/// when the function name is unqualified.
pub(crate) fn sql_routine_from_source_in(src: &str, default_schema: &str) -> Option<SqlRoutine> {
  let parsed = parse_pg(src).ok()?;
  let stmt_id = *parsed.stmt_li.first()?;
  let Stmt::Create(create) = parsed.stmt(stmt_id) else {
    return None;
  };
  let CreateObject::Function(def) = &create.object else {
    return None;
  };
  sql_routine_from_def(&parsed.arena, def, src, default_schema)
}

fn sql_routine_from_def(
  arena: &AstArena<'_>,
  def: &FunctionDef,
  src: &str,
  default_schema: &str,
) -> Option<SqlRoutine> {
  let language = node_list_name(arena, def.language)?;
  if !language.eq_ignore_ascii_case("sql") {
    return None;
  }
  let (schema_opt, name) = node_list_schema_name(arena, def.name)?;
  let schema = schema_opt.unwrap_or_else(|| default_schema.to_ascii_lowercase());
  let mut arg_name_li = Vec::new();
  let mut arg_ty_li = Vec::new();
  let mut arg_elem_ty_li = Vec::new();
  for &arg_id in arena.list_slice(def.arg_li) {
    let Node::FuncArg(arg) = arena.node(arg_id) else {
      continue;
    };
    if arg
      .mode
      .as_ref()
      .is_some_and(|mode| mode.name.as_str().eq_ignore_ascii_case("out"))
    {
      continue;
    }
    arg_name_li.push(
      arg
        .name
        .as_ref()
        .map(|ident| ident.name.as_str().to_ascii_lowercase())
        .unwrap_or_default(),
    );
    let (ty, elem) = type_and_elem_of_node(arena, arg.type_name, src);
    arg_ty_li.push(ty);
    arg_elem_ty_li.push(elem);
  }
  let (ret_ty, ret_elem_ty) = def.return_type.map_or((SqlType::Text, None), |id| {
    type_and_elem_of_node(arena, id, src)
  });
  let out_col_li = if def.returns_set && def.return_type.is_none() {
    parse_returns_table_col(src)
  } else {
    Vec::new()
  };
  let expr_id = def.body?;
  let body = match arena.expr(expr_id) {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => value.as_str().to_owned(),
    expr => expr.span().slice(src).trim().to_owned(),
  };
  let mut exec_body = if starts_with_statement_keyword(&body) {
    normalize_sql_func_param(&body, &name, &arg_name_li)
  } else {
    format!(
      "SELECT {}",
      normalize_sql_func_param(&body, &name, &arg_name_li)
    )
  };
  // A set-returning body written as `SELECT srf(...)` becomes the equivalent
  // `SELECT * FROM srf(...)`, while plain `SELECT 1` without `FROM` stays intact.
  if def.returns_set
    && exec_body
      .get(..7)
      .is_some_and(|head| head.eq_ignore_ascii_case("select "))
    && is_fromless_srf_select(&exec_body)
  {
    let projection = exec_body[7..].trim();
    if !projection.is_empty() {
      exec_body = format!("SELECT * FROM {projection}");
    }
  }
  let volatile = match def.volatility {
    0 => 'i',
    1 => 's',
    _ => 'v',
  };
  Some(SqlRoutine {
    schema,
    name,
    arg_name_li,
    arg_ty_li,
    arg_elem_ty_li,
    ret_ty,
    ret_elem_ty,
    out_col_li,
    returns_set: def.returns_set,
    strict: def.strict,
    security_definer: def.security_definer,
    volatile,
    body,
    exec_body,
    src: src.to_owned(),
  })
}

pub(crate) fn pl_sig_key_in(func: &CompiledFunction, default_schema: &str) -> FuncSigKey {
  let lower = func.name.to_ascii_lowercase();
  let (schema, name) = match lower.split_once('.') {
    Some((s, n)) => (s.to_owned(), n.to_owned()),
    None => (default_schema.to_ascii_lowercase(), lower),
  };
  let arg_ty_li = func
    .param_li
    .iter()
    .filter(|p| p.mode.is_input())
    .map(|p| {
      // Catalog types outside the static map are stored as text.
      resolve_exact_type_and_elem(&p.type_name).unwrap_or((SqlType::Text, None))
    })
    .collect();
  FuncSigKey {
    schema,
    name,
    arg_ty_li,
  }
}

/// Picks the closest matching SQL routine overload for `arity` and optional `arg_li`.
pub(crate) fn pick_best_sql_overload<'a>(
  cand_li: &[&'a SqlRoutine],
  arity: usize,
  arg_li: Option<&[OwnedDatum]>,
) -> Option<&'a SqlRoutine> {
  let mut best: Option<(u32, &'a SqlRoutine)> = None;
  for &routine in cand_li {
    if routine.returns_set || routine.arg_ty_li.len() != arity {
      continue;
    }
    let Some(args) = arg_li else {
      return Some(routine);
    };
    let mut score = 0_u32;
    let mut matched = true;
    for (arg, (param_ty, elem_ty)) in args
      .iter()
      .zip(routine.arg_ty_li.iter().zip(&routine.arg_elem_ty_li))
    {
      let Some(part) = score_arg_type_match(arg, *param_ty, *elem_ty) else {
        matched = false;
        break;
      };
      score = score.saturating_add(part);
    }
    if matched
      && best
        .as_ref()
        .is_none_or(|(best_score, _)| score > *best_score)
    {
      best = Some((score, routine));
    }
  }
  best.map(|(_, routine)| routine)
}

/// Picks the closest matching PL/pgSQL overload for `arg_li`.
pub(crate) fn pick_best_pl_overload(
  cand_li: &[(&FuncSigKey, &CompiledFunction)],
  arg_li: &[OwnedDatum],
) -> Option<(FuncSigKey, CompiledFunction)> {
  let mut best: Option<(u32, FuncSigKey, CompiledFunction)> = None;
  for &(key, func) in cand_li {
    let Some(score) = score_pl_overload(key, func, arg_li) else {
      continue;
    };
    if best
      .as_ref()
      .is_none_or(|(best_score, ..)| score > *best_score)
    {
      best = Some((score, key.clone(), func.clone()));
    }
  }
  best.map(|(_, key, func)| (key, func))
}

fn score_pl_overload(
  key: &FuncSigKey,
  func: &CompiledFunction,
  arg_li: &[OwnedDatum],
) -> Option<u32> {
  let req = func.required_cnt();
  let max = func.input_cnt();
  if arg_li.len() < req || arg_li.len() > max {
    return None;
  }
  let mut score = if arg_li.len() == max { 10_u32 } else { 0_u32 };
  for (arg, (param_ty, elem_ty)) in arg_li.iter().zip(key.arg_ty_li.iter()) {
    let part = score_arg_type_match(arg, *param_ty, *elem_ty)?;
    score = score.saturating_add(part);
  }
  Some(score)
}

fn score_arg_type_match(
  arg: &OwnedDatum,
  param_ty: SqlType,
  elem_ty: Option<SqlType>,
) -> Option<u32> {
  if arg.is_null() {
    return Some(1);
  }
  if let OwnedDatum::Array(arr) = arg {
    if param_ty != SqlType::AnyArray && param_ty != SqlType::Any {
      return None;
    }
    return Some(match elem_ty {
      Some(elem) if elem == arr.as_ref().elem_type() => 4,
      Some(_) => 2,
      None => 3,
    });
  }
  let Some(arg_ty) = arg.sql_type() else {
    return (param_ty == SqlType::Any || param_ty == SqlType::Unknown).then_some(1);
  };
  if arg_ty == param_ty {
    return Some(4);
  }
  if matches!(
    param_ty,
    SqlType::Any | SqlType::Unknown | SqlType::AnyElement | SqlType::AnyNonArray
  ) {
    return Some(1);
  }
  let is_int = |t: SqlType| {
    matches!(
      t,
      SqlType::Int1
        | SqlType::Int2
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Int128
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Uint8
        | SqlType::Uint128
        | SqlType::Oid
        | SqlType::Xid
    )
  };
  let is_float = |t: SqlType| matches!(t, SqlType::Float4 | SqlType::Float8 | SqlType::Numeric);
  let is_text = |t: SqlType| {
    matches!(
      t,
      SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name
    )
  };
  if is_int(arg_ty) && is_int(param_ty) {
    return Some(3);
  }
  if is_float(arg_ty) && is_float(param_ty) {
    return Some(3);
  }
  if is_int(arg_ty) && is_float(param_ty) {
    return Some(2);
  }
  if is_text(arg_ty) && is_text(param_ty) {
    return Some(3);
  }
  if is_text(arg_ty)
    && matches!(
      param_ty,
      SqlType::Json
        | SqlType::Jsonb
        | SqlType::Uuid
        | SqlType::Date
        | SqlType::Time
        | SqlType::TimeTz
        | SqlType::Timestamp
        | SqlType::TimestampTz
        | SqlType::Interval
        | SqlType::Bytea
        | SqlType::Inet
        | SqlType::Cidr
    )
  {
    return Some(2);
  }
  None
}

pub(crate) fn sig_args_match(
  stored: &[(SqlType, Option<SqlType>)],
  target: &[(SqlType, Option<SqlType>)],
) -> bool {
  stored.len() == target.len()
    && stored
      .iter()
      .zip(target)
      .all(|((s_ty, s_elem), (t_ty, t_elem))| {
        s_ty == t_ty && (s_elem == t_elem || s_elem.is_none() || t_elem.is_none())
      })
}

fn is_fromless_srf_select(sql: &str) -> bool {
  let Ok(parsed) = parse_pg(sql) else {
    return false;
  };
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return false;
  };
  let Stmt::Select(select) = parsed.stmt(stmt_id) else {
    return false;
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return false;
  };
  if !core.from_li.is_empty() {
    return false;
  }
  let target_li = parsed.arena.list_slice(core.target_li);
  if target_li.len() != 1 {
    return false;
  }
  let Node::Target(target) = parsed.arena.node(target_li[0]) else {
    return false;
  };
  let Expr::Func { name, .. } = parsed.arena.expr(target.expr) else {
    return false;
  };
  let Some(fn_name) = node_list_name(&parsed.arena, *name) else {
    return false;
  };
  let lower = fn_name.to_ascii_lowercase();
  FuncId::from_name(&lower).is_none() && !anydb_pg_binder::is_sys_func_name(&lower)
}

fn parse_returns_table_col(src: &str) -> Vec<(String, SqlType)> {
  let lower = src.to_ascii_lowercase();
  let Some(pos) = lower.find("returns table") else {
    return Vec::new();
  };
  let tail = &src[pos + 13..];
  let Some(open) = tail.find('(') else {
    return Vec::new();
  };
  let mut depth = 0_u32;
  let mut close = None;
  for (idx, b) in tail.as_bytes().iter().enumerate().skip(open) {
    match b {
      b'(' => depth += 1,
      b')' => {
        depth -= 1;
        if depth == 0 {
          close = Some(idx);
          break;
        }
      }
      _ => {}
    }
  }
  let Some(close) = close else {
    return Vec::new();
  };
  let inner = &tail[open + 1..close];
  split_top_level(inner, ',')
    .into_iter()
    .filter_map(|part| {
      let mut token_li = part.split_whitespace();
      let col = token_li.next()?.trim_matches('"').to_ascii_lowercase();
      let ty_text: String = token_li.collect::<Vec<_>>().join(" ");
      if col.is_empty() || ty_text.is_empty() {
        return None;
      }
      // Catalog types outside the static map are stored as text.
      let (ty, _) = resolve_exact_type_and_elem(&ty_text).unwrap_or((SqlType::Text, None));
      Some((col, ty))
    })
    .collect()
}

/// Replaces unbound named parameters in `body` with `$1..$N`, skipping literals,
/// comments, `AS alias`, implicit column aliases, unrelated `qual.col`, `::type`,
/// and function calls, while resolving `func_name.param` qualified parameter names.
fn normalize_sql_func_param(body: &str, func_name: &str, arg_name_li: &[String]) -> String {
  if arg_name_li.is_empty() || arg_name_li.iter().all(String::is_empty) {
    return body.to_owned();
  }
  let bytes = body.as_bytes();
  let mut out = String::with_capacity(body.len());
  let mut idx = 0_usize;
  let mut prev_was_as = false;
  let mut prev_non_ws = 0_u8;
  let mut prev_prev_non_ws = 0_u8;
  let mut prev_expr_ended = false;
  let mut last_ident: Option<(&str, usize, bool)> = None;

  while idx < bytes.len() {
    let b = bytes[idx];
    if b == b'-' && bytes.get(idx + 1) == Some(&b'-') {
      let end = body[idx..].find('\n').map_or(bytes.len(), |off| idx + off);
      out.push_str(&body[idx..end]);
      idx = end;
      continue;
    }
    if b == b'/' && bytes.get(idx + 1) == Some(&b'*') {
      let mut cursor = idx + 2;
      let mut depth = 1_u32;
      while cursor < bytes.len() && depth > 0 {
        if bytes[cursor] == b'/' && bytes.get(cursor + 1) == Some(&b'*') {
          depth = depth.saturating_add(1);
          cursor += 2;
        } else if bytes[cursor] == b'*' && bytes.get(cursor + 1) == Some(&b'/') {
          depth -= 1;
          cursor += 2;
        } else {
          cursor += 1;
        }
      }
      out.push_str(&body[idx..cursor]);
      idx = cursor;
      continue;
    }
    if (b == b'e' || b == b'E')
      && bytes.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !is_ident_part(bytes[idx - 1]))
    {
      let end = escape_single_quoted_end(body, idx + 2);
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'\'';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'\'' {
      let end = quoted_end(bytes, idx, b'\'');
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'\'';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'"' {
      let end = quoted_end(bytes, idx, b'"');
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'"';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'$' {
      let mut cursor = idx + 1;
      while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
        cursor += 1;
      }
      if cursor > idx + 1 {
        out.push_str(&body[idx..cursor]);
        idx = cursor;
        prev_was_as = false;
        prev_prev_non_ws = prev_non_ws;
        prev_non_ws = b'0';
        prev_expr_ended = true;
        last_ident = None;
        continue;
      }
      if let Some(tag_len) = parse_dollar_tag(&body[idx..]) {
        let tag = &bytes[idx..idx + tag_len];
        let mut cursor = idx + tag_len;
        while cursor + tag.len() <= bytes.len() {
          if &bytes[cursor..cursor + tag.len()] == tag {
            cursor += tag.len();
            break;
          }
          cursor += 1;
        }
        if cursor > bytes.len() {
          cursor = bytes.len();
        }
        out.push_str(&body[idx..cursor]);
        idx = cursor;
        prev_was_as = false;
        prev_prev_non_ws = prev_non_ws;
        prev_non_ws = b'$';
        prev_expr_ended = true;
        last_ident = None;
        continue;
      }
      out.push('$');
      idx += 1;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'$';
      prev_expr_ended = false;
      last_ident = None;
      continue;
    }
    if is_ident_start(b) {
      let mut cursor = idx + 1;
      while bytes.get(cursor).is_some_and(|byte| is_ident_part(*byte)) {
        cursor += 1;
      }
      let word = &body[idx..cursor];
      let is_qualified = prev_non_ws == b'.';
      let is_type_cast = prev_prev_non_ws == b':' && prev_non_ws == b':';
      let is_call = next_non_ws_byte(bytes, cursor) == Some(b'(');
      let is_implicit_alias =
        !is_qualified && prev_expr_ended && is_alias_terminator(bytes, cursor);
      let is_fn_qualified_param = is_qualified
        && !func_name.is_empty()
        && last_ident.is_some_and(|(qual, _, qual_is_qual)| {
          !qual_is_qual && qual.eq_ignore_ascii_case(func_name)
        });
      if ((!is_qualified && !is_implicit_alias) || is_fn_qualified_param)
        && !is_type_cast
        && !prev_was_as
        && !is_call
        && let Some(pos) = arg_name_li
          .iter()
          .position(|name| !name.is_empty() && name.eq_ignore_ascii_case(word))
      {
        if is_fn_qualified_param && let Some((_, qual_start, _)) = last_ident {
          out.truncate(qual_start);
        }
        out.push('$');
        out.push_str(ItoaBuffer::new().format(pos + 1));
        prev_was_as = false;
        prev_expr_ended = true;
        last_ident = None;
      } else {
        let out_start = out.len();
        out.push_str(word);
        prev_was_as = !is_qualified && !is_type_cast && word.eq_ignore_ascii_case("as");
        prev_expr_ended = !is_type_cast && !is_expr_intro_kw(word);
        last_ident = (!is_type_cast).then_some((word, out_start, is_qualified));
      }
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'a';
      idx = cursor;
      continue;
    }
    let ch = body[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    if !ch.is_ascii_whitespace() {
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b;
      prev_expr_ended = matches!(b, b')' | b']') || b.is_ascii_digit();
      if b != b'.' {
        last_ident = None;
      }
    }
    idx += ch.len_utf8();
  }
  out
}

mod scan;

use scan::*;
