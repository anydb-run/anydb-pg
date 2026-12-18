//! `RAISE` message folding and `ERRCODE` condition resolution.

use anydb_base::OwnedDatum;
use anydb_sql_vm::RoutineExpr;
use hipstr::LocalHipStr;

use crate::{
  ast::{ExprAst, ExprKind},
  error::condition_sqlstate,
  value::format_datum,
};

/// Expands one `RAISE` message when the format and every argument are literal.
///
/// The shared VM attaches no context to runtime-formatted messages, so folding
/// a constant template here keeps `PG_EXCEPTION_CONTEXT` populated.
pub(super) fn static_raise_message(
  format: &Option<ExprAst>,
  arg_li: &[ExprAst],
) -> Option<LocalHipStr<'static>> {
  let template = match format {
    None => String::from("raised condition"),
    Some(expr) => match &expr.kind {
      ExprKind::Const(OwnedDatum::Text(text)) => text.as_str().to_owned(),
      _ => return None,
    },
  };
  let mut value_li = Vec::with_capacity(arg_li.len());
  for arg in arg_li {
    let ExprKind::Const(value) = &arg.kind else {
      return None;
    };
    value_li.push(value.clone());
  }
  Some(expand_percent(&template, &value_li))
}

/// Applies `%` substitution to one `RAISE` template.
fn expand_percent(template: &str, arg_li: &[OwnedDatum]) -> LocalHipStr<'static> {
  let mut out = String::new();
  let mut rest = template;
  let mut index = 0usize;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push('%');
      rest = tail;
    } else if let Some(value) = arg_li.get(index) {
      out.push_str(&format_raise_arg(value));
      index += 1;
      rest = tail;
    } else {
      out.push('%');
      rest = tail;
    }
  }
  out.push_str(rest);
  LocalHipStr::from(out)
}

/// Formats one `RAISE` argument the way the shared VM does.
fn format_raise_arg(value: &OwnedDatum) -> String {
  if value.is_null() {
    String::from("<NULL>")
  } else {
    format_datum(value)
  }
}

/// Resolves a constant named condition in `USING ERRCODE` to its SQLSTATE.
pub(super) fn map_errcode(value: RoutineExpr) -> RoutineExpr {
  let code = match &value {
    RoutineExpr::Constant(OwnedDatum::Text(text)) => text.as_str().to_owned(),
    _ => return value,
  };
  if code.len() == 5 && code.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    return value;
  }
  match condition_sqlstate(&code) {
    Some(sqlstate) => RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from(sqlstate))),
    None => value,
  }
}
