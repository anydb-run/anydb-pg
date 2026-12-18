//! Expression, name and type rendering.

use anydb_pg_parser::{Expr, ExprAstId, Literal, Node, NodeId, NodeList, StrKind, UnaryOp};

use super::{
  select::{write_order_list_at, write_window_node_at},
  stmt::write_stmt_at,
};
use crate::deparse::{
  Result,
  render::check_depth,
  writer::{SqlWriter, write_func_name, write_name_part, write_name_part_li, write_type_node_at},
};

// --- expressions -----------------------------------------------------------

/// Appends one expression.
pub fn write_expr(
  arena: &anydb_pg_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
) -> Result<()> {
  write_expr_at(arena, id, out, 0)
}

pub(crate) fn write_expr_at(
  arena: &anydb_pg_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let expr = arena.expr(id);
  match expr {
    Expr::ColumnRef { field_li, .. } => {
      if let Some(keyword) = niladic_keyword(arena, *field_li) {
        out.push_str(keyword);
      } else {
        write_name_part_li(arena, *field_li, out, depth.saturating_add(1))?;
      }
    }
    Expr::Literal { lit, .. } => write_literal_value(lit, out),
    Expr::Param { id, .. } => {
      out.push_char('$');
      out.int(*id);
    }
    Expr::NamedParam { name, .. } => {
      out.push_char(':');
      out.push_str(name);
    }
    Expr::Unary { op, expr, .. } => {
      out.push_char('(');
      write_unary_op(op, out);
      out.push_char(' ');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Binary {
      op, left, right, ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *left, out, depth.saturating_add(1))?;
      out.push_char(' ');
      out.push_str(op);
      out.push_char(' ');
      write_expr_at(arena, *right, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::IsNull { expr, negated, .. } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(if *negated {
        " IS NOT NULL)"
      } else {
        " IS NULL)"
      });
    }
    Expr::IsBool {
      expr,
      value,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" IS ");
      if *negated {
        out.push_str("NOT ");
      }
      match value {
        Some(true) => out.push_str("TRUE)"),
        Some(false) => out.push_str("FALSE)"),
        None => out.push_str("UNKNOWN)"),
      }
    }
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(if *negated {
        " IS NOT DISTINCT FROM "
      } else {
        " IS DISTINCT FROM "
      });
      write_expr_at(arena, *other, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" BETWEEN ");
      if *symmetric {
        out.push_str("SYMMETRIC ");
      }
      write_expr_at(arena, *low, out, depth.saturating_add(1))?;
      out.push_str(" AND ");
      write_expr_at(arena, *high, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" IN (");
      write_expr_list_at(arena, *value_li, out, depth.saturating_add(1))?;
      out.push_str("))");
    }
    Expr::IsPredicate {
      expr,
      negated,
      kind,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" IS NOT ");
      } else {
        out.push_str(" IS ");
      }
      out.push_str(kind);
      if matches!(kind.as_str(), "nfc" | "nfd" | "nfkc" | "nfkd") {
        out.push_str(" NORMALIZED");
      }
      out.push_char(')');
    }
    Expr::InSubquery {
      expr,
      query,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" IN (");
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_str("))");
    }
    Expr::Quantified {
      expr,
      op,
      all,
      array,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(' ');
      out.push_str(match op.as_str() {
        "~~" => "LIKE",
        "~~*" => "ILIKE",
        "!~~" => "NOT LIKE",
        "!~~*" => "NOT ILIKE",
        other => other,
      });
      out.push_str(if *all { " ALL (" } else { " ANY (" });
      // A subquery operand already renders its own parentheses.
      if let Expr::Subquery { query, .. } = arena.expr(*array) {
        write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      } else {
        write_expr_at(arena, *array, out, depth.saturating_add(1))?;
      }
      out.push_str("))");
    }
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(if *case_insensitive {
        " ILIKE "
      } else {
        " LIKE "
      });
      write_expr_at(arena, *pattern, out, depth.saturating_add(1))?;
      write_escape_at(arena, *escape, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Similar {
      expr,
      pattern,
      negated,
      escape,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" SIMILAR TO ");
      write_expr_at(arena, *pattern, out, depth.saturating_add(1))?;
      write_escape_at(arena, *escape, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Cast {
      expr, type_name, ..
    } => {
      out.push_str("CAST(");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" AS ");
      write_type_node_at(arena, *type_name, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Subscript {
      expr,
      lower,
      upper,
      is_slice,
      ..
    } => {
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char('[');
      if let Some(lower) = lower {
        write_expr_at(arena, *lower, out, depth.saturating_add(1))?;
      }
      if *is_slice {
        out.push_char(':');
        if let Some(upper) = upper {
          write_expr_at(arena, *upper, out, depth.saturating_add(1))?;
        }
      }
      out.push_char(']');
    }
    Expr::Field {
      expr, field, star, ..
    } => {
      write_field_receiver_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char('.');
      if *star {
        out.push_char('*');
      } else {
        out.ident(field);
      }
    }
    Expr::Func {
      name,
      arg_li,
      distinct,
      variadic,
      order_li,
      filter,
      over,
      ..
    } => {
      if !*distinct
        && !*variadic
        && order_li.is_empty()
        && filter.is_none()
        && over.is_none()
        && write_special_func_at(arena, *name, *arg_li, out, depth.saturating_add(1))?
      {
        return Ok(());
      }
      write_func_name(arena, *name, out, depth.saturating_add(1))?;
      out.push_char('(');
      if *distinct {
        out.push_str("DISTINCT ");
      }
      write_func_arg_li_at(arena, *arg_li, *variadic, out, depth.saturating_add(1))?;
      if !order_li.is_empty() {
        out.push_str(" ORDER BY ");
        write_order_list_at(arena, *order_li, out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      if let Some(filter) = filter {
        out.push_str(" FILTER (WHERE ");
        write_expr_at(arena, *filter, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      if let Some(over) = over {
        out.push_str(" OVER ");
        write_window_node_at(arena, *over, out, depth.saturating_add(1))?;
      }
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      out.push_str("CASE");
      if let Some(operand) = operand {
        out.push_char(' ');
        write_expr_at(arena, *operand, out, depth.saturating_add(1))?;
      }
      for when_id in arena.list_slice(*when_li) {
        if let Node::When(when) = arena.node(*when_id) {
          out.push_str(" WHEN ");
          write_expr_at(arena, when.when, out, depth.saturating_add(1))?;
          out.push_str(" THEN ");
          write_expr_at(arena, when.then, out, depth.saturating_add(1))?;
        }
      }
      if let Some(else_expr) = else_expr {
        out.push_str(" ELSE ");
        write_expr_at(arena, *else_expr, out, depth.saturating_add(1))?;
      }
      out.push_str(" END");
    }
    Expr::Array {
      element_li, query, ..
    } => {
      if let Some(query) = query {
        out.push_str("ARRAY(");
        write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
        out.push_char(')');
      } else {
        out.push_str("ARRAY[");
        write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
        out.push_char(']');
      }
    }
    Expr::Row { element_li, .. } => {
      out.push_str("ROW(");
      write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Subquery { query, .. } => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Exists { query, negated, .. } => {
      if *negated {
        out.push_str("NOT ");
      }
      out.push_str("EXISTS (");
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Collate {
      expr, collation, ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" COLLATE ");
      write_name_part_li(arena, *collation, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::AtTimeZone { expr, zone, .. } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      match zone {
        Some(zone) => {
          out.push_str(" AT TIME ZONE ");
          write_expr_at(arena, *zone, out, depth.saturating_add(1))?;
        }
        None => out.push_str(" AT LOCAL"),
      }
      out.push_char(')');
    }
    Expr::Default { .. } => out.push_str("DEFAULT"),
  }
  Ok(())
}

/// Writes the receiver of a field selection, parenthesizing composite forms.
fn write_field_receiver_at(
  arena: &anydb_pg_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let needs_paren = matches!(
    arena.expr(id),
    Expr::Cast { .. }
      | Expr::Row { .. }
      | Expr::Func { .. }
      | Expr::Case { .. }
      | Expr::Param { .. }
      | Expr::Array { .. }
  );
  if needs_paren {
    out.push_char('(');
    write_expr_at(arena, id, out, depth.saturating_add(1))?;
    out.push_char(')');
  } else {
    write_expr_at(arena, id, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_escape_at(
  arena: &anydb_pg_parser::AstArena,
  escape: Option<ExprAstId>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(escape) = escape {
    out.push_str(" ESCAPE ");
    write_expr_at(arena, escape, out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Niladic SQL value keywords that must stay unquoted and upper-case.
fn niladic_keyword(arena: &anydb_pg_parser::AstArena, list: NodeList) -> Option<&'static str> {
  let node_li = arena.list_slice(list);
  let [id] = node_li else {
    return None;
  };
  let Node::Ident(ident) = arena.node(*id) else {
    return None;
  };
  if ident.quoted {
    return None;
  }
  Some(match ident.as_str() {
    "current_timestamp" => "CURRENT_TIMESTAMP",
    "current_date" => "CURRENT_DATE",
    "current_time" => "CURRENT_TIME",
    "localtime" => "LOCALTIME",
    "localtimestamp" => "LOCALTIMESTAMP",
    "current_user" => "CURRENT_USER",
    "session_user" => "SESSION_USER",
    "user" => "USER",
    "current_catalog" => "CURRENT_CATALOG",
    "current_schema" => "CURRENT_SCHEMA",
    "current_role" => "CURRENT_ROLE",
    "system_user" => "SYSTEM_USER",
    _ => return None,
  })
}

/// Keyword-separated function forms that must not use comma arguments.
#[derive(Clone, Copy)]
enum SpecialCall {
  Extract,
  Position,
  Overlay,
  Trim,
}

fn special_call(arena: &anydb_pg_parser::AstArena, name: NodeList) -> Option<SpecialCall> {
  let node_li = arena.list_slice(name);
  let id = *node_li.last()?;
  let Node::Ident(ident) = arena.node(id) else {
    return None;
  };
  if ident.quoted {
    return None;
  }
  Some(match ident.as_str() {
    "extract" => SpecialCall::Extract,
    "position" => SpecialCall::Position,
    "overlay" => SpecialCall::Overlay,
    "trim" => SpecialCall::Trim,
    _ => return None,
  })
}

/// Writes `EXTRACT(year FROM ts)` and friends; returns whether it handled the call.
fn write_special_func_at(
  arena: &anydb_pg_parser::AstArena,
  name: NodeList,
  arg_li: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<bool> {
  check_depth(depth)?;
  let Some(call) = special_call(arena, name) else {
    return Ok(false);
  };
  let arg_slice = arena.list_slice(arg_li);
  match call {
    SpecialCall::Extract if arg_slice.len() == 2 => {
      out.push_str("EXTRACT(");
      write_extract_field_at(arena, arg_slice[0], out, depth.saturating_add(1))?;
      out.push_str(" FROM ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Position if arg_slice.len() == 2 => {
      out.push_str("POSITION(");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" IN ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Overlay if (3..=4).contains(&arg_slice.len()) => {
      out.push_str("OVERLAY(");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" PLACING ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" FROM ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[2].0),
        out,
        depth.saturating_add(1),
      )?;
      if let Some(id) = arg_slice.get(3) {
        out.push_str(" FOR ");
        write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Trim if !arg_slice.is_empty() && arg_slice.len() <= 2 => {
      // The builtin takes `(source, chars)` while SQL syntax spells
      // `TRIM(chars FROM source)`.
      out.push_str("TRIM(");
      if let Some(chars) = arg_slice.get(1) {
        write_expr_at(arena, ExprAstId(chars.0), out, depth.saturating_add(1))?;
        out.push_str(" FROM ");
      }
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_char(')');
      Ok(true)
    }
    _ => Ok(false),
  }
}

fn write_extract_field_at(
  arena: &anydb_pg_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Node::Expr(Expr::Literal {
    lit: Literal::String { value, .. },
    ..
  }) = arena.node(id)
  {
    out.push_str(value.as_str());
  } else {
    write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Writes a function argument list, prefixing the last argument with `VARIADIC`.
fn write_func_arg_li_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  variadic: bool,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let arg_slice = arena.list_slice(list);
  let last = arg_slice.len().saturating_sub(1);
  for (index, id) in arg_slice.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    if variadic && index == last {
      out.push_str("VARIADIC ");
    }
    match arena.node(*id) {
      Node::Star(_) => out.push_char('*'),
      Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
      Node::NamedArg(arg) => {
        out.ident(arg.name.as_str());
        out.push_str(" => ");
        write_expr_at(arena, arg.value, out, depth.saturating_add(1))?;
      }
      _ => write_name_part(arena, *id, out, depth.saturating_add(1))?,
    }
  }
  Ok(())
}

fn write_unary_op(op: &UnaryOp, out: &mut SqlWriter) {
  match op {
    UnaryOp::Plus => out.push_char('+'),
    UnaryOp::Minus => out.push_char('-'),
    UnaryOp::Not => out.push_str("NOT"),
    UnaryOp::BitNot => out.push_char('~'),
    UnaryOp::Other(text) => out.push_str(text),
  }
}

fn write_literal_value(lit: &Literal, out: &mut SqlWriter) {
  match lit {
    Literal::Number { text, .. } => out.push_str(text),
    Literal::String { value, kind } => match kind {
      StrKind::Bit => {
        out.push_str("B'");
        out.push_str(value.as_str());
        out.push_char('\'');
      }
      StrKind::Hex => {
        out.push_str("X'");
        out.push_str(value.as_str());
        out.push_char('\'');
      }
      StrKind::Standard | StrKind::Escape | StrKind::Unicode => {
        out.literal(value);
      }
    },
    Literal::Bool(true) => out.push_str("TRUE"),
    Literal::Bool(false) => out.push_str("FALSE"),
    Literal::Null => out.push_str("NULL"),
  }
}

pub(crate) fn write_expr_list_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_func_arg_li_at(arena, list, false, out, depth.saturating_add(1))
}
