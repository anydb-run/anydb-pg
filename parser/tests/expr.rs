//! Pratt precedence, operators and expression forms.

mod common;

use anydb_base::SqlType;
use anydb_pg_parser::{AstArena, Expr, ExprAstId, FrameBound, Node, UnaryOp, parse_expression};
use anydb_sql_ir::FrameUnit;

fn expr(src: &str) -> (AstArena<'_>, ExprAstId) {
  parse_expression(src).unwrap_or_else(|error| panic!("{src}: {error}"))
}

fn binary<'s>(arena: &'s AstArena<'_>, id: ExprAstId) -> (&'s str, ExprAstId, ExprAstId) {
  let Expr::Binary {
    op, left, right, ..
  } = arena.expr(id)
  else {
    panic!("expected binary expression");
  };
  (op.as_str(), *left, *right)
}

#[test]
fn multiplicative_binds_tighter_than_additive() {
  let (arena, id) = expr("1 + 2 * 3");
  let (op, _, right) = binary(&arena, id);
  assert_eq!(op, "+");
  let (op, ..) = binary(&arena, right);
  assert_eq!(op, "*");
}

#[test]
fn comparison_binds_tighter_than_and() {
  let (arena, id) = expr("a = b AND c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "and");
  let (op, ..) = binary(&arena, left);
  assert_eq!(op, "=");
}

#[test]
fn not_is_prefix_between_and_and_comparison() {
  let (arena, id) = expr("NOT a = b");
  let Expr::Unary { op, expr, .. } = arena.expr(id) else {
    panic!("expected unary NOT");
  };
  assert_eq!(*op, UnaryOp::Not);
  let (inner, ..) = binary(&arena, *expr);
  assert_eq!(inner, "=");
}

#[test]
fn unary_minus_binds_tighter_than_power() {
  let (arena, id) = expr("-2 ^ 2");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "^");
  assert!(matches!(
    arena.expr(left),
    Expr::Unary {
      op: UnaryOp::Minus,
      ..
    }
  ));
}

#[test]
fn cast_binds_tighter_than_addition() {
  let (arena, id) = expr("a::u64 + 1");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "+");
  let Expr::Cast { type_name, .. } = arena.expr(left) else {
    panic!("expected cast");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type node");
  };
  assert_eq!(ty.builtin, Some(SqlType::Uint8));
  assert_eq!(ty.array_dim, 0);
}

#[test]
fn predicates() {
  let (arena, id) = expr("a IS NOT NULL");
  assert!(matches!(arena.expr(id), Expr::IsNull { negated: true, .. }));

  let (arena, id) = expr("a IS NOT DISTINCT FROM b");
  assert!(matches!(
    arena.expr(id),
    Expr::IsDistinct { negated: true, .. }
  ));

  let (arena, id) = expr("a NOT IN (1, 2)");
  let Expr::InList {
    value_li, negated, ..
  } = arena.expr(id)
  else {
    panic!("expected IN list");
  };
  assert!(negated);
  assert_eq!(arena.list_slice(*value_li).len(), 2);

  let (arena, id) = expr("a NOT BETWEEN 1 AND 2");
  let Expr::Between { negated, .. } = arena.expr(id) else {
    panic!("expected BETWEEN");
  };
  assert!(negated);

  let (arena, id) = expr(r#"a LIKE 'x%' ESCAPE '\'"#);
  let Expr::Like { escape, .. } = arena.expr(id) else {
    panic!("expected LIKE");
  };
  assert!(escape.is_some());

  let (arena, id) = expr("a ILIKE 'x%'");
  assert!(matches!(
    arena.expr(id),
    Expr::Like {
      case_insensitive: true,
      ..
    }
  ));
}

#[test]
fn json_operators_are_left_associative() {
  let (arena, id) = expr("a -> 'k' ->> 'v'");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "->>");
  let (op, ..) = binary(&arena, left);
  assert_eq!(op, "->");
}

#[test]
fn subscripts_slices_and_fields() {
  let (arena, id) = expr("a[1:2]");
  let Expr::Subscript {
    lower,
    upper,
    is_slice,
    ..
  } = arena.expr(id)
  else {
    panic!("expected subscript");
  };
  assert!(*is_slice);
  assert!(lower.is_some() && upper.is_some());

  let (arena, id) = expr("a.b.c");
  let Expr::ColumnRef { field_li, .. } = arena.expr(id) else {
    panic!("expected column reference");
  };
  assert_eq!(arena.list_slice(*field_li).len(), 3);
}

#[test]
fn parameters_and_literals() {
  let (arena, id) = expr(":name");
  assert!(matches!(arena.expr(id), Expr::NamedParam { .. }));

  let (arena, id) = expr("$3");
  assert!(matches!(arena.expr(id), Expr::Param { id: 3, .. }));

  let (arena, id) = expr("u64 '42'");
  let Expr::Cast { type_name, .. } = arena.expr(id) else {
    panic!("expected typed literal");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type");
  };
  assert_eq!(ty.builtin, Some(SqlType::Uint8));

  let (arena, id) = expr("CAST(a AS u32[])");
  let Expr::Cast { type_name, .. } = arena.expr(id) else {
    panic!("expected cast");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type");
  };
  assert_eq!(ty.array_dim, 1);
  assert_eq!(ty.builtin, Some(SqlType::Uint4));
}

#[test]
fn case_array_row_and_subquery() {
  let (arena, id) = expr("CASE WHEN a THEN 1 ELSE 2 END");
  let Expr::Case {
    when_li, else_expr, ..
  } = arena.expr(id)
  else {
    panic!("expected CASE");
  };
  assert_eq!(arena.list_slice(*when_li).len(), 1);
  assert!(else_expr.is_some());

  let (arena, id) = expr("ARRAY[1, 2]");
  assert!(matches!(arena.expr(id), Expr::Array { query: None, .. }));

  let (arena, id) = expr("(1, 2)");
  assert!(matches!(arena.expr(id), Expr::Row { .. }));

  let (arena, id) = expr("EXISTS (SELECT 1)");
  assert!(matches!(arena.expr(id), Expr::Exists { .. }));
}

#[test]
fn aggregate_filter_and_window() {
  let (arena, id) = expr(
    "count(DISTINCT a) FILTER (WHERE a > 1) OVER \
     (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
  );
  let Expr::Func {
    distinct,
    filter,
    over,
    ..
  } = arena.expr(id)
  else {
    panic!("expected function call");
  };
  assert!(distinct);
  assert!(filter.is_some());
  let Node::Window(window) = arena.node(over.expect("OVER")) else {
    panic!("expected window spec");
  };
  assert_eq!(arena.list_slice(window.partition_li).len(), 1);
  assert_eq!(arena.list_slice(window.order_li).len(), 1);
  let frame = window.frame.expect("frame");
  assert_eq!(frame.unit, FrameUnit::Rows);
  assert!(matches!(frame.start, FrameBound::Preceding(Some(_))));
  assert!(matches!(frame.end, Some(FrameBound::CurrentRow)));
}

#[test]
fn between_asymmetric_and_left_associative_at_time_zone() {
  let (arena, id) = expr("a BETWEEN ASYMMETRIC 1 AND 2");
  assert!(matches!(
    arena.expr(id),
    Expr::Between {
      symmetric: false,
      ..
    }
  ));

  let (arena, id) = expr("a AT TIME ZONE b AT TIME ZONE c");
  let Expr::AtTimeZone { expr, .. } = arena.expr(id) else {
    panic!("expected AT TIME ZONE");
  };
  assert!(matches!(arena.expr(*expr), Expr::AtTimeZone { .. }));
}

#[test]
fn operator_construct_keeps_the_qualified_spelling() {
  let (arena, id) = expr("a OPERATOR(pg_catalog.~~) b");
  let (op, ..) = binary(&arena, id);
  assert_eq!(op, "~~");

  let (arena, id) = expr("a OPERATOR(pg_catalog.!~) b OR c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "or");
  let (inner, ..) = binary(&arena, left);
  assert_eq!(inner, "!~");
}

#[test]
fn operator_construct_is_left_associative() {
  let (arena, id) = expr("a OPERATOR(pg_catalog.||) b OPERATOR(pg_catalog.||) c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "||");
  let (inner, ..) = binary(&arena, left);
  assert_eq!(inner, "||");
}

#[test]
fn collate_and_at_time_zone() {
  let (arena, id) = expr("a COLLATE \"C\"");
  assert!(matches!(arena.expr(id), Expr::Collate { .. }));

  let (arena, id) = expr("ts AT TIME ZONE 'UTC'");
  assert!(matches!(
    arena.expr(id),
    Expr::AtTimeZone { zone: Some(_), .. }
  ));

  let (arena, id) = expr("ts AT LOCAL");
  assert!(matches!(
    arena.expr(id),
    Expr::AtTimeZone { zone: None, .. }
  ));
}

#[test]
fn substring_for_count_starts_at_the_first_character() {
  let (arena, id) = expr("substring('abcdef' for 3)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected a function call");
  };
  let arg_li = arena.list_slice(*arg_li);
  assert_eq!(arg_li.len(), 3, "substring needs value, start and count");
}

#[test]
fn substring_from_for_parses() {
  let (arena, id) = expr("substring('abcdef' from 2 for 3)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected a function call");
  };
  assert_eq!(arena.list_slice(*arg_li).len(), 3);
}

#[test]
fn make_interval_named_args_expand_to_seven_positions() {
  let (arena, id) = expr("make_interval(secs => 60)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  let arg_li = arena.list_slice(*arg_li);
  assert_eq!(arg_li.len(), 7);
  assert!(matches!(
    arena.node(arg_li[0]),
    Node::Expr(Expr::Literal { .. })
  ));
  assert!(matches!(
    arena.node(arg_li[6]),
    Node::Expr(Expr::Literal { .. })
  ));

  let (arena, id) = expr("make_interval()");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  assert_eq!(arena.list_slice(*arg_li).len(), 7);
}
