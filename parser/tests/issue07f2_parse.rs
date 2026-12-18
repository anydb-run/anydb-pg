//! Issue 07f2: parser fixes for `TRIM`, interval units, `SET ROLE`,
//! `SET TIME ZONE` and `COPY ... WHERE`.

use anydb_pg_parser::{AstArena, Expr, ExprAstId, Literal, Node, Stmt, parse, parse_expression};

fn expr(src: &str) -> (AstArena<'_>, ExprAstId) {
  parse_expression(src).unwrap_or_else(|error| panic!("{src}: {error}"))
}

fn func_name(arena: &AstArena<'_>, id: ExprAstId) -> String {
  let Expr::Func { name, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  let last = arena
    .list_slice(*name)
    .last()
    .and_then(|id| match arena.node(*id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .expect("function name");
  String::from(last)
}

fn literal_text(arena: &AstArena<'_>, id: ExprAstId) -> Option<String> {
  match arena.expr(id) {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(String::from(value.as_str())),
    _ => None,
  }
}

#[test]
fn trim_keeps_direction_and_source_first_order() {
  for (src, expected) in [
    ("trim(BOTH 'x' FROM 'xxa')", "trim"),
    ("trim(LEADING 'x' FROM 'xxa')", "ltrim"),
    ("trim(TRAILING 'x' FROM 'xxa')", "rtrim"),
    ("trim('xxa')", "trim"),
    ("trim(BOTH FROM 'xxa')", "trim"),
  ] {
    let (arena, id) = expr(src);
    assert_eq!(func_name(&arena, id), expected, "{src}");
    let Expr::Func { arg_li, .. } = arena.expr(id) else {
      panic!("expected trim");
    };
    let arg_li = arena.list_slice(*arg_li);
    let source = arg_li
      .first()
      .and_then(|id| literal_text(&arena, ExprAstId(id.0)));
    assert_eq!(source.as_deref(), Some("xxa"), "{src}");
    if src.contains("FROM 'xxa'") && !src.contains("BOTH FROM") {
      let chars = arg_li
        .get(1)
        .and_then(|id| literal_text(&arena, ExprAstId(id.0)));
      assert_eq!(chars.as_deref(), Some("x"), "{src}");
    }
  }
}

#[test]
fn named_call_arguments_keep_their_names() {
  let (arena, id) = expr("f(a => 1, b := 'x')");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  let arg_li = arena.list_slice(*arg_li);
  assert_eq!(arg_li.len(), 2);
  let name_li: Vec<&str> = arg_li
    .iter()
    .map(|id| {
      let Node::NamedArg(arg) = arena.node(*id) else {
        panic!("expected named argument");
      };
      arg.name.as_str()
    })
    .collect();
  assert_eq!(name_li, ["a", "b"]);
}

#[test]
fn interval_literal_keeps_the_trailing_unit() {
  let (arena, id) = expr("interval '5' day");
  let Expr::Cast { expr, .. } = arena.expr(id) else {
    panic!("expected an interval cast");
  };
  assert_eq!(literal_text(&arena, *expr).as_deref(), Some("5 days"));
}

#[test]
fn interval_literal_with_its_own_fields_is_not_reappended() {
  for (src, expected) in [
    ("interval '5 days' day", "5 days"),
    ("interval '05:00' hour to minute", "05:00"),
  ] {
    let (arena, id) = expr(src);
    let Expr::Cast { expr, .. } = arena.expr(id) else {
      panic!("expected an interval cast");
    };
    assert_eq!(
      literal_text(&arena, *expr).as_deref(),
      Some(expected),
      "{src}"
    );
  }
}

#[test]
fn not_like_any_keeps_negation_in_the_operator() {
  for (src, expected) in [
    ("x NOT LIKE ANY(ARRAY['a'])", "!~~"),
    ("x NOT ILIKE ANY(ARRAY['a'])", "!~~*"),
  ] {
    let (arena, id) = expr(src);
    let Expr::Quantified { op, negated, .. } = arena.expr(id) else {
      panic!("expected a quantified expression");
    };
    assert_eq!(op.as_str(), expected, "{src}");
    assert!(*negated, "{src}");
  }
}

#[test]
fn set_role_and_time_zone_parse() {
  let sql = "SET LOCAL ROLE alice";
  let parsed = parse(sql).expect(sql);
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SET");
  };
  assert!(set.local);
  let Node::Ident(name) = parsed.arena.node(parsed.arena.list_slice(set.name)[0]) else {
    panic!("expected role name");
  };
  assert_eq!(name.as_str(), "role");
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);

  let sql = "SET TIME ZONE = 'UTC'";
  let parsed = parse(sql).expect(sql);
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SET");
  };
  assert_eq!(parsed.arena.list_slice(set.name).len(), 2);
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);
}

#[test]
fn copy_keeps_the_where_predicate() {
  let sql = "COPY t FROM STDIN WHERE a > 0";
  let parsed = parse(sql).expect(sql);
  let Stmt::Copy(copy) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected COPY");
  };
  assert!(copy.where_clause.is_some());

  let sql = "COPY t TO STDOUT";
  let parsed = parse(sql).expect(sql);
  let Stmt::Copy(copy) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected COPY");
  };
  assert!(copy.where_clause.is_none());
}
