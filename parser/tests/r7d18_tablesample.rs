//! `TABLESAMPLE` parser coverage.

use anydb_pg_parser::{FromKind, Node, SetExpr, parse};

#[test]
fn tablesample_captures_method_args_repeatable_and_alias() {
  let parsed = parse("SELECT x.id FROM public.t AS x TABLESAMPLE BERNOULLI (50) REPEATABLE (7)")
    .expect("parse");
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().expect("select");
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected select core");
  };
  let Node::From(item) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0]) else {
    panic!("expected from item");
  };
  assert!(matches!(item.kind, FromKind::Relation(_)));
  assert_eq!(item.alias.as_ref().expect("alias").name.as_str(), "x");
  let sample = item.sample.as_ref().expect("tablesample");
  assert!(sample.method.as_str().eq_ignore_ascii_case("bernoulli"));
  let arg_li = parsed.arena.list_slice(sample.arg_li);
  assert_eq!(arg_li.len(), 1);
  assert!(matches!(parsed.arena.node(arg_li[0]), Node::Expr(_)));
  assert!(sample.repeatable.is_some());
}

#[test]
fn tablesample_regions_allows_no_arguments() {
  let parsed = parse("SELECT * FROM t TABLESAMPLE REGIONS ()").expect("parse");
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().expect("select");
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected select core");
  };
  let Node::From(item) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0]) else {
    panic!("expected from item");
  };
  let sample = item.sample.as_ref().expect("tablesample");
  assert!(sample.method.as_str().eq_ignore_ascii_case("regions"));
  assert!(parsed.arena.list_slice(sample.arg_li).is_empty());
  assert!(sample.repeatable.is_none());
}

#[test]
fn tablesample_system_and_expression_argument_parse() {
  let parsed = parse("SELECT * FROM t TABLESAMPLE SYSTEM (10 * 2)").expect("parse");
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().expect("select");
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected select core");
  };
  let Node::From(item) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0]) else {
    panic!("expected from item");
  };
  let sample = item.sample.as_ref().expect("tablesample");
  assert!(sample.method.as_str().eq_ignore_ascii_case("system"));
  assert_eq!(parsed.arena.list_slice(sample.arg_li).len(), 1);
  assert!(sample.repeatable.is_none());
}
