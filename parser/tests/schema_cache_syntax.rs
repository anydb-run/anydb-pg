//! Parser coverage for `SchemaCache` oriented syntax.

use anydb_pg_parser::{ErrorKind, Expr, FromItem, FromKind, Node, SetExpr, Stmt, parse};

#[test]
fn set_local_schema_accepts_an_empty_value() {
  let sql = "SET LOCAL SCHEMA ''";
  let parsed = parse(sql).expect(sql);
  let Stmt::Set(set) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SET");
  };
  assert!(set.local);
  let name_li = parsed.arena.list_slice(set.name);
  assert_eq!(name_li.len(), 1);
  let Node::Ident(name) = parsed.arena.node(name_li[0]) else {
    panic!("expected schema name");
  };
  assert_eq!(name.as_str(), "schema");
  assert_eq!(parsed.arena.list_slice(set.value_li).len(), 1);
}

#[test]
fn set_constraints_all_immediate_parses() {
  let sql = "SET CONSTRAINTS ALL IMMEDIATE";
  let parsed = parse(sql).expect(sql);
  let Stmt::SetConstraints(set) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SET CONSTRAINTS");
  };
  assert!(set.all);
  assert!(!set.deferred);
  assert!(set.name_li.is_empty());

  let sql_named = "SET CONSTRAINTS c_orders, public.c_items DEFERRED";
  let parsed_named = parse(sql_named).expect(sql_named);
  let Stmt::SetConstraints(named) = parsed_named.stmt(parsed_named.stmt_li[0]) else {
    panic!("expected SET CONSTRAINTS");
  };
  assert!(!named.all);
  assert!(named.deferred);
  assert_eq!(parsed_named.arena.list_slice(named.name_li).len(), 2);

  for bad in [
    "SET CONSTRAINTS",
    "SET CONSTRAINTS ALL",
    "SET CONSTRAINTS ALL BOGUS",
    "SET LOCAL CONSTRAINTS ALL DEFERRED",
    "SET CONSTRAINTS ALL DEFERRED EXTRA",
  ] {
    let Err(err) = parse(bad) else {
      panic!("expected syntax error for: {bad}");
    };
    assert_eq!(err.kind, ErrorKind::Syntax, "{bad}: {err}");
  }
}

#[test]
fn record_function_alias_keeps_column_definitions() {
  let sql = "SELECT * FROM jsonb_to_recordset('[{\"a\":1}]'::jsonb) AS _(\"a\" int, \"b\" text)";
  let parsed = parse(sql).expect(sql);
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  let Node::From(FromItem { alias, lateral, .. }) =
    parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    panic!("expected FROM item");
  };
  assert!(!*lateral);
  let alias = alias.as_ref().expect("alias");
  assert_eq!(alias.name.as_str(), "_");
  assert_eq!(parsed.arena.list_slice(alias.column_li).len(), 2);
  assert_eq!(parsed.arena.list_slice(alias.col_type_li).len(), 2);
  for id in parsed.arena.list_slice(alias.col_type_li) {
    assert!(matches!(parsed.arena.node(*id), Node::Type(_)));
  }
}

#[test]
fn lateral_named_rpc_arguments_parse() {
  let sql = "SELECT * FROM LATERAL app.search(\"p\" := 1) AS s";
  let parsed = parse(sql).expect(sql);
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  let Node::From(FromItem {
    kind,
    alias,
    lateral,
    ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    panic!("expected FROM item");
  };
  assert!(*lateral);
  assert_eq!(alias.as_ref().expect("alias").name.as_str(), "s");
  let FromKind::Function(expr) = kind else {
    panic!("expected function");
  };
  let Expr::Func { arg_li, .. } = parsed.arena.expr(*expr) else {
    panic!("expected function call");
  };
  assert!(matches!(
    parsed.arena.node(parsed.arena.list_slice(*arg_li)[0]),
    Node::NamedArg(_)
  ));
}

#[test]
fn explain_format_json_is_stored() {
  let sql = "EXPLAIN (FORMAT JSON) SELECT 1";
  let parsed = parse(sql).expect(sql);
  let Stmt::Explain(explain) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected EXPLAIN");
  };
  let option_li = parsed.arena.list_slice(explain.option_li);
  assert_eq!(option_li.len(), 1);
  let Node::ExplainOption(option) = parsed.arena.node(option_li[0]) else {
    panic!("expected explain option");
  };
  assert_eq!(option.name.as_str(), "format");
  assert!(option.value.is_some());
}
