//! Issue 15 delta: vector indexes and utility statements.

use anydb_pg_parser::{
  AlterActionKind, AlterObject, Constraint, CreateObject, DiscardKind, ErrorKind, ExplainOption,
  Expr, FromItem, IndexElem, Node, SetExpr, Stmt, parse,
};

mod common;

/// Parses `sql` and returns it, failing the test when rejected.
macro_rules! parsed {
  ($sql:expr) => {
    match parse($sql) {
      Ok(parsed) => parsed,
      Err(error) => {
        panic!("{}: {error}", $sql);
      }
    }
  };
}

#[test]
fn vector_operator_and_index() {
  for (sql, op) in [
    ("SELECT embedding <-> '[1,2,3]' AS dist FROM t", "<->"),
    ("SELECT embedding <=> '[1,2,3]' FROM t", "<=>"),
    ("SELECT embedding <#> '[1,2,3]' FROM t", "<#>"),
    ("SELECT embedding <+> '[1,2,3]' FROM t", "<+>"),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
      panic!("expected SELECT");
    };
    let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
      panic!("expected select core");
    };
    let target = parsed.arena.list_slice(core.target_li)[0];
    let Node::Target(target) = parsed.arena.node(target) else {
      panic!("expected target");
    };
    let Expr::Binary { op: actual, .. } = parsed.arena.expr(target.expr) else {
      panic!("expected binary expression");
    };
    assert_eq!(actual.as_str(), op);
  }

  let parsed = parsed!(
    "SELECT * FROM t WHERE embedding <=> $1 < 0.5 ORDER BY embedding <-> '[1,2,3]' LIMIT 10"
  );
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::OrderBy(item) = parsed
    .arena
    .node(parsed.arena.list_slice(select.order_li)[0])
  else {
    panic!("expected ORDER BY item");
  };
  let Expr::Binary { op, .. } = parsed.arena.expr(item.expr) else {
    panic!("expected binary order key");
  };
  assert_eq!(op.as_str(), "<->");

  let parsed = parsed!(
    "CREATE INDEX idx ON items USING hnsw (embedding vector_cosine_ops) \
     WITH (m = 16, ef_construction = 64)"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    panic!("expected index");
  };
  assert_eq!(parsed.arena.list_slice(index.method).len(), 1);
  assert_eq!(parsed.arena.list_slice(index.option_li).len(), 2);
  let method = parsed.arena.list_slice(index.method)[0];
  let Node::Ident(method) = parsed.arena.node(method) else {
    panic!("expected index method");
  };
  assert_eq!(method.as_str(), "hnsw");
  let Node::IndexElem(IndexElem { opclass, .. }) = parsed
    .arena
    .node(parsed.arena.list_slice(index.element_li)[0])
  else {
    panic!("expected index element");
  };
  assert_eq!(parsed.arena.list_slice(*opclass).len(), 1);
  let opclass = parsed.arena.list_slice(*opclass)[0];
  let Node::Ident(opclass) = parsed.arena.node(opclass) else {
    panic!("expected operator class");
  };
  assert_eq!(opclass.as_str(), "vector_cosine_ops");

  let parsed = parsed!(
    "CREATE UNIQUE INDEX CONCURRENTLY idx ON items USING ivfflat \
     (embedding vector_l2_ops DESC NULLS LAST) INCLUDE (id) WITH (lists = 100) WHERE id > 0"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    panic!("expected index");
  };
  assert!(index.unique && index.concurrently);
  assert_eq!(parsed.arena.list_slice(index.include_li).len(), 1);
  assert!(index.where_clause.is_some());

  let parsed = parsed!("CREATE INDEX idx ON items USING hnsw (embedding vector_ip_ops)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE INDEX");
  };
  let CreateObject::Index(index) = &create.object else {
    panic!("expected index");
  };
  let Node::IndexElem(IndexElem { opclass, .. }) = parsed
    .arena
    .node(parsed.arena.list_slice(index.element_li)[0])
  else {
    panic!("expected index element");
  };
  let opclass = parsed.arena.list_slice(*opclass)[0];
  let Node::Ident(opclass) = parsed.arena.node(opclass) else {
    panic!("expected operator class");
  };
  assert_eq!(opclass.as_str(), "vector_ip_ops");
}

#[test]
fn unique_nulls_and_virtual_column() {
  let parsed = parsed!(
    "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 1) VIRTUAL, \
     UNIQUE NULLS NOT DISTINCT (a))"
  );
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE TABLE");
  };
  let CreateObject::Table(table) = &create.object else {
    panic!("expected table");
  };
  let column = parsed.arena.list_slice(table.element_li)[1];
  let Node::Column(column) = parsed.arena.node(column) else {
    panic!("expected column");
  };
  let constraint = parsed.arena.list_slice(column.constraint_li)[0];
  let Node::Constraint { node, .. } = parsed.arena.node(constraint) else {
    panic!("expected constraint");
  };
  assert!(matches!(
    node,
    Constraint::Generated {
      stored: Some(false),
      ..
    }
  ));

  let parsed = parsed!("ALTER TABLE t ADD CONSTRAINT uq UNIQUE NULLS NOT DISTINCT (a)");
  let Stmt::Alter(alter) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ALTER TABLE");
  };
  let AlterObject::Table(table) = &alter.object else {
    panic!("expected ALTER TABLE");
  };
  let action = parsed.arena.list_slice(table.action_li)[0];
  let Node::AlterAction(action) = parsed.arena.node(action) else {
    panic!("expected ALTER TABLE action");
  };
  assert_eq!(action.kind, AlterActionKind::AddConstraint);
  assert!(action.definition.is_some());
}

#[test]
fn ordinality_in_from_clause() {
  let parsed = parsed!("SELECT * FROM unnest(a) WITH ORDINALITY AS u(x, n)");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    panic!("expected FROM item");
  };
  assert!(*with_ordinality);

  let parsed = parsed!("SELECT * FROM pg_catalog.unnest(a) WITH ORDINALITY AS u(x, n)");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    panic!("expected FROM item");
  };
  assert!(*with_ordinality);

  let parsed =
    parsed!("SELECT * FROM ROWS FROM (unnest(a), generate_series(1, 3)) WITH ORDINALITY");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  let Node::From(FromItem {
    with_ordinality, ..
  }) = parsed.arena.node(parsed.arena.list_slice(core.from_li)[0])
  else {
    panic!("expected FROM item");
  };
  assert!(*with_ordinality);
}

#[test]
fn explain_option_list() {
  let parsed =
    parsed!("EXPLAIN (ANALYZE, BUFFERS, MEMORY, SERIALIZE BINARY, TIKV, FORMAT JSON) SELECT 1");
  let Stmt::Explain(explain) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected EXPLAIN");
  };
  let option_li = parsed.arena.list_slice(explain.option_li);
  assert_eq!(option_li.len(), 6);
  let mut name_li = Vec::new();
  for id in option_li {
    let Node::ExplainOption(ExplainOption { name, .. }) = parsed.arena.node(*id) else {
      panic!("expected EXPLAIN option");
    };
    name_li.push(name.as_str());
  }
  assert_eq!(
    name_li,
    [
      "analyze",
      "buffers",
      "memory",
      "serialize",
      "tikv",
      "format"
    ]
  );
}

#[test]
fn soft_keyword_identifier() {
  let parsed = parsed!("SELECT org, use FROM t");
  let Stmt::Select(select) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected SELECT");
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("expected select core");
  };
  assert_eq!(parsed.arena.list_slice(core.target_li).len(), 2);

  let parsed = parsed!("CREATE TABLE org (use int)");
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE TABLE");
  };
  let CreateObject::Table(table) = &create.object else {
    panic!("expected table");
  };
  assert_eq!(parsed.arena.list_slice(table.element_li).len(), 1);
  let column = parsed.arena.list_slice(table.element_li)[0];
  let Node::Column(column) = parsed.arena.node(column) else {
    panic!("expected column");
  };
  assert_eq!(column.name.as_str(), "use");
}

#[test]
fn modelled_statement_trailing_junk_is_rejected() {
  for sql in [
    "CREATE ORG acme bogus",
    "ALTER ORG acme SET (region = 'eu') bogus",
    "CREATE PUBLICATION p FOR TABLE t bogus",
    "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p bogus",
    "ALTER PUBLICATION p OWNER TO alice bogus",
    "ALTER SUBSCRIPTION s ENABLE bogus",
    "VACUUM t bogus",
    "ANALYZE t bogus",
    "CALL p() bogus",
    "REFRESH MATERIALIZED VIEW mv bogus",
    "DISCARD ALL bogus",
    "DISCARD bogus",
  ] {
    let Err(err) = parse(sql) else {
      panic!("expected syntax error for: {sql}");
    };
    assert_eq!(err.kind, ErrorKind::Syntax, "{sql}: {err}");
  }
}

#[test]
fn multi_statement_simple_query() {
  let parsed = parsed!(
    "SELECT ';'; SELECT $$a;b$$; SELECT E'a\\';b'; SELECT 1 /* outer ; /* inner ; */ still ; */; \
     SELECT 2 -- trailing ;\n; ; SELECT 3"
  );
  assert_eq!(parsed.stmt_li.len(), 6);

  let parsed = parsed!(";;;");
  assert!(parsed.stmt_li.is_empty());
}

#[test]
fn structured_utility_stmt() {
  let parsed = parsed!("VACUUM (FULL, ANALYZE, VERBOSE) t (a, b), u");
  let Stmt::Vacuum(vacuum) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected VACUUM");
  };
  assert_eq!(parsed.arena.list_slice(vacuum.option_li).len(), 3);
  assert_eq!(parsed.arena.list_slice(vacuum.table_li).len(), 2);

  let parsed = parsed!("VACUUM FULL FREEZE t");
  let Stmt::Vacuum(vacuum) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected VACUUM");
  };
  assert_eq!(parsed.arena.list_slice(vacuum.option_li).len(), 2);
  assert_eq!(parsed.arena.list_slice(vacuum.table_li).len(), 1);

  let parsed = parsed!("ANALYZE VERBOSE t (a)");
  let Stmt::Analyze(analyze) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected ANALYZE");
  };
  assert_eq!(parsed.arena.list_slice(analyze.option_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(analyze.table_li).len(), 1);

  let parsed = parsed!("ANALYSE");
  assert!(matches!(parsed.stmt(parsed.stmt_li[0]), Stmt::Analyze(_)));

  let parsed = parsed!("REFRESH MATERIALIZED VIEW CONCURRENTLY mv WITH DATA");
  let Stmt::RefreshMaterializedView(refresh) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected REFRESH MATERIALIZED VIEW");
  };
  assert!(refresh.concurrently);
  assert_eq!(refresh.with_data, Some(true));

  let parsed = parsed!("REFRESH MATERIALIZED VIEW mv WITH NO DATA");
  let Stmt::RefreshMaterializedView(refresh) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected REFRESH MATERIALIZED VIEW");
  };
  assert_eq!(refresh.with_data, Some(false));

  let parsed = parsed!("CALL app.refresh(1, 'x')");
  let Stmt::Call(call) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CALL");
  };
  assert_eq!(parsed.arena.list_slice(call.function).len(), 2);
  assert_eq!(parsed.arena.list_slice(call.arg_li).len(), 2);

  let parsed = parsed!("CALL app.refresh(a => 1)");
  let Stmt::Call(call) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CALL");
  };
  assert_eq!(parsed.arena.list_slice(call.arg_li).len(), 1);

  let parsed = parsed!("UNLISTEN channel1");
  let Stmt::Unlisten(unlisten) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected UNLISTEN");
  };
  assert!(!unlisten.star);
  assert_eq!(parsed.arena.list_slice(unlisten.name).len(), 1);

  let parsed = parsed!("UNLISTEN *");
  let Stmt::Unlisten(unlisten) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected UNLISTEN");
  };
  assert!(unlisten.star);

  for (sql, kind) in [
    ("DISCARD ALL", DiscardKind::All),
    ("DISCARD PLANS", DiscardKind::Plan),
    ("DISCARD SEQUENCES", DiscardKind::Sequence),
    ("DISCARD TEMP", DiscardKind::Temporary),
  ] {
    let parsed = parsed!(sql);
    let Stmt::Discard(discard) = parsed.stmt(parsed.stmt_li[0]) else {
      panic!("expected DISCARD");
    };
    assert_eq!(discard.kind, kind);
  }
}
