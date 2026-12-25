//! Regression coverage for the Wave 1 parser correctness fixes.

use anydb_pg_parser::{
  CreateObject, DropBehavior, ErrorKind, Expr, FromKind, Literal, Node, NumKind, SetExpr, Stmt,
  parse,
};

fn first_stmt_id(sql: &str) -> (anydb_pg_parser::Parsed<'_>, anydb_pg_parser::StmtId) {
  let parsed = parse(sql).expect(sql);
  let id = parsed.stmt_li.first().copied().expect("one statement");
  (parsed, id)
}

fn insert_column_li(sql: &str) -> Vec<String> {
  let parsed = parse(sql).expect(sql);
  let Stmt::Insert(insert) = parsed.arena.stmt(parsed.stmt_li[0]) else {
    panic!("not an INSERT")
  };
  parsed
    .arena
    .list_slice(insert.column_li)
    .iter()
    .map(|id| match parsed.arena.node(*id) {
      Node::Expr(Expr::ColumnRef { field_li, .. }) => {
        let [part] = parsed.arena.list_slice(*field_li) else {
          panic!("expected a single column")
        };
        match parsed.arena.node(*part) {
          Node::Ident(ident) => ident.as_str().to_owned(),
          other => panic!("unexpected node {other:?}"),
        }
      }
      other => panic!("unexpected node {other:?}"),
    })
    .collect()
}

#[test]
fn insert_alias_does_not_swallow_the_column_list() {
  assert_eq!(
    insert_column_li("INSERT INTO t (b, a) VALUES (1, 2)"),
    ["b", "a"]
  );
  assert_eq!(
    insert_column_li("INSERT INTO t AS alias (b, a) VALUES (1, 2)"),
    ["b", "a"]
  );

  let sql = "INSERT INTO t AS alias (b, a) VALUES (1, 2)";
  let (parsed, id) = first_stmt_id(sql);
  let Stmt::Insert(insert) = parsed.arena.stmt(id) else {
    panic!("not an insert")
  };
  let alias = insert.alias.as_ref().expect("alias");
  assert_eq!(alias.name.as_str(), "alias");
  assert!(
    alias.column_li.is_empty(),
    "DML aliases carry no column list"
  );
}

#[test]
fn insert_values_column_named_values_is_a_column_list() {
  assert_eq!(
    insert_column_li("INSERT INTO t (values) VALUES (1)"),
    ["values"]
  );
}

#[test]
fn table_statement_wraps_its_target() {
  let (parsed, id) = first_stmt_id("TABLE public.t");
  let Stmt::Select(select) = parsed.arena.stmt(id) else {
    panic!("not a select")
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("not a select core")
  };
  let [target_id] = parsed.arena.list_slice(core.target_li) else {
    panic!("expected one target")
  };
  assert!(
    matches!(parsed.arena.node(*target_id), Node::Target(_)),
    "TABLE target must be wrapped in Node::Target"
  );
  assert_eq!(parsed.arena.list_slice(core.from_li).len(), 1);
}

#[test]
fn nested_join_keeps_the_outer_condition() {
  let sql = "SELECT * FROM a JOIN b JOIN c ON b.id = c.id ON a.id = b.id";
  let (parsed, id) = first_stmt_id(sql);
  let Stmt::Select(select) = parsed.arena.stmt(id) else {
    panic!("not a select")
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    panic!("not a select core")
  };
  let from_li = parsed.arena.list_slice(core.from_li);
  let Node::From(item) = parsed.arena.node(from_li[0]) else {
    panic!("not a from item")
  };
  let FromKind::Join(outer_id) = item.kind else {
    panic!("not a join")
  };
  let Node::Join(outer) = parsed.arena.node(outer_id) else {
    panic!("not a join node")
  };
  assert!(outer.on.is_some(), "outer join must keep its ON condition");
  let Node::From(inner_item) = parsed.arena.node(outer.right) else {
    panic!("not a from item")
  };
  let FromKind::Join(inner_id) = inner_item.kind else {
    panic!("inner right side must be a join")
  };
  let Node::Join(inner) = parsed.arena.node(inner_id) else {
    panic!("not a join node")
  };
  assert!(inner.on.is_some(), "inner join must keep its ON condition");
}

fn string_literal(sql: &str) -> String {
  let (arena, expr_id) = anydb_pg_parser::parse_expression(sql).expect(sql);
  let Expr::Literal {
    lit: Literal::String { value, .. },
    ..
  } = arena.expr(expr_id)
  else {
    panic!("not a string literal: {sql}")
  };
  value.as_str().to_owned()
}

#[test]
fn escape_string_decodes_hex_octal_and_rejects_nul() {
  assert_eq!(string_literal(r"E'\x41'"), "A");
  assert_eq!(string_literal(r"E'\X41'"), "X41");
  assert_eq!(string_literal(r"E'\303\251'"), "é");
  let err = anydb_pg_parser::parse_expression(r"E'\x00'").expect_err("expected BadEscape");
  assert_eq!(err.kind, ErrorKind::BadEscape);
  let err = anydb_pg_parser::parse_expression(r"E'\0'").expect_err("expected BadEscape");
  assert_eq!(err.kind, ErrorKind::BadEscape);
}

#[test]
fn nested_type_named_calls_parse_in_linear_time() {
  let mut sql = String::from("1");
  for _ in 0..40 {
    sql = format!("text({sql})");
  }
  let sql = format!("SELECT {sql}");
  // A quadratic-or-worse backtracking parse would not finish this promptly.
  parse(&sql).expect("deep text() nesting");
}

#[test]
fn create_index_nulls_distinct_flag_is_not_inverted() {
  let (parsed, id) = first_stmt_id("CREATE UNIQUE INDEX i ON t (a) NULLS DISTINCT");
  let Stmt::Create(create) = parsed.arena.stmt(id) else {
    panic!("not a create")
  };
  let CreateObject::Index(index) = &create.object else {
    panic!("not a create index")
  };
  assert!(!index.nulls_not_distinct);

  let (parsed, id) = first_stmt_id("CREATE UNIQUE INDEX i ON t (a) NULLS NOT DISTINCT");
  let Stmt::Create(create) = parsed.arena.stmt(id) else {
    panic!("not a create")
  };
  let CreateObject::Index(index) = &create.object else {
    panic!("not a create index")
  };
  assert!(index.nulls_not_distinct);
}

#[test]
fn alter_if_exists_is_recorded() {
  let (parsed, id) = first_stmt_id("ALTER TABLE IF EXISTS public.t ADD COLUMN c int");
  let Stmt::Alter(alter) = parsed.arena.stmt(id) else {
    panic!("not an alter")
  };
  assert!(alter.if_exists);

  let (parsed, id) = first_stmt_id("ALTER TABLE public.t ADD COLUMN c int");
  let Stmt::Alter(alter) = parsed.arena.stmt(id) else {
    panic!("not an alter")
  };
  assert!(!alter.if_exists);
}

#[test]
fn grant_behaviour_and_grant_option_are_recorded() {
  let (parsed, id) = first_stmt_id("GRANT SELECT ON public.t TO alice WITH GRANT OPTION");
  let Stmt::Grant(grant) = parsed.arena.stmt(id) else {
    panic!("not a grant")
  };
  assert!(grant.grant_option);

  let (parsed, id) = first_stmt_id("REVOKE GRANT OPTION FOR SELECT ON public.t FROM alice CASCADE");
  let Stmt::Grant(grant) = parsed.arena.stmt(id) else {
    panic!("not a revoke")
  };
  assert!(grant.revoke);
  assert!(grant.grant_option);
  assert_eq!(grant.behavior, Some(DropBehavior::Cascade));
}

#[test]
fn radix_literals_reject_trailing_digits() {
  let err = anydb_pg_parser::parse_expression("0b102").expect_err("expected BadNumber");
  assert_eq!(err.kind, ErrorKind::BadNumber);
  let err = anydb_pg_parser::parse_expression("0o78").expect_err("expected BadNumber");
  assert_eq!(err.kind, ErrorKind::BadNumber);

  let (arena, id) = anydb_pg_parser::parse_expression("0b101").expect("valid binary literal");
  assert!(matches!(
    arena.expr(id),
    Expr::Literal {
      lit: Literal::Number {
        text: "0b101",
        kind: NumKind::Bin,
      },
      ..
    }
  ));
  let (arena, id) = anydb_pg_parser::parse_expression("0o17").expect("valid octal literal");
  assert!(matches!(
    arena.expr(id),
    Expr::Literal {
      lit: Literal::Number {
        text: "0o17",
        kind: NumKind::Oct,
      },
      ..
    }
  ));
}

#[test]
fn with_clause_rejects_non_dml_statements() {
  let err = parse("WITH c AS (SELECT 1) DROP TABLE t").expect_err("expected Syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);

  let (parsed, id) = first_stmt_id("WITH c AS (SELECT 1) SELECT * FROM c");
  assert!(matches!(parsed.arena.stmt(id), Stmt::Select(_)));

  let (parsed, id) = first_stmt_id("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c");
  assert!(matches!(parsed.arena.stmt(id), Stmt::Insert(_)));
}

#[test]
fn unclosed_parentheses_are_errors() {
  let err = parse("SELECT (1").expect_err("expected Syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);
  let err = parse("SELECT f(1, 2").expect_err("expected Syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);

  let (parsed, id) = first_stmt_id("SELECT f(1, 2)");
  assert!(matches!(parsed.arena.stmt(id), Stmt::Select(_)));
}
