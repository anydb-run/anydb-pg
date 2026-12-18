//! Parser recursion-depth guard: default normalization, custom limits and the
//! `54001` diagnostic returned when a statement nests too deeply.

use anydb_pg_parser::{
  DEFAULT_MAX_DEPTH, ErrorKind, ParseOpt, parse, parse_expression, parse_expression_with,
  parse_with,
};

/// Wraps `1` in `level_cnt` pairs of parentheses.
fn nested_paren_sql(level_cnt: usize) -> String {
  let mut sql = String::with_capacity(level_cnt * 2 + 1);
  for _ in 0..level_cnt {
    sql.push('(');
  }
  sql.push('1');
  for _ in 0..level_cnt {
    sql.push(')');
  }
  sql
}

/// Builds `SELECT (SELECT (... 1 ...))` nested `level_cnt` levels deep.
fn nested_select(level_cnt: usize) -> String {
  let mut sql = String::new();
  for _ in 0..level_cnt {
    sql.push_str("SELECT (");
  }
  sql.push('1');
  for _ in 0..level_cnt {
    sql.push(')');
  }
  sql
}

#[test]
fn default_entry_points_accept_plain_sql() {
  parse("SELECT 1").expect("a plain statement parses with the default options");
  parse_expression("1 + 1").expect("a plain expression parses with the default options");
}

#[test]
fn zero_max_depth_restores_the_default() {
  let sql = nested_paren_sql(12);
  let opt = ParseOpt { max_depth: 0 };
  parse_expression_with(&sql, opt).expect("zero depth normalizes to the default limit");

  let err = parse_expression_with(&sql, ParseOpt { max_depth: 4 })
    .expect_err("a shallow custom limit rejects the same input");
  assert_eq!(err.kind, ErrorKind::Limit);
}

#[test]
fn custom_shallow_limit_rejects_modest_nesting() {
  let sql = nested_paren_sql(12);
  parse_expression_with(&sql, ParseOpt::default())
    .expect("the default limit accepts modest nesting");
  let err = parse_expression_with(&sql, ParseOpt { max_depth: 4 })
    .expect_err("a limit of four rejects modest nesting");
  assert_eq!(err.kind, ErrorKind::Limit);
}

#[test]
fn deep_expression_nesting_returns_a_limit_error() {
  let sql = nested_paren_sql(400);
  let err = parse_expression_with(&sql, ParseOpt::default())
    .expect_err("deeply nested parentheses exceed the default limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001", "{err:?}");
}

#[test]
fn deep_statement_nesting_returns_a_limit_error() {
  let sql = nested_select(400);
  let err = parse_with(&sql, ParseOpt::default())
    .expect_err("deeply nested subqueries exceed the default limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001", "{err:?}");
}

/// Builds a `level_cnt`-deep chain of nested CTE bodies.
fn nested_cte(level_cnt: usize) -> String {
  let mut sql = String::new();
  for _ in 0..level_cnt {
    sql.push_str("WITH c AS (");
  }
  sql.push_str("SELECT 1");
  for _ in 0..level_cnt {
    sql.push_str(") SELECT * FROM c");
  }
  sql
}

/// Builds a `level_cnt`-deep right-nested `JOIN` chain.
///
/// The joins come first and the conditions last, so each join nests inside the
/// next one instead of forming a flat left-deep loop.
fn nested_join(level_cnt: usize) -> String {
  let mut sql = String::from("SELECT * FROM t a0");
  for level in 1..=level_cnt {
    sql.push_str(" JOIN t a");
    sql.push_str(&level.to_string());
  }
  for _ in 0..level_cnt {
    sql.push_str(" ON true");
  }
  sql
}

/// Builds a `level_cnt`-deep type modifier such as `varchar((((1))))`.
fn nested_type(level_cnt: usize) -> String {
  let mut sql = String::from("SELECT CAST(1 AS varchar(");
  sql.push_str(&nested_paren_sql(level_cnt));
  sql.push_str("))");
  sql
}

/// Builds a `CREATE TABLE` whose column default nests `level_cnt` levels.
fn nested_ddl(level_cnt: usize) -> String {
  let mut sql = String::from("CREATE TABLE t (a int DEFAULT ");
  sql.push_str(&nested_paren_sql(level_cnt));
  sql.push(')');
  sql
}

#[test]
fn deep_join_chain_returns_a_limit_error() {
  let err = parse(&nested_join(400)).expect_err("a long JOIN chain exceeds the depth limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");
}

#[test]
fn deep_cte_nesting_returns_a_limit_error() {
  let err = parse(&nested_cte(400)).expect_err("nested CTEs exceed the depth limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");
}

#[test]
fn deep_type_modifier_returns_a_limit_error() {
  let err = parse(&nested_type(400)).expect_err("nested type modifiers exceed the depth limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");
}

#[test]
fn deep_ddl_default_returns_a_limit_error() {
  let err = parse(&nested_ddl(400)).expect_err("nested DDL defaults exceed the depth limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");
}

#[test]
fn stack_budget_rejects_unbounded_depth_on_default_stack() {
  let deep = nested_paren_sql(20_000);
  let err = parse_expression_with(
    &deep,
    ParseOpt {
      max_depth: u16::MAX,
    },
  )
  .expect_err("the stack budget must stop unbounded nesting");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");

  let deep_call = format!("{}1{}", "abs(".repeat(6_000), ")".repeat(6_000));
  let err = parse_expression_with(
    &deep_call,
    ParseOpt {
      max_depth: u16::MAX,
    },
  )
  .expect_err("the expression frame budget must stop unbounded call nesting");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001");

  for sql in [
    nested_select(400),
    nested_cte(400),
    nested_join(400),
    nested_type(400),
    nested_ddl(400),
  ] {
    let err = parse_with(&sql, ParseOpt::default())
      .expect_err("every recursive grammar entry must honour the depth guard");
    assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
    assert_eq!(err.sqlstate(), "54001");
  }

  for sql in [nested_select(400), nested_cte(400), nested_join(6_000)] {
    let err = parse_with(
      &sql,
      ParseOpt {
        max_depth: u16::MAX,
      },
    )
    .expect_err("the 512 KiB stack budget must reject deep statements on the default stack");
    assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
    assert_eq!(err.sqlstate(), "54001");
  }
}

#[test]
fn valid_default_max_depth_queries_parse_without_false_limit() {
  assert_eq!(DEFAULT_MAX_DEPTH, 192);

  // Each nesting construct at the highest valid level within DEFAULT_MAX_DEPTH = 192
  // must succeed under opt-level = 0 without tripping the 512 KiB stack guard.
  let max_expr = nested_paren_sql(usize::from(DEFAULT_MAX_DEPTH) - 1);
  parse_expression(&max_expr).expect("191-deep parentheses fit in DEFAULT_MAX_DEPTH");

  let max_unary = format!("{}1", "- ".repeat(usize::from(DEFAULT_MAX_DEPTH) - 1));
  parse_expression(&max_unary).expect("191-deep unary minus fits in DEFAULT_MAX_DEPTH");

  let max_case = format!(
    "{}1{}",
    "CASE WHEN true THEN ".repeat(90),
    " END".repeat(90)
  );
  parse_expression(&max_case).expect("90-deep CASE fits in DEFAULT_MAX_DEPTH");

  let max_cast = format!(
    "{}1{}",
    "CAST(".repeat(usize::from(DEFAULT_MAX_DEPTH) - 2),
    " AS int)".repeat(usize::from(DEFAULT_MAX_DEPTH) - 2)
  );
  parse_expression(&max_cast).expect("190-deep CAST fits in DEFAULT_MAX_DEPTH");

  let max_select = nested_select(62);
  parse(&max_select).expect("62-level nested expr-subquery SELECT fits in DEFAULT_MAX_DEPTH");

  let max_paren_select = format!("{}SELECT 1{}", "(".repeat(94), ")".repeat(94));
  parse(&max_paren_select).expect("94-level parenthesized SELECT fits in DEFAULT_MAX_DEPTH");

  let max_cte = nested_cte(94);
  parse(&max_cte).expect("94-level nested CTE fits in DEFAULT_MAX_DEPTH");

  let max_join = nested_join(187);
  parse(&max_join).expect("187-level right-nested JOIN fits in DEFAULT_MAX_DEPTH");

  let max_type = nested_type(185);
  parse(&max_type).expect("185-level type modifier fits in DEFAULT_MAX_DEPTH");

  let max_ddl = nested_ddl(185);
  parse(&max_ddl).expect("185-level DDL default fits in DEFAULT_MAX_DEPTH");
}

#[test]
fn flat_oversized_statement_is_rejected_by_the_arena_budget() {
  // About two nodes per term; the default arena budget rejects the statement
  // before the flat pool can grow without bound.
  let sql = format!("SELECT {}1", "1+".repeat(600_000));
  let err = parse(&sql).expect_err("budget must cap a flat statement");
  assert_eq!(err.kind, ErrorKind::Limit);
  assert_eq!(err.sqlstate(), "54001");
}
