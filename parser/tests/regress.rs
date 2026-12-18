//! Self-contained PostgreSQL parser regression unit tests.
//!
//! Full official PostgreSQL `src/test/regress/sql` corpus parsing lives in the
//! independent `compat` repository (`compat/pg/regress`).

use anydb_pg_parser::{ErrorKind, parse};

#[test]
fn malformed_statements_are_rejected() {
  for sql in [
    "json_object(",
    "ANALYZE ((((",
    "WITH a AS (SELECT 1) bogus",
    "foo bar",
    "123",
    "SELEC 1",
    "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1;",
  ] {
    let error = parse(sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
  }
}

#[test]
fn deep_nesting_hits_the_depth_limit() {
  let explain = "EXPLAIN ".repeat(300) + "SELECT 1";
  let prepare = "PREPARE p AS ".repeat(300) + "SELECT 1";
  let with = "WITH cte AS (".repeat(300) + "SELECT 1" + &")".repeat(300);
  for sql in [explain, prepare, with] {
    let error = parse(&sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Limit, "{error}");
  }
}

#[test]
fn extension_types_and_named_parameters_parse() {
  let src = "SELECT i8 '1', u8 '2', u16 '3', u32 '4', u64 '5', i128 '6', u128 '7', \
             :name, $1, a::i64 + :n FROM t WHERE x = :name";
  let parsed = parse(src).expect("extension types and parameters");
  assert_eq!(parsed.stmt_li.len(), 1);
}

#[test]
fn nested_call_depth_stops_before_the_thread_stack() {
  // Nested function calls cost far more parser frames than the depth counter
  // assumed, so the stack budget must reject them before the 2 MiB test
  // thread overflows.
  let call_sql = format!("SELECT {}1{}", "abs(".repeat(4_000), ")".repeat(4_000));
  let subselect = format!("SELECT {}1{}", "(SELECT ".repeat(4_000), ")".repeat(4_000));
  for sql in [call_sql, subselect] {
    let error = parse(&sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Limit, "{error}");
    assert_eq!(error.sqlstate(), "54001");
  }
}

#[test]
fn bounded_seed_token_soup_never_panics() {
  const TOKEN_LI: &[&str] = &[
    "SELECT", "FROM", "WHERE", "(", ")", ",", "1", "'a'", "a", "t", "+", "-", "*", "/", "=", "<",
    ">", "AND", "OR", "NOT", "NULL", "IS", "IN", "BETWEEN", "CASE", "WHEN", "THEN", "ELSE", "END",
    "CAST", "AS", "int", "text", "::", "[", "]", ".", "JOIN", "ON", "GROUP", "BY", "ORDER",
    "LIMIT", "OFFSET", "WITH", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE", "CREATE",
    "TABLE", "VIEW", "INDEX", "DISTINCT", "UNION", "ALL", "EXISTS", "ARRAY", "ROW", "LATERAL",
    "$1", ":p", "/*", "*/", "--", "\n", ";", "E'\\n'", "u&'a'", "{", "}", "&", "|", "^",
  ];
  // A fixed splitmix64 stream keeps the corpus identical on every run.
  let mut state = 0x9e37_79b9_7f4a_7c15u64;
  for _ in 0..20_000 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let len = (state as usize % 48) + 1;
    let mut sql = String::new();
    for _ in 0..len {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      sql.push_str(TOKEN_LI[state as usize % TOKEN_LI.len()]);
      sql.push(' ');
    }
    // Any structured diagnostic is acceptable; a panic or abort is not.
    let _ = parse(&sql);
  }
}
