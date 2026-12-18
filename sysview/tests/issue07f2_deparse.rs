//! Issue 07f2: deparser fixes for trim, quantified subqueries and DDL.

use anydb_pg_parser::parse;
use anydb_pg_sysview::deparse::{deparse_expr_sql, deparse_sql};

fn assert_parses(sql: &str) {
  parse(sql).unwrap_or_else(|err| panic!("deparsed SQL does not parse: {sql}\n{err}"));
}

#[test]
fn trim_renders_characters_before_source() {
  for sql in [
    "trim(BOTH 'x' FROM 'xxa')",
    "trim(LEADING 'x' FROM 'xxa')",
    "trim('xxa')",
  ] {
    let out = deparse_expr_sql(sql).expect("deparse trim");
    assert_parses(&format!("SELECT {out}"));
  }
  let out = deparse_expr_sql("trim(BOTH 'x' FROM 'xxa')").expect("deparse trim");
  assert_eq!(out, "TRIM('x' FROM 'xxa')");
}

#[test]
fn named_arguments_deparse_as_arrow_form() {
  let out = deparse_expr_sql("f(a => 1, b := 'x')").expect("deparse named args");
  assert_eq!(out, "f(a => 1, b => 'x')");
  assert_parses(&format!("SELECT {out}"));
}

#[test]
fn quantified_subquery_does_not_double_wrap() {
  let out = deparse_expr_sql("x = ANY(SELECT 1)").expect("deparse quantified");
  assert!(out.contains("ANY (SELECT 1)"), "{out}");
  assert!(!out.contains("((SELECT"), "{out}");
  assert_parses(&format!("SELECT {out}"));
}

#[test]
fn not_like_any_keeps_the_negation() {
  let out = deparse_expr_sql("x NOT LIKE ANY(ARRAY['a%'])").expect("deparse not like any");
  assert!(out.contains("NOT LIKE ANY"), "{out}");
  assert_parses(&format!("SELECT {out}"));

  let out = deparse_expr_sql("x NOT ILIKE ANY(ARRAY['a%'])").expect("deparse not ilike any");
  assert!(out.contains("NOT ILIKE ANY"), "{out}");
  assert_parses(&format!("SELECT {out}"));
}

#[test]
fn create_function_keeps_or_replace() {
  let plain = deparse_sql("CREATE FUNCTION f() RETURNS int4 LANGUAGE sql AS 'SELECT 1'")
    .expect("deparse create function");
  assert!(plain.starts_with("CREATE FUNCTION "), "{plain}");
  let replaced =
    deparse_sql("CREATE OR REPLACE FUNCTION f() RETURNS int4 LANGUAGE sql AS 'SELECT 1'")
      .expect("deparse replace function");
  assert!(
    replaced.starts_with("CREATE OR REPLACE FUNCTION "),
    "{replaced}"
  );
}

#[test]
fn alter_column_renders_its_target_type() {
  for (sql, expected) in [
    (
      "ALTER TABLE t ALTER COLUMN c TYPE int8",
      "ALTER COLUMN c TYPE bigint",
    ),
    (
      "ALTER TABLE t ALTER COLUMN c SET NOT NULL",
      "ALTER COLUMN c SET NOT NULL",
    ),
    (
      "ALTER TABLE t ALTER COLUMN c SET DEFAULT 1",
      "ALTER COLUMN c SET DEFAULT 1",
    ),
    (
      "ALTER TABLE t ALTER COLUMN c SET DATA TYPE text",
      "ALTER COLUMN c SET DATA TYPE text",
    ),
  ] {
    let out = deparse_sql(sql).expect(sql);
    assert!(out.contains(expected), "{sql}: {out}");
    assert_parses(&out);
  }
}
