//! Control-flow pattern matching and CASE evaluation integration tests.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::CallCfg;

use crate::support::{MockHost, compile, invoke};

#[test]
fn like_honours_the_default_escape() {
  let func = compile(
    r#"
    CREATE FUNCTION literal_percent(v text) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN v LIKE 'a\%b';
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let hit = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Text("a%b".into())],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(hit.scalar, Some(OwnedDatum::Bool(true)));
  let miss = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Text("axb".into())],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(miss.scalar, Some(OwnedDatum::Bool(false)));
}

#[test]
fn like_and_ilike_boundary_cases() {
  let func_like = compile(
    r#"
    CREATE FUNCTION match_like(v text, pat text) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN v LIKE pat;
    END;
    $$;
    "#,
  );
  let func_ilike = compile(
    r#"
    CREATE FUNCTION match_ilike(v text, pat text) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN v ILIKE pat;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();

  let run = |f: &anydb_pg_plpgsql::CompiledFunction,
             v: OwnedDatum,
             pat: OwnedDatum,
             host: &mut MockHost| {
    invoke(f, host, &[v, pat], CallCfg::nested())
      .expect("runs")
      .scalar
  };

  // Multi-byte UTF-8 single-char `_` and cross-symbol `%`.
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("中ab文".into()),
      OwnedDatum::Text("中__文".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(true))
  );
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("中文示例".into()),
      OwnedDatum::Text("中%例".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(true))
  );
  // Empty string and NULL operands.
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("".into()),
      OwnedDatum::Text("%".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(true))
  );
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("".into()),
      OwnedDatum::Text("_".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(false))
  );
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Null,
      OwnedDatum::Text("%".into()),
      &mut host
    ),
    Some(OwnedDatum::Null)
  );
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("abc".into()),
      OwnedDatum::Null,
      &mut host
    ),
    Some(OwnedDatum::Null)
  );
  // Case folding with ILIKE vs LIKE.
  assert_eq!(
    run(
      &func_like,
      OwnedDatum::Text("Alpha".into()),
      OwnedDatum::Text("alpha%".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(false))
  );
  assert_eq!(
    run(
      &func_ilike,
      OwnedDatum::Text("Alpha".into()),
      OwnedDatum::Text("alpha%".into()),
      &mut host
    ),
    Some(OwnedDatum::Bool(true))
  );
  // Trailing escape returns SQLSTATE 22023.
  let err = invoke(
    &func_like,
    &mut host,
    &[
      OwnedDatum::Text("abc".into()),
      OwnedDatum::Text("abc\\".into()),
    ],
    CallCfg::nested(),
  )
  .expect_err("trailing backslash must error");
  assert_eq!(err.sqlstate(), "22023");
}

#[test]
fn case_evaluates_its_operand_once() {
  struct Case {
    name: &'static str,
    sql: &'static str,
  }

  let cases = [
    Case {
      name: "case_expression_evaluates_its_operand_once",
      sql: r#"
    CREATE FUNCTION case_operand_expr() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      a text := 'x';
      b text := 'y';
    BEGIN
      RETURN CASE now()
        WHEN upper(a) THEN 'first'
        WHEN upper(b) THEN 'second'
        ELSE 'none'
      END;
    END;
    $$;
    "#,
    },
    Case {
      name: "case_statement_evaluates_its_operand_once",
      sql: r#"
    CREATE FUNCTION case_operand_stmt() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      r text;
      a text := 'x';
      b text := 'y';
    BEGIN
      CASE now()
      WHEN upper(a) THEN r := 'first';
      WHEN upper(b) THEN r := 'second';
      ELSE r := 'none';
      END CASE;
      RETURN r;
    END;
    $$;
    "#,
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect(case.name);
    assert_eq!(
      result.scalar,
      Some(OwnedDatum::Text("none".into())),
      "{}",
      case.name
    );
    let count = host
      .eval_li
      .iter()
      .filter(|(sql, _)| sql == "now()")
      .count();
    assert_eq!(
      count, 1,
      "{}: simple CASE operand must be evaluated once",
      case.name
    );
  }
}
