//! Regression coverage for the Wave 1 PL/pgSQL correctness fixes.

use std::thread;

use anydb_base::{OwnedDatum, SqlArray, SqlType};
use anydb_pg_plpgsql::{
  CallCfg, Volatility, compile_body, compile_create, compile_do_block, condition_sqlstate,
  sqlstate_match,
};

use crate::support::{MockHost, invoke};

#[test]
fn rows_option_is_parsed() {
  compile_create(
    "CREATE FUNCTION f() RETURNS SETOF int ROWS 100 LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; END; $$;",
  )
  .expect("the ROWS planner hint is accepted");
}

#[test]
fn default_function_volatility_is_volatile() {
  let compiled = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
  )
  .expect("compile");
  assert_eq!(compiled.volatility, Volatility::Volatile);

  let stable = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql STABLE AS $$ BEGIN RETURN 1; END; $$;",
  )
  .expect("compile");
  assert_eq!(stable.volatility, Volatility::Stable);
}

#[test]
fn cast_type_stops_before_following_keywords() {
  for stmt in [
    "IF x::bool AND y THEN PERFORM 1; END IF;",
    "IF x::int IS NULL THEN PERFORM 1; END IF;",
    "IF x::text LIKE 'a%' THEN PERFORM 1; END IF;",
    "IF x::int BETWEEN 1 AND 2 THEN PERFORM 1; END IF;",
    "FOR i IN 1..n::int LOOP PERFORM 1; END LOOP;",
    "CASE x::int WHEN 1 THEN PERFORM 1; ELSE PERFORM 2; END CASE;",
  ] {
    let src = format!("DECLARE x int; y bool; n int; BEGIN {stmt} END;");
    compile_body(&src).unwrap_or_else(|err| panic!("{stmt}: {err}"));
  }
}

#[test]
fn excessive_nesting_is_a_statement_too_complex_error() {
  let src = format!(
    "BEGIN IF {}true THEN NULL; END IF; END;",
    "NOT ".repeat(400)
  );
  let error = compile_body(&src).expect_err("depth limit");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn power_operator_chain_is_iterative_and_bounded_on_2mib_stack() {
  let handle = thread::Builder::new()
    .name(String::from("plpgsql_pow_2mib"))
    .stack_size(2 * 1024 * 1024)
    .spawn(|| {
      let ok_expr = format!("1{}", "^1".repeat(200));
      let ok_src = format!("DECLARE x int; BEGIN x := {ok_expr}; END;");
      compile_body(&ok_src).expect("200-deep power chain compiles within depth limit");

      let unary_src = "DECLARE x int; BEGIN x := 2 ^ -3 ^ +2; END;";
      compile_body(unary_src).expect("right-associative power with unary rhs compiles");

      for count in [500usize, 750usize] {
        let expr = format!("1{}", "^1".repeat(count));
        let body = format!("DECLARE x int; BEGIN x := {expr}; END;");
        let body_err = compile_body(&body).expect_err("power chain exceeding depth limit fails");
        assert_eq!(body_err.sqlstate(), "54001", "N={count}");

        let do_sql = format!("DO $$ {body} $$;");
        let do_err =
          compile_do_block(&do_sql).expect_err("DO power chain exceeding depth limit fails");
        assert_eq!(do_err.sqlstate(), "54001", "DO N={count}");
      }
    })
    .expect("spawn 2 MiB stack thread");
  handle.join().expect("2 MiB stack thread completed cleanly");
}

#[test]
fn condition_names_resolve_from_the_pg19_catalogue() {
  for (name, sqlstate) in [
    ("data_exception", "22000"),
    ("integrity_constraint_violation", "23000"),
    ("syntax_error", "42601"),
    ("insufficient_privilege", "42501"),
    ("duplicate_table", "42P07"),
    ("array_subscript_error", "2202E"),
    ("raise_exception", "P0001"),
    ("no_data_found", "P0002"),
  ] {
    assert_eq!(condition_sqlstate(name), Some(sqlstate), "{name}");
  }
  assert_eq!(condition_sqlstate("not_a_condition"), None);
}

#[test]
fn category_sqlstates_match_their_subclasses() {
  assert!(sqlstate_match("22000", "22012"));
  assert!(sqlstate_match("55000", "55P03"));
  assert!(sqlstate_match("22", "22012"));
  assert!(!sqlstate_match("00000", "22012"));
  assert!(!sqlstate_match("22000", "23000"));
}

#[test]
fn exception_handlers_accept_catalogue_condition_names() {
  let src = "BEGIN BEGIN PERFORM 1; EXCEPTION WHEN data_exception THEN NULL; WHEN integrity_constraint_violation THEN NULL; END; END;";
  compile_body(src).expect("catalogue condition names compile");
}

#[test]
fn foreach_in_array_executes() {
  compile_body(
    "DECLARE v_db TEXT; BEGIN FOREACH v_db IN ARRAY ARRAY['postgres', 'template1'] LOOP PERFORM 1; END LOOP; END;",
  )
  .expect("00_acl style FOREACH compiles");

  let compiled = compile_create(
    "CREATE FUNCTION sum_arr(xs int[]) RETURNS int LANGUAGE plpgsql AS $$ DECLARE x int; acc int := 0; BEGIN FOREACH x IN ARRAY xs LOOP IF x IS NOT NULL THEN acc := acc + x; END IF; END LOOP; RETURN acc; END; $$;",
  )
  .expect("FOREACH function compiles");
  let arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[OwnedDatum::Int4(10), OwnedDatum::Null, OwnedDatum::Int4(5)],
  )
  .expect("array");
  let mut host = MockHost::default();
  let res = invoke(
    &compiled,
    &mut host,
    &[OwnedDatum::Array(arr)],
    CallCfg::default(),
  )
  .expect("FOREACH executes");
  assert_eq!(res.scalar, Some(OwnedDatum::Int4(15)));

  let mut host = MockHost::default();
  let res_null = invoke(
    &compiled,
    &mut host,
    &[OwnedDatum::Null],
    CallCfg::default(),
  )
  .expect("FOREACH on NULL executes zero times");
  assert_eq!(res_null.scalar, Some(OwnedDatum::Int4(0)));
}

#[test]
fn nested_array_constructors_compile_and_lower() {
  for body in [
    "RETURN ARRAY[[1, 2], [3, 4]];",
    "RETURN ARRAY[ARRAY[1, 2], ARRAY[3, 4]];",
  ] {
    let src =
      format!("CREATE FUNCTION f() RETURNS int[] LANGUAGE plpgsql AS $$ BEGIN {body} END; $$;");
    let compiled = compile_create(&src).unwrap_or_else(|err| panic!("{body}: {err}"));
    let mut host = MockHost::default();
    invoke(&compiled, &mut host, &[], CallCfg::default())
      .unwrap_or_else(|err| panic!("{body}: {err}"));
    let nested_cnt = host
      .eval_li
      .iter()
      .filter(|(sql, _)| sql == "ARRAY[$1, $2]")
      .count();
    assert!(
      nested_cnt >= 3,
      "{body}: expected nested constructors, got {:?}",
      host.eval_li
    );
  }
}
