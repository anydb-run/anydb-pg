//! `EXCEPTION`, savepoint and stacked-diagnostics integration tests.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::{CallCfg, NoticeLevel};

use crate::support::{MockHost, compile, invoke, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn catches_and_restores_transaction_usable_state() {
  let func = compile(
    r#"
    CREATE FUNCTION guarded() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      value text := 'before';
      code text;
      message text;
      detail text;
      hint text;
      total int := 0;
    BEGIN
      BEGIN
        value := 'inside';
        RAISE EXCEPTION 'boom %', 7 USING DETAIL = 'the detail', HINT = 'the hint';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS
          code = RETURNED_SQLSTATE,
          message = MESSAGE_TEXT,
          detail = PG_EXCEPTION_DETAIL,
          hint = PG_EXCEPTION_HINT;
        value := value || ':' || message;
      END;
      PERFORM count(*) FROM ledger;
      total := total + 1;
      RETURN value || ':' || code || ':' || detail || ':' || hint || ':' || total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["count"], vec![vec![int(3)]]));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("handler catches");
  assert_eq!(
    result.scalar,
    Some(text("inside:boom 7:P0001:the detail:the hint:1"))
  );
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.release_cnt, 0);
  assert_eq!(host.depth, 0);
  assert_eq!(host.max_depth, 1);
  // The statement after the handler still runs against a usable transaction.
  assert_eq!(host.sql_li(), vec!["SELECT count ( * ) FROM ledger"]);
}

#[test]
fn normal_block_releases_savepoint() {
  let func = compile(
    r#"
    CREATE FUNCTION clean() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int := 1;
    BEGIN
      BEGIN
        value := value + 1;
      EXCEPTION WHEN OTHERS THEN
        value := 100;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(2)));
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.release_cnt, 1);
  assert_eq!(host.rollback_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn for_query_does_not_swallow_user_no_data_found() {
  let func = compile(
    r#"
    CREATE FUNCTION for_raise() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      r record;
    BEGIN
      FOR r IN SELECT 1 AS n LOOP
        RAISE EXCEPTION 'boom' USING ERRCODE = '02000';
      END LOOP;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["n"], vec![vec![int(1)]]));
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("user 02000 propagates");
  assert_eq!(error.sqlstate(), "02000");
  assert_eq!(error.to_string(), "boom");
  assert_eq!(host.push_cnt, 0);
}

#[test]
fn nested_handler_rethrow_reaches_outer_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION nested() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      value text := 'start';
      message text;
    BEGIN
      BEGIN
        BEGIN
          RAISE EXCEPTION 'inner';
        EXCEPTION WHEN OTHERS THEN
          RAISE;
        END;
        value := 'unreachable';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS message = MESSAGE_TEXT;
        value := value || ':' || message;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("outer catches");
  assert_eq!(result.scalar, Some(text("start:inner")));
  assert_eq!(host.push_cnt, 2);
  assert_eq!(host.rollback_cnt, 2);
  assert_eq!(host.release_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn unhandled_exception_rolls_back_and_propagates() {
  let func = compile(
    r#"
    CREATE FUNCTION fail() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        RAISE EXCEPTION 'no handler' USING ERRCODE = '22012';
      EXCEPTION WHEN division_by_zero THEN
        RAISE;
      END;
      RETURN 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("propagates");
  assert_eq!(error.sqlstate(), "22012");
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.depth, 0);
}

#[test]
fn condition_sqlstate_and_others_matching() {
  let func = compile(
    r#"
    CREATE FUNCTION matching() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE result text := '';
    BEGIN
      BEGIN
        RAISE EXCEPTION USING ERRCODE = '22012', MESSAGE = 'dividing';
      EXCEPTION WHEN division_by_zero THEN
        result := 'division';
      END;
      BEGIN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'duplicate';
      EXCEPTION WHEN unique_violation OR OTHERS THEN
        result := result || ':other';
      END;
      RETURN result;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("division:other")));
}

#[test]
fn notice_output() {
  let func = compile(
    r#"
    CREATE FUNCTION notices() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RAISE NOTICE 'hello %', 5;
      RAISE WARNING USING MESSAGE = 'careful', HINT = 'look';
      RETURN 9;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(9)));
  assert_eq!(host.notice_li.len(), 2);
  assert_eq!(
    host.notice_li[0],
    (NoticeLevel::Notice, "hello 5".to_owned())
  );
  assert_eq!(host.notice_li[1].0, NoticeLevel::Warning);
  assert_eq!(host.notice_li[1].1, "careful");
}

#[test]
fn select_into_strict_no_row_and_too_many_row() {
  let one = compile(
    r#"
    CREATE FUNCTION strict_one() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      SELECT v INTO STRICT value FROM t;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], Vec::new()));
  let error = invoke(&one, &mut host, &[], CallCfg::nested()).expect_err("no rows");
  assert_eq!(error.sqlstate(), "P0002");

  let many = compile(
    r#"
    CREATE FUNCTION strict_many() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      SELECT v INTO STRICT value FROM t;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(1)], vec![int(2)]]));
  let error = invoke(&many, &mut host, &[], CallCfg::nested()).expect_err("too many");
  assert_eq!(error.sqlstate(), "P0003");
}

#[test]
fn runtime_errors_report_their_sqlstates() {
  enum Arg {
    Int(i32),
    Bool(bool),
  }

  struct Case {
    name: &'static str,
    sql: &'static str,
    args: &'static [Arg],
    sqlstate: &'static str,
  }

  let cases = [
    Case {
      name: "case_without_else_raises_case_not_found",
      sql: r#"
    CREATE FUNCTION missing_case(v int) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      CASE v
      WHEN 1 THEN RETURN 10;
      END CASE;
      RETURN 0;
    END;
    $$;
    "#,
      args: &[Arg::Int(7)],
      sqlstate: "20000",
    },
    Case {
      name: "scalar_function_without_return_is_an_error",
      sql: r#"
    CREATE FUNCTION no_return(flag bool) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      IF flag THEN
        RETURN 1;
      END IF;
    END;
    $$;
    "#,
      args: &[Arg::Bool(false)],
      sqlstate: "2F005",
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let args: Vec<OwnedDatum> = case
      .args
      .iter()
      .map(|arg| match arg {
        Arg::Int(value) => int(*value),
        Arg::Bool(value) => OwnedDatum::Bool(*value),
      })
      .collect();
    let error = invoke(&func, &mut host, &args, CallCfg::nested()).expect_err(case.name);
    assert_eq!(error.sqlstate(), case.sqlstate, "{}", case.name);
  }
}

#[test]
fn stacked_context_is_populated() {
  let func = compile(
    r#"
    CREATE FUNCTION contextual() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE context text;
    BEGIN
      BEGIN
        RAISE EXCEPTION 'with context';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS context = PG_EXCEPTION_CONTEXT;
      END;
      IF context IS NULL THEN
        RETURN 'missing';
      END IF;
      RETURN context;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  match result.scalar {
    Some(OwnedDatum::Text(value)) => assert!(value.as_str().contains("PL/pgSQL function")),
    other => panic!("unexpected result: {other:?}"),
  }
}

#[test]
fn declaration_initializer_bypasses_the_block_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION default_guard() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      DECLARE bad int := 1 / 0;
      BEGIN
        NULL;
      EXCEPTION WHEN division_by_zero THEN
        RETURN 1;
      END;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  // PostgreSQL runs declaration initializers before entering the block's
  // exception scope, so this block's own handler cannot catch the error.
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("propagates");
  assert_eq!(error.sqlstate(), "22012");
  assert_eq!(host.push_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn constant_and_not_null_initializers_run_before_the_body() {
  let constant = compile(
    r#"
    CREATE FUNCTION constant_init() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE k CONSTANT int := 42;
    BEGIN
      RETURN k;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&constant, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(42)));

  let not_null = compile(
    r#"
    CREATE FUNCTION not_null_init() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE x int NOT NULL := 1;
    BEGIN
      RETURN x;
    END;
    $$;
    "#,
  );
  let result = invoke(&not_null, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
}

#[test]
fn outer_handler_catches_a_declaration_initializer_error() {
  let func = compile(
    r#"
    CREATE FUNCTION outer_guard() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        DECLARE bad int := 1 / 0;
        BEGIN
          RETURN 0;
        EXCEPTION WHEN division_by_zero THEN
          RETURN 99;
        END;
      EXCEPTION WHEN division_by_zero THEN
        RETURN 1;
      END;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("outer catches");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.depth, 0);
}

#[test]
fn stacked_diagnostics_restore_after_nested_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION nested_diag() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE inner_msg text; outer_msg text;
    BEGIN
      BEGIN
        RAISE EXCEPTION 'outer-error';
      EXCEPTION WHEN OTHERS THEN
        BEGIN
          RAISE EXCEPTION 'inner-error';
        EXCEPTION WHEN OTHERS THEN
          GET STACKED DIAGNOSTICS inner_msg = MESSAGE_TEXT;
        END;
        GET STACKED DIAGNOSTICS outer_msg = MESSAGE_TEXT;
      END;
      RETURN outer_msg || ':' || inner_msg;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("outer-error:inner-error")));
}

#[test]
fn exit_leaves_a_labeled_block_from_its_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION handler_exit() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int := 0;
    BEGIN
      <<guard>> BEGIN
        RAISE EXCEPTION 'boom';
      EXCEPTION WHEN OTHERS THEN
        value := 1;
        EXIT guard;
        value := 2;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("exits handler");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.depth, 0);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.release_cnt, 0);
}

#[test]
fn raise_using_a_named_condition_sets_its_sqlstate() {
  let func = compile(
    r#"
    CREATE FUNCTION named_errcode() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        RAISE EXCEPTION USING ERRCODE = 'division_by_zero', MESSAGE = 'named';
      EXCEPTION WHEN division_by_zero THEN
        RETURN 1;
      END;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
}

#[test]
fn raise_format_arguments_populate_the_context() {
  struct Case {
    name: &'static str,
    sql: &'static str,
    args: &'static [(&'static str, i32)],
  }

  let cases = [
    Case {
      name: "raise_with_format_arguments_populates_the_context",
      sql: r#"
    CREATE FUNCTION formatted_raise() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE message text; context text;
    BEGIN
      BEGIN
        RAISE EXCEPTION 'boom %', 7;
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS message = MESSAGE_TEXT, context = PG_EXCEPTION_CONTEXT;
      END;
      RETURN message || '|' || context;
    END;
    $$;
    "#,
      args: &[],
    },
    Case {
      name: "runtime_raise_format_still_populates_the_context",
      sql: r#"
    CREATE FUNCTION dynamic_raise(fmt text, arg int) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE message text; context text;
    BEGIN
      BEGIN
        RAISE EXCEPTION fmt, arg;
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS message = MESSAGE_TEXT, context = PG_EXCEPTION_CONTEXT;
      END;
      RETURN message || '|' || context;
    END;
    $$;
    "#,
      args: &[("boom %", 7)],
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let args: Vec<OwnedDatum> = case
      .args
      .iter()
      .flat_map(|(fmt, arg)| [text(fmt), int(*arg)])
      .collect();
    let result = invoke(&func, &mut host, &args, CallCfg::nested()).expect(case.name);
    match result.scalar {
      Some(OwnedDatum::Text(value)) => {
        let value = value.as_str();
        assert!(
          value.starts_with("boom 7|"),
          "{}: unexpected text: {value}",
          case.name
        );
        assert!(
          value.contains("PL/pgSQL function"),
          "{}: missing context: {value}",
          case.name
        );
      }
      other => panic!("{}: unexpected result: {other:?}", case.name),
    }
  }
}

#[test]
fn handler_only_constructs_outside_a_handler_are_errors() {
  struct Case {
    name: &'static str,
    sql: &'static str,
    sqlstate: &'static str,
  }

  let cases = [
    Case {
      name: "bare_raise_outside_a_handler_is_an_error",
      sql: r#"
    CREATE FUNCTION stray_raise() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RAISE;
    END;
    $$;
    "#,
      sqlstate: "P0001",
    },
    Case {
      name: "stacked_diagnostics_outside_a_handler_is_an_error",
      sql: r#"
    CREATE FUNCTION stray_diag() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE message text;
    BEGIN
      GET STACKED DIAGNOSTICS message = MESSAGE_TEXT;
      RETURN 0;
    END;
    $$;
    "#,
      sqlstate: "0Z002",
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err(case.name);
    assert_eq!(error.sqlstate(), case.sqlstate, "{}", case.name);
  }
}

#[test]
fn staged_initializers_run_and_are_checked_at_declaration() {
  struct Case {
    name: &'static str,
    sql: &'static str,
  }

  let cases = [
    Case {
      name: "staged_constant_initializer_runs_at_declaration",
      sql: r#"
    CREATE FUNCTION staged_constant(x text) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE k CONSTANT text := upper(x);
    BEGIN
      RETURN k;
    END;
    $$;
    "#,
    },
    Case {
      name: "staged_not_null_initializer_is_checked_at_declaration",
      sql: r#"
    CREATE FUNCTION staged_not_null(x text) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE k text NOT NULL := upper(x);
    BEGIN
      RETURN k;
    END;
    $$;
    "#,
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let result = invoke(&func, &mut host, &[text("abc")], CallCfg::nested()).expect(case.name);
    assert_eq!(result.scalar, Some(text("ABC")), "{}", case.name);
  }
}

#[test]
fn staged_not_null_initializer_rejects_null_before_the_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION staged_not_null_null(x text) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        DECLARE k text NOT NULL := upper(x);
        BEGIN
          RETURN 0;
        EXCEPTION WHEN null_value_not_allowed THEN
          RETURN 2;
        END;
      EXCEPTION WHEN null_value_not_allowed THEN
        RETURN 1;
      END;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result =
    invoke(&func, &mut host, &[OwnedDatum::Null], CallCfg::nested()).expect("outer catches");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.push_cnt, 1);
}

#[test]
fn sequential_staged_initializers_see_earlier_variables() {
  let func = compile(
    r#"
    CREATE FUNCTION staged_chain(x text) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      a text := upper(x);
      b CONSTANT text := a || '!';
    BEGIN
      RETURN b;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[text("abc")], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("ABC!")));
}

#[test]
fn staged_initializer_error_bypasses_the_declaring_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION staged_guard(x int) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        DECLARE bad int := (SELECT 1 / 0) + abs(x);
        BEGIN
          RETURN 0;
        EXCEPTION WHEN division_by_zero THEN
          RETURN 2;
        END;
      EXCEPTION WHEN division_by_zero THEN
        RETURN 1;
      END;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(-3)], CallCfg::nested()).expect("outer catches");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.depth, 0);
}

#[test]
fn constant_record_default_does_not_hit_a_constant_assignment() {
  let func = compile(
    r#"
    CREATE FUNCTION constant_record() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE r CONSTANT record := NULL;
    BEGIN
      RETURN 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
}
