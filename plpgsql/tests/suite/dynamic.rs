//! Dynamic `EXECUTE` and embedded SQL parameter-binding tests.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::CallCfg;

use crate::support::{MockHost, Outcome, compile, invoke, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn execute_with_using_and_into_record() {
  let func = compile(
    r#"
    CREATE FUNCTION fetch_one(tbl text, min_v int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      rec record;
    BEGIN
      EXECUTE 'SELECT v FROM ' || tbl || ' WHERE v > $1' INTO rec USING min_v;
      RETURN rec.v;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(42)]]));
  let result = invoke(
    &func,
    &mut host,
    &[text("ledger"), int(10)],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(result.scalar, Some(int(42)));
  assert_eq!(host.sql_li(), vec!["SELECT v FROM ledger WHERE v > $1"]);
  assert_eq!(host.last_param_li(), vec![int(10)]);
}

#[test]
fn execute_into_strict_record_without_fields_checks_row_count() {
  let func = compile(
    r#"
    CREATE FUNCTION strict_rec() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE rec record;
    BEGIN
      EXECUTE 'SELECT ' || 'v FROM t' INTO STRICT rec;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], Vec::new()));
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("no rows");
  assert_eq!(error.sqlstate(), "P0002");

  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(1)], vec![int(2)]]));
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("too many rows");
  assert_eq!(error.sqlstate(), "P0003");
}

#[test]
fn zero_row_non_strict_into_leaves_the_record_unassigned() {
  let func = compile(
    r#"
    CREATE FUNCTION lost_rec() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE rec record;
    BEGIN
      EXECUTE 'SELECT v FROM t' INTO rec;
      RETURN rec.v;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], Vec::new()));
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("unassigned");
  assert_eq!(error.sqlstate(), "42703");
}

#[test]
fn dynamic_into_record_uses_the_branch_column_list() {
  let func = compile(
    r#"
    CREATE FUNCTION branch_rec(flag bool) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE rec record;
    BEGIN
      IF flag THEN
        EXECUTE 'SELECT 1 AS a' INTO rec;
        RETURN rec.a;
      ELSE
        EXECUTE 'SELECT 2 AS a, 3 AS b' INTO rec;
        RETURN rec.a + rec.b;
      END IF;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["a"], vec![vec![int(1)]]));
  let result = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Bool(true)],
    CallCfg::nested(),
  )
  .expect("one");
  assert_eq!(result.scalar, Some(int(1)));

  let mut host = MockHost::new().with_result(outcome(&["a", "b"], vec![vec![int(2), int(3)]]));
  let result = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Bool(false)],
    CallCfg::nested(),
  )
  .expect("two");
  assert_eq!(result.scalar, Some(int(5)));
}

#[test]
fn execute_strict_requires_one_row() {
  let func = compile(
    r#"
    CREATE FUNCTION fetch_strict() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      EXECUTE 'SELECT v FROM t' INTO STRICT value;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], Vec::new()));
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("no rows");
  assert_eq!(error.sqlstate(), "P0002");
}

#[test]
fn select_into_substitutes_var_and_param() {
  let func = compile(
    r#"
    CREATE FUNCTION lookup(a int, b int, floor int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE total int;
    BEGIN
      SELECT a + b INTO total FROM t WHERE x > floor;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["sum"], vec![vec![int(30)]]));
  let result = invoke(
    &func,
    &mut host,
    &[int(10), int(20), int(5)],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(result.scalar, Some(int(30)));
  assert_eq!(host.sql_li(), vec!["SELECT $1 + $2 FROM t WHERE x > $3"]);
  assert_eq!(host.last_param_li(), vec![int(10), int(20), int(5)]);
}

#[test]
fn insert_returning_into_target() {
  let func = compile(
    r#"
    CREATE FUNCTION bump(key int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE got int;
    BEGIN
      UPDATE t SET v = v + 1 WHERE id = key RETURNING v INTO got;
      RETURN got;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(7)]]));
  let result = invoke(&func, &mut host, &[int(1)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(7)));
  assert_eq!(
    host.sql_li(),
    vec!["UPDATE t SET v = v + 1 WHERE id = $1 RETURNING v"]
  );
  assert_eq!(host.last_param_li(), vec![int(1)]);
}

#[test]
fn perform_discards_row_and_updates_row_count() {
  let func = compile(
    r#"
    CREATE FUNCTION cleanup() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE affected int;
    BEGIN
      DELETE FROM t WHERE expired;
      GET DIAGNOSTICS affected = ROW_COUNT;
      RETURN affected;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&[], Vec::new()));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Int8(0)));
  assert_eq!(host.sql_li(), vec!["DELETE FROM t WHERE expired"]);
}

#[test]
fn execute_dynamic_statement_without_result() {
  let func = compile(
    r#"
    CREATE FUNCTION truncate_all(name text) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      EXECUTE 'TRUNCATE ' || name;
      RETURN 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[text("ledger")], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.sql_li(), vec!["TRUNCATE ledger"]);
}

#[test]
fn host_expression_fallback_is_used_for_function_call() {
  let func = compile(
    r#"
    CREATE FUNCTION shaped(name text, n int) RETURNS text LANGUAGE plpgsql AS $$
    BEGIN
      RETURN upper(name) || ':' || abs(n);
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[text("abc"), int(-5)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("ABC:5")));
  assert_eq!(host.eval_li.len(), 2);
  assert_eq!(host.eval_li[0].0, "upper($1)");
  assert_eq!(host.eval_li[1].0, "abs($1)");
}

#[test]
fn relation_position_is_not_substituted_as_a_variable() {
  let func = compile(
    r#"
    CREATE FUNCTION find(t text) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE got int;
    BEGIN
      SELECT v INTO got FROM t WHERE name = t;
      RETURN got;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(3)]]));
  let result = invoke(&func, &mut host, &[text("alice")], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(3)));
  assert_eq!(host.sql_li(), vec!["SELECT v FROM t WHERE name = $1"]);
  assert_eq!(host.last_param_li(), vec![text("alice")]);
}

#[test]
fn for_record_in_execute_with_using() {
  let func = compile(
    r#"
    CREATE FUNCTION dynamic_loop(min_v int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      rec record;
      total int := 0;
    BEGIN
      FOR rec IN EXECUTE 'SELECT v FROM t WHERE v > $1' USING min_v LOOP
        total := total + rec.v;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(5)], vec![int(6)]]));
  let result = invoke(&func, &mut host, &[int(4)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(11)));
  assert_eq!(host.sql_li(), vec!["SELECT v FROM t WHERE v > $1"]);
  assert_eq!(host.last_param_li(), vec![int(4)]);
}

#[test]
fn row_count_reads_the_command_tag() {
  let func = compile(
    r#"
    CREATE FUNCTION touch() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE affected int;
    BEGIN
      UPDATE t SET v = 1;
      GET DIAGNOSTICS affected = ROW_COUNT;
      RETURN affected;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(Outcome::tagged("UPDATE 3"));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Int8(3)));
}

#[test]
fn with_select_into_extracts_the_target() {
  let func = compile(
    r#"
    CREATE FUNCTION cte_into() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      WITH x AS (SELECT 1 AS n) SELECT n INTO value FROM x;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["n"], vec![vec![int(1)]]));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
  assert!(!host.sql_li()[0].contains("INTO"));
}

#[test]
fn unsupported_local_operator_falls_back_to_the_host() {
  let func = compile(
    r#"
    CREATE FUNCTION host_add(a text, b int) RETURNS text LANGUAGE plpgsql AS $$
    BEGIN
      RETURN a + b;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[text("x"), int(1)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Null));
  assert_eq!(host.eval_li[0].0, "$1 + $2");
}
