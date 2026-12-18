//! Non-atomic procedure transaction control tests.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::CallCfg;

use crate::support::{MockHost, compile, invoke, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

#[test]
fn top_level_procedure_can_commit() {
  let func = compile(
    r#"
    CREATE PROCEDURE do_work() LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM 1;
      COMMIT;
      PERFORM 2;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  invoke(&func, &mut host, &[], CallCfg::top_level_call(false)).expect("runs");
  assert_eq!(host.commit_cnt, 1);
  assert_eq!(host.rollback_txn_cnt, 0);
  assert_eq!(host.sql_li().len(), 2);
}

#[test]
fn explicit_transaction_forbids_commit() {
  let func = compile(
    r#"
    CREATE PROCEDURE do_work() LANGUAGE plpgsql AS $$
    BEGIN
      COMMIT;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::top_level_call(true))
    .expect_err("explicit transaction blocks COMMIT");
  assert_eq!(error.sqlstate(), "2D000");
  assert_eq!(host.commit_cnt, 0);
}

#[test]
fn normal_function_cannot_commit() {
  let func = compile(
    r#"
    CREATE FUNCTION bad() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      COMMIT;
      RETURN 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error =
    invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("functions cannot commit");
  assert_eq!(error.sqlstate(), "2D000");
}

#[test]
fn nested_procedure_call_cannot_commit() {
  let func = compile(
    r#"
    CREATE PROCEDURE nested() LANGUAGE plpgsql AS $$
    BEGIN
      ROLLBACK;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("nested call");
  assert_eq!(error.sqlstate(), "2D000");
}

#[test]
fn exception_block_forbids_commit() {
  let func = compile(
    r#"
    CREATE PROCEDURE guarded() LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        COMMIT;
      EXCEPTION WHEN OTHERS THEN
        RAISE;
      END;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::top_level_call(false))
    .expect_err("exception block is a subtransaction");
  assert_eq!(error.sqlstate(), "2D000");
  assert_eq!(host.commit_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn rollback_at_top_level_non_atomic_procedure() {
  let func = compile(
    r#"
    CREATE PROCEDURE undo() LANGUAGE plpgsql AS $$
    BEGIN
      ROLLBACK;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  invoke(&func, &mut host, &[], CallCfg::top_level_call(false)).expect("runs");
  assert_eq!(host.rollback_txn_cnt, 1);
}

#[test]
fn materialized_cursor_survives_commit() {
  let func = compile(
    r#"
    CREATE PROCEDURE sum_commit(OUT total int) LANGUAGE plpgsql AS $$
    DECLARE rec record;
    BEGIN
      total := 0;
      FOR rec IN SELECT v FROM ledger LOOP
        total := total + rec.v;
        COMMIT;
      END LOOP;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(
    &["v"],
    vec![vec![int(1)], vec![int(2)], vec![int(3)]],
  ));
  let result =
    invoke(&func, &mut host, &[], CallCfg::top_level_call(false)).expect("cursor survives commits");
  assert_eq!(result.row_li, vec![vec![int(6)]]);
  assert_eq!(result.col_li, vec!["total"]);
  assert_eq!(host.commit_cnt, 3);
  assert_eq!(host.depth, 0);
  assert_eq!(host.sql_li(), vec!["SELECT v FROM ledger"]);
}

#[test]
fn exit_from_handler_clears_the_handler_context() {
  let func = compile(
    r#"
    CREATE PROCEDURE exit_handler() LANGUAGE plpgsql AS $$
    BEGIN
      <<lp>> LOOP
        BEGIN
          RAISE EXCEPTION 'boom';
        EXCEPTION WHEN OTHERS THEN
          EXIT lp;
        END;
      END LOOP;
      COMMIT;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  invoke(&func, &mut host, &[], CallCfg::top_level_call(false)).expect("commit allowed");
  assert_eq!(host.commit_cnt, 1);
  assert_eq!(host.depth, 0);
}

#[test]
fn nested_handler_completion_keeps_outer_handler_active() {
  let func = compile(
    r#"
    CREATE PROCEDURE nested_handler_commit() LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        RAISE EXCEPTION 'outer';
      EXCEPTION WHEN OTHERS THEN
        BEGIN
          RAISE EXCEPTION 'inner';
        EXCEPTION WHEN OTHERS THEN
          NULL;
        END;
        COMMIT;
      END;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::top_level_call(false))
    .expect_err("outer handler still blocks COMMIT");
  assert_eq!(error.sqlstate(), "2D000");
  assert_eq!(host.commit_cnt, 0);
  assert_eq!(host.depth, 0);
}
