//! Issue 06: `LANGUAGE sql` routines, expression parity and advisory locks.

use std::error;

use anydb_base::OidMap;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::AnyDbConfig;
use handle::{cell, run};
use hio::MockRuntime;

use crate::{handle, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn language_sql_scalar_and_set_returning_functions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let out = run(
      &mut session,
      "CREATE FUNCTION sum_two(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");

    let out = run(
      &mut session,
      "SELECT proname, prolang FROM pg_proc WHERE proname = 'sum_two'",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "sum_two");
    assert_eq!(cell(&out, 0, 1), "14");

    let out = run(&mut session, "SELECT sum_two(2, 3)").await?;
    assert_eq!(cell(&out, 0, 0), "5");

    let out = run(&mut session, "SELECT sum_two(4, 5) AS total").await?;
    assert_eq!(cell(&out, 0, 0), "9");
    assert_eq!(out.col_li.first().map(String::as_str), Some("total"));

    let out = run(
      &mut session,
      "CREATE FUNCTION nums(n int) RETURNS SETOF int LANGUAGE sql AS 'SELECT generate_series(1, n)'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");

    let out = run(&mut session, "SELECT * FROM nums(3)").await?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 2, 0), "3");

    let out = run(
      &mut session,
      "CREATE FUNCTION add_pos(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT $1 + $2'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    let out = run(&mut session, "SELECT add_pos(3, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "7");

    let out = run(
      &mut session,
      "CREATE OR REPLACE FUNCTION add_pos(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT $1 * $2'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    let out = run(&mut session, "SELECT add_pos(3, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "12");

    let out = run(&mut session, "DROP FUNCTION IF EXISTS missing_fn").await?;
    assert_eq!(out.tag, "DROP FUNCTION");

    let out = run(&mut session, "DROP FUNCTION sum_two").await?;
    assert_eq!(out.tag, "DROP FUNCTION");
    let out = run(
      &mut session,
      "SELECT count(*) FROM pg_proc WHERE proname = 'sum_two'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "0");
    let err = run(&mut session, "SELECT sum_two(1, 2)")
      .await
      .expect_err("dropped function must fail");
    assert!(
      err.to_string().contains("(42883)"),
      "expected SQLSTATE 42883 for dropped sum_two, got: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn jsonb_and_array_expression_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let out = run(
      &mut session,
      "SELECT '2024-01-01 12:00:00+00'::timestamptz AT TIME ZONE 'Asia/Shanghai'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-01 20:00:00");

    let out = run(&mut session, "SELECT (ARRAY[10, 20, 30])[2]").await?;
    assert_eq!(cell(&out, 0, 0), "20");
    let out = run(&mut session, "SELECT (ARRAY[10, 20, 30])[2:3]").await?;
    assert_eq!(cell(&out, 0, 0), "{20,30}");

    let out = run(
      &mut session,
      "SELECT ('{\"a\":{\"b\":42}}'::jsonb)['a']['b']",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "42");

    let out = run(&mut session, "SELECT jsonb_build_object('a', 1, 'b', 2)").await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1,"b":2}"#);
    let out = run(&mut session, "SELECT jsonb_build_array(1, 2, 3)").await?;
    assert_eq!(cell(&out, 0, 0), "[1,2,3]");

    let out = run(
      &mut session,
      "SELECT jsonb_set('{\"a\":1}'::jsonb, '{a}', to_jsonb(7))",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":7}"#);
    let out = run(
      &mut session,
      "SELECT jsonb_strip_nulls('{\"a\":1,\"b\":null}'::jsonb)",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1}"#);

    let out = run(
      &mut session,
      "SELECT * FROM jsonb_array_elements('[1,2,3]'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(cell(&out, 1, 0), "2");
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_object_keys('{\"a\":1,\"b\":2}'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_each_text('{\"a\":1}'::jsonb)",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "a");
    assert_eq!(cell(&out, 0, 1), "1");
    let out = run(&mut session, "SELECT * FROM jsonb_each('{\"a\":1}'::jsonb)").await?;
    assert_eq!(cell(&out, 0, 0), "a");
    assert_eq!(cell(&out, 0, 1), "1");
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_array_elements_text('[1,2]'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(cell(&out, 1, 0), "2");

    let out = run(&mut session, "SELECT string_to_array('a,b,c', ',')").await?;
    assert_eq!(cell(&out, 0, 0), "{a,b,c}");
    let out = run(&mut session, "SELECT array_to_string(ARRAY['x','y'], '-')").await?;
    assert_eq!(cell(&out, 0, 0), "x-y");
    let out = run(&mut session, "SELECT array_position(ARRAY[10, 20], 20)").await?;
    assert_eq!(cell(&out, 0, 0), "2");
    let out = run(&mut session, "SELECT array_positions(ARRAY[1, 2, 2], 2)").await?;
    assert_eq!(cell(&out, 0, 0), "{2,3}");
    let out = run(&mut session, "SELECT array_remove(ARRAY[1, 2, 1], 1)").await?;
    assert_eq!(cell(&out, 0, 0), "{2}");

    let out = run(&mut session, "SELECT width_bucket(5.0, 0.0, 10.0, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "3");
    let out = run(
      &mut session,
      "SELECT date_bin(interval '15 minutes', timestamp '2024-01-01 00:17:00', \
       timestamp '2024-01-01 00:00:00')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-01 00:15:00");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn jsonb_aggregates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    run(&mut session, "CREATE TABLE jb (id int, k text)").await?;
    run(&mut session, "INSERT INTO jb VALUES (1, 'a'), (2, 'b')").await?;

    let out = run(&mut session, "SELECT jsonb_agg(id) FROM jb").await?;
    assert_eq!(cell(&out, 0, 0), "[1,2]");
    let out = run(&mut session, "SELECT jsonb_object_agg(k, id) FROM jb").await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1,"b":2}"#);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn advisory_locks_coordinate_sessions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut first = instance.session()?;
    let mut second = instance.session()?;

    let out = run(&mut first, "SELECT pg_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "");
    assert_eq!(out.row_li[0][0], None);
    let out = run(&mut second, "SELECT pg_try_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "f");

    let out = run(&mut first, "SELECT pg_advisory_unlock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    let out = run(&mut first, "SELECT pg_advisory_lock(7, 9)").await?;
    assert_eq!(cell(&out, 0, 0), "");
    assert_eq!(out.row_li[0][0], None);
    let out = run(&mut second, "SELECT pg_try_advisory_lock(7, 9)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "BEGIN").await?;
    run(&mut first, "SELECT pg_advisory_xact_lock(11)").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(11)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "COMMIT").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(11)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "BEGIN").await?;
    let out = run(&mut first, "SELECT pg_try_advisory_xact_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "ROLLBACK").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "SELECT pg_advisory_lock(99)").await?;
    drop(first);
    let out = run(&mut second, "SELECT pg_try_advisory_lock(99)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn advisory_concurrent_wakeup_autocommit_xact_unlock_all_and_null() -> TestResult {
  use core::{cell::Cell, future::pending, time::Duration};
  use std::rc::Rc;

  use hio::{Either, select};
  use hio_exec::sleep;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut first = instance.session()?;
    let mut second = instance.session()?;

    // Autocommit pg_advisory_xact_lock releases on statement completion.
    let out = run(&mut first, "SELECT pg_advisory_xact_lock(88)").await?;
    assert_eq!(out.row_li[0][0], None);
    let out = run(&mut second, "SELECT pg_try_advisory_lock(88)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    // pg_advisory_unlock_all releases only session locks, preserving xact locks until COMMIT.
    run(&mut first, "BEGIN").await?;
    run(&mut first, "SELECT pg_advisory_lock(101)").await?;
    run(&mut first, "SELECT pg_advisory_xact_lock(102)").await?;
    run(&mut first, "SELECT pg_advisory_unlock_all()").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(101)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(102)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "COMMIT").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(102)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    // Strict NULL behavior returns NULL without error.
    for query in [
      "SELECT pg_advisory_lock(NULL::bigint)",
      "SELECT pg_advisory_xact_lock(NULL::bigint)",
      "SELECT pg_try_advisory_lock(NULL::bigint)",
      "SELECT pg_try_advisory_lock(1, NULL::int)",
      "SELECT pg_advisory_unlock(NULL::bigint)",
    ] {
      let out = run(&mut first, query).await?;
      assert_eq!(out.row_li.len(), 1);
      assert_eq!(out.row_li[0][0], None, "{query} should return NULL");
    }

    // Two-task concurrent blocking pg_advisory_lock wakes cooperatively on unlock.
    run(&mut first, "SELECT pg_advisory_lock(77)").await?;
    let unlocked = Rc::new(Cell::new(false));
    let unlocked_ref = Rc::clone(&unlocked);
    let wait_out = match select(
      run(&mut second, "SELECT pg_advisory_lock(77)"),
      async move {
        sleep(Duration::from_millis(15)).await;
        unlocked_ref.set(true);
        let _ = run(&mut first, "SELECT pg_advisory_unlock(77)").await;
        pending::<()>().await;
      },
    )
    .await
    {
      Either::Left(res) => res?,
      Either::Right(()) => panic!("timer branch pends forever and cannot finish first"),
    };
    assert!(unlocked.get());
    assert_eq!(wait_out.row_li[0][0], None);
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn synchronous_advisory_check_reports_feature_not_supported() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    run(
      &mut session,
      "CREATE TABLE adv_t (v int CHECK (pg_try_advisory_lock(v)))",
    )
    .await?;
    // `CHECK` expressions run on the synchronous row host, which has no
    // distributed coordinator, so the builtin must fail with `0A000` instead
    // of parking on a missing host and surfacing `XX000`.
    let diag = session
      .execute("INSERT INTO adv_t VALUES (5)")
      .await
      .expect_err("no advisory coordinator is attached");
    assert_eq!(diag.sqlstate, "0A000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn timezone_dst_at_local_date_bin_json_subscript_and_window_two_arg() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // Both AT TIME ZONE directions + DST rules for America/New_York.
    let out = run(
      &mut session,
      "SELECT timestamptz '2024-01-15 17:00:00+00' AT TIME ZONE 'America/New_York', \
       timestamptz '2024-07-15 16:00:00+00' AT TIME ZONE 'America/New_York'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-15 12:00:00");
    assert_eq!(cell(&out, 0, 1), "2024-07-15 12:00:00");

    let out = run(
      &mut session,
      "SELECT (timestamp '2024-07-15 12:00:00' AT TIME ZONE 'America/New_York') AT TIME ZONE 'UTC'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-07-15 16:00:00");

    // AT LOCAL reflects session TimeZone and invalidates plan cache on SET TimeZone.
    run(&mut session, "SET TimeZone = 'America/New_York'").await?;
    let out = run(
      &mut session,
      "SELECT timestamptz '2024-07-15 16:00:00+00' AT LOCAL",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-07-15 12:00:00");
    run(&mut session, "SET TimeZone = 'UTC'").await?;
    let out = run(
      &mut session,
      "SELECT timestamptz '2024-07-15 16:00:00+00' AT LOCAL",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-07-15 16:00:00");

    // date_bin preserves TimestampTz vs Timestamp.
    let out = run(
      &mut session,
      "SELECT date_bin(interval '15 minutes', timestamptz '2024-01-01 00:17:00+00', \
       timestamptz '2024-01-01 00:00:00+00')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-01 00:15:00+00");

    // Json column subscripting alongside Jsonb + window 2-arg aggregates.
    run(
      &mut session,
      "CREATE TABLE j_items (id int, k text, raw json)",
    )
    .await?;
    run(
      &mut session,
      r#"INSERT INTO j_items VALUES (1, 'a', '{"x":{"y":7}}'), (2, 'b', '{"x":{"y":9}}')"#,
    )
    .await?;
    // Subscripting requires `jsonb`; a plain `json` value must be cast first.
    let out = run(
      &mut session,
      "SELECT (raw::jsonb)['x']['y'] FROM j_items ORDER BY id",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "7");
    assert_eq!(cell(&out, 1, 0), "9");

    let out = run(
      &mut session,
      "SELECT id, jsonb_object_agg(k, id) OVER (ORDER BY id) FROM j_items ORDER BY id",
    )
    .await?;
    assert_eq!(cell(&out, 0, 1), r#"{"a":1}"#);
    assert_eq!(cell(&out, 1, 1), r#"{"a":1,"b":2}"#);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn language_sql_expr_srf_overload_drop_extended_and_meta() -> TestResult {
  use std::rc::Rc;

  use anydb_base::{Oid, SqlType, TimeoutBudget, TimeoutCeiling};
  use anydb_pg_engine::{EmbedSqlSession, auth::try_auth_lookup};
  use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi};
  use hio_sync::AbortSource;

  #[derive(Debug)]
  struct SimpleRes {
    row_li: Vec<Vec<Option<Vec<u8>>>>,
    oid_li: Vec<Oid>,
  }

  async fn exec_simple_one(
    sess: &mut EmbedSqlSession<ScopedMemKvStore>,
    sql: &str,
  ) -> Result<SimpleRes, Box<dyn error::Error>> {
    let abort = AbortSource::new();
    let out = sess
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))?;
    Ok(match out.into_iter().next() {
      Some(ExecOutput::RowSet(batch)) => SimpleRes {
        row_li: batch
          .row_li
          .into_iter()
          .map(|r| r.iter().map(|c| c.map(<[u8]>::to_vec)).collect())
          .collect(),
        oid_li: batch.col_li.into_iter().map(|c| c.type_oid).collect(),
      },
      _ => SimpleRes {
        row_li: Vec::new(),
        oid_li: Vec::new(),
      },
    })
  }

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Extra whitespace in CREATE OR REPLACE, `'plpgsql'` literal inside SQL body,
    // `E'it\'s -- not comment'` escaping, implicit column alias preservation,
    // and qualified `fn.param` references.
    exec_simple_one(
      &mut session,
      "CREATE  OR  REPLACE  FUNCTION tag_lang(s text) RETURNS text LANGUAGE sql AS $$ SELECT 'plpgsql:' || s $$",
    )
    .await?;
    let out = exec_simple_one(&mut session, "SELECT tag_lang('ok')").await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "plpgsql:ok"
    );

    let esc_direct = exec_simple_one(&mut session, r#"SELECT E'it\'s -- not comment'"#).await?;
    assert_eq!(
      String::from_utf8_lossy(esc_direct.row_li[0][0].as_deref().unwrap_or(&[])),
      "it's -- not comment"
    );
    exec_simple_one(
      &mut session,
      r#"CREATE FUNCTION esc_body(s text) RETURNS text LANGUAGE sql AS $body$ SELECT E'it\'s -- not comment: ' || s $body$"#,
    )
    .await?;
    let out = exec_simple_one(&mut session, "SELECT esc_body('fine')").await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "it's -- not comment: fine"
    );
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION qual_param(x int) RETURNS int LANGUAGE sql AS 'SELECT qual_param.x + 1'",
    )
    .await?;
    let out = exec_simple_one(&mut session, "SELECT qual_param(6)").await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "7"
    );
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION alias_keep(x int) RETURNS int LANGUAGE sql AS 'SELECT 41 x'",
    )
    .await?;
    let out = exec_simple_one(&mut session, "SELECT alias_keep(9)").await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "41"
    );

    // Verify pg_advisory_lock reports Void OID on wire metadata.
    let void_out = exec_simple_one(&mut session, "SELECT pg_advisory_lock(555)").await?;
    assert_eq!(void_out.oid_li, vec![OidMap::oid(SqlType::Void)]);
    assert_eq!(void_out.row_li[0][0], None);
    exec_simple_one(&mut session, "SELECT pg_advisory_unlock_all()").await?;

    // Function overloading, schema qualification, general expression positions, DML VALUES & RETURNING.
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION bump(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'",
    )
    .await?;
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION bump(x int, y int) RETURNS int LANGUAGE sql AS 'SELECT x + y'",
    )
    .await?;
    exec_simple_one(&mut session, "CREATE SCHEMA udfs").await?;
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION udfs.triple(x int) RETURNS int LANGUAGE sql AS 'SELECT bump(x) * 3'",
    )
    .await?;

    exec_simple_one(&mut session, "CREATE TABLE nums_t (v int)").await?;
    exec_simple_one(&mut session, "INSERT INTO nums_t VALUES (bump(1)), (bump(2, 3))").await?;
    let out = exec_simple_one(
      &mut session,
      "SELECT bump(v) + 10, udfs.triple(v) FROM nums_t WHERE bump(v) > 3 ORDER BY v",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "16"
    );
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][1].as_deref().unwrap_or(&[])),
      "18"
    );

    // INSERT ... RETURNING using SQL UDF.
    let out = exec_simple_one(
      &mut session,
      "INSERT INTO nums_t VALUES (bump(7)) RETURNING bump(v)",
    )
    .await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "9"
    );

    // SRF in FROM with alias & WHERE, plus FROM-less plain SELECT 1 SRF body.
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION srf_seq(n int) RETURNS SETOF int LANGUAGE sql AS 'SELECT generate_series(1, n)'",
    )
    .await?;
    exec_simple_one(
      &mut session,
      "CREATE FUNCTION one_row() RETURNS SETOF int LANGUAGE sql AS 'SELECT 1'",
    )
    .await?;
    let out = exec_simple_one(
      &mut session,
      "SELECT s.val FROM srf_seq(4) AS s(val) WHERE s.val >= 3 ORDER BY s.val",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "3"
    );
    let out = exec_simple_one(&mut session, "SELECT * FROM one_row()").await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "1"
    );

    // Extended Query (parse/bind/execute_portal) with LANGUAGE sql UDF + parameter.
    session
      .parse("p_bump", "SELECT bump($1::int, 5)", &[], TimeoutBudget::empty(), &AbortSource::new().token())
      .await
      .map_err(|d| d.message.to_string())?;
    session
      .bind(BindReq { portal: "b_bump", stmt: "p_bump", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"10".as_slice())], result_format_li: &[FormatCode::Text] })
      .await
      .map_err(|d| d.message.to_string())?;
    let abort = AbortSource::new();
    let ext_out = session
      .execute_portal("b_bump", 0, TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|d| d.message.to_string())?;
    let ExecOutput::RowSet(batch) = ext_out else {
      panic!("expected extended rowset");
    };
    assert_eq!(
      String::from_utf8_lossy(batch.row_li[0][0].unwrap_or(&[])),
      "15"
    );

    // Ambiguous DROP FUNCTION without signature fails; DROP FUNCTION bump(int) removes one overload.
    let err = exec_simple_one(&mut session, "DROP FUNCTION bump")
      .await
      .expect_err("ambiguous DROP FUNCTION bump must fail");
    assert!(
      err.to_string().contains("(42725)"),
      "expected SQLSTATE 42725 for ambiguous DROP FUNCTION, got: {err}"
    );
    exec_simple_one(&mut session, "DROP FUNCTION bump(int)").await?;
    let err = exec_simple_one(&mut session, "SELECT bump(1)")
      .await
      .expect_err("dropped bump(int) overload must fail");
    assert!(
      err.to_string().contains("(42883)"),
      "expected SQLSTATE 42883 for dropped bump(int), got: {err}"
    );
    let out = exec_simple_one(&mut session, "SELECT bump(2, 3)").await?;
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "5"
    );

    // pg_proc and pg_get_functiondef work for registered LANGUAGE sql UDFs.
    let out = exec_simple_one(
      &mut session,
      "SELECT proargnames, pg_get_functiondef(oid) FROM pg_proc WHERE proname = 'tag_lang'",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(
      String::from_utf8_lossy(out.row_li[0][0].as_deref().unwrap_or(&[])),
      "{s}"
    );
    let def_text = String::from_utf8_lossy(out.row_li[0][1].as_deref().unwrap_or(&[]));
    assert!(def_text.contains("tag_lang"));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
