//! UNIQUE enforcement across numeric, inet, jsonb and range key columns.

use std::rc::Rc;

use anydb_pg_engine::{QueryOutcome, SessionHandle};
use anydb_pg_engine::AnyDbConfig;
use hio::{MockRuntime, join};
use session::{new_session, sql};
use support::SimEngine;

use crate::{session, support};

type TestResult = Result<(), String>;

fn first_text(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_ref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

#[test]
fn unique_index_backfill_rejects_duplicates_for_each_key_type() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    let case_li = [
      ("u_num", "numeric", "1.5", "1.50"),
      ("u_inet", "inet", "'10.0.0.1/24'", "'10.0.0.1/24'"),
      ("u_jsonb", "jsonb", "'{\"a\": 1}'", "'{\"a\": 1}'"),
      ("u_jsonb_scale", "jsonb", "'{\"a\": 1}'", "'{\"a\": 1.0}'"),
      ("u_range", "int4range", "'[1,2]'", "'[1,2]'"),
    ];
    for (table, ty, left, right) in case_li {
      let create = format!("CREATE TABLE {table} (v {ty})");
      sql(session.execute(&create).await)?;
      let insert = format!("INSERT INTO {table} VALUES ({left}), ({right})");
      sql(session.execute(&insert).await)?;
      let index = format!("CREATE UNIQUE INDEX {table}_u ON {table} (v)");
      let error = session
        .execute(&index)
        .await
        .expect_err("duplicate keys must reject CREATE UNIQUE INDEX");
      assert_eq!(error.sqlstate, "23505", "{}: {}", ty, error.message);
      let drop = format!("DROP TABLE {table}");
      sql(session.execute(&drop).await)?;
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn unique_constraints_reject_equivalent_values_on_insert() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE u_scale (v numeric UNIQUE)")
        .await,
    )?;
    sql(session.execute("INSERT INTO u_scale VALUES (2.5)").await)?;
    let numeric_error = session
      .execute("INSERT INTO u_scale VALUES (2.50)")
      .await
      .expect_err("numeric values with equal magnitude must collide");
    assert_eq!(numeric_error.sqlstate, "23505", "{}", numeric_error.message);

    sql(
      session
        .execute("CREATE TABLE u_inet_t (v inet UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_inet_t VALUES ('10.0.0.1/24')")
        .await,
    )?;
    let inet_error = session
      .execute("INSERT INTO u_inet_t VALUES ('10.0.0.1/24')")
      .await
      .expect_err("equal inet values must collide");
    assert_eq!(inet_error.sqlstate, "23505", "{}", inet_error.message);

    sql(
      session
        .execute("CREATE TABLE u_jsonb_t (v jsonb UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_jsonb_t VALUES ('{\"a\": 1}')")
        .await,
    )?;
    let jsonb_error = session
      .execute("INSERT INTO u_jsonb_t VALUES ('{\"a\": 1}')")
      .await
      .expect_err("equal jsonb values must collide");
    assert_eq!(jsonb_error.sqlstate, "23505", "{}", jsonb_error.message);

    sql(
      session
        .execute("CREATE TABLE u_range_t (v int4range UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_range_t VALUES ('[1,2]')")
        .await,
    )?;
    let range_error = session
      .execute("INSERT INTO u_range_t VALUES ('[1,2]')")
      .await
      .expect_err("equal range values must collide");
    assert_eq!(range_error.sqlstate, "23505", "{}", range_error.message);

    sql(
      session
        .execute("CREATE TABLE u_money (v money UNIQUE)")
        .await,
    )?;
    sql(session.execute("INSERT INTO u_money VALUES ('1.5')").await)?;
    let money_error = session
      .execute("INSERT INTO u_money VALUES ('1.50')")
      .await
      .expect_err("equal money values must collide");
    assert_eq!(money_error.sqlstate, "23505", "{}", money_error.message);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn unique_constraints_reject_numerically_equal_jsonb() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE u_jsonb_norm (v jsonb UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute(r#"INSERT INTO u_jsonb_norm VALUES ('{"a": 1}')"#)
        .await,
    )?;
    let error = session
      .execute(r#"INSERT INTO u_jsonb_norm VALUES ('{"a": 1.0}')"#)
      .await
      .expect_err("numerically equal jsonb values must collide");
    assert_eq!(error.sqlstate, "23505", "{}", error.message);

    let rows = sql(session.execute("SELECT count(*) FROM u_jsonb_norm").await)?;
    assert_eq!(first_text(&rows), "1");

    // The stored row answers an equivalent literal through the same key path.
    let hits = sql(
      session
        .execute(r#"SELECT v FROM u_jsonb_norm WHERE v = '{"a": 1.00}'"#)
        .await,
    )?;
    assert_eq!(hits.row_li.len(), 1);
    sql(
      session
        .execute(r#"DELETE FROM u_jsonb_norm WHERE v = '{"a": 1.0}'"#)
        .await,
    )?;
    let after = sql(session.execute("SELECT count(*) FROM u_jsonb_norm").await)?;
    assert_eq!(first_text(&after), "0");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn unique_constraints_recover_after_jsonb_duplicate_cleanup() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;
    sql(
      session
        .execute("CREATE TABLE u_jsonb_clean (id int, v jsonb)")
        .await,
    )?;
    sql(
      session
        .execute(r#"INSERT INTO u_jsonb_clean VALUES (1, '{"a": 1}'), (2, '{"a": 1.0}')"#)
        .await,
    )?;
    let error = session
      .execute("CREATE UNIQUE INDEX u_jsonb_clean_u ON u_jsonb_clean (v)")
      .await
      .expect_err("equal jsonb values must reject CREATE UNIQUE INDEX");
    assert_eq!(error.sqlstate, "23505", "{}", error.message);

    sql(
      session
        .execute("DELETE FROM u_jsonb_clean WHERE id = 2")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX u_jsonb_clean_u ON u_jsonb_clean (v)")
        .await,
    )?;
    let error = session
      .execute(r#"INSERT INTO u_jsonb_clean VALUES (3, '{"a": 1.00}')"#)
      .await
      .expect_err("rebuilt unique index must reject the equivalent value");
    assert_eq!(error.sqlstate, "23505", "{}", error.message);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn unique_constraints_serialize_concurrent_jsonb_writes() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut setup = instance.session().map_err(|error| error.to_string())?;
    sql(
      setup
        .execute("CREATE TABLE u_jsonb_conc (v jsonb UNIQUE)")
        .await,
    )?;
    let mut left = instance.session().map_err(|error| error.to_string())?;
    let mut right = instance.session().map_err(|error| error.to_string())?;
    let (left_out, right_out) = join(
      left.execute(r#"INSERT INTO u_jsonb_conc VALUES ('{"a": 1}')"#),
      right.execute(r#"INSERT INTO u_jsonb_conc VALUES ('{"a": 1.0}')"#),
    )
    .await;
    let state_li: Vec<String> = [&left_out, &right_out]
      .into_iter()
      .map(|out| {
        out.as_ref().map_or_else(
          |diag| format!("error {}", diag.sqlstate),
          |_| String::from("ok"),
        )
      })
      .collect();
    let ok_cnt = state_li
      .iter()
      .filter(|state| state.as_str() == "ok")
      .count();
    assert_eq!(
      ok_cnt, 1,
      "exactly one concurrent write must win: {state_li:?}"
    );
    for state in &state_li {
      assert!(
        state == "ok" || state == "error 23505" || state == "error 40001",
        "unexpected concurrent outcome: {state_li:?}"
      );
    }

    // A loser that observed a write conflict sees the unique hit on retry.
    let retry = setup
      .execute(r#"INSERT INTO u_jsonb_conc VALUES ('{"a": 1.00}')"#)
      .await;
    let retry_error = retry.expect_err("retrying the equivalent value must collide");
    assert_eq!(retry_error.sqlstate, "23505", "{}", retry_error.message);
    let rows = sql(setup.execute("SELECT count(*) FROM u_jsonb_conc").await)?;
    assert_eq!(first_text(&rows), "1");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn restarted_core_deletes_jsonb_by_equivalent_literal() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let instance = support::new_instance(cfg.clone())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE u_jsonb_restart (v jsonb UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute(r#"INSERT INTO u_jsonb_restart VALUES ('{"a": 1}')"#)
        .await,
    )?;

    let cold_engine = Rc::new(
      instance
        .engine()
        .clone_node(&cfg)
        .map_err(|error| error.to_string())?,
    );
    let mut cold = SessionHandle::new(cold_engine, session.auth().clone(), false);
    sql(
      cold
        .execute(r#"DELETE FROM u_jsonb_restart WHERE v = '{"a": 1.00}'"#)
        .await,
    )?;
    let rows = sql(cold.execute("SELECT count(*) FROM u_jsonb_restart").await)?;
    assert_eq!(first_text(&rows), "0");
    Ok::<(), String>(())
  })?;
  Ok(())
}
