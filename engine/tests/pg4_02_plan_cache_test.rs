//! End-to-end regression tests for `PG4_02`:
//! - Static PL/pgSQL loops reusing prepared plans across 1000 iterations and
//!   recovering transparently after savepoint rollbacks;
//! - 2000 distinct dynamic `EXECUTE` statements staying bounded without stale
//!   plan aliasing;
//! - Streaming cursor execution returning the first row of a large table
//!   without eagerly evaluating trailing rows.

use std::error;

use anydb_pg_engine::AnyDbConfig;
use anydb_pg_proto::PgResult;
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn static_loop_1000_iterations_and_savepoint_recovery() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE pg4_02_t (id int PRIMARY KEY, v int NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION pg4_02_static_loop() RETURNS bigint LANGUAGE plpgsql AS $$
          DECLARE
            i int;
            cur_v int;
            total bigint := 0;
            rec record;
          BEGIN
            FOR i IN 1..1000 LOOP
              INSERT INTO pg4_02_t VALUES (i, i * 2);
              SELECT v INTO cur_v FROM pg4_02_t WHERE id = i;
              total := total + cur_v;
              IF i = 500 THEN
                BEGIN
                  PERFORM 1 / 0;
                EXCEPTION WHEN division_by_zero THEN
                  NULL;
                END;
              END IF;
            END LOOP;
            FOR rec IN SELECT v FROM pg4_02_t WHERE id <= 10 LOOP
              total := total + rec.v;
            END LOOP;
            RETURN total;
          END
          $$;
          "#,
        )
        .await,
    )?;

    let out = sql(session.execute("SELECT pg4_02_static_loop()").await)?;
    assert_eq!(out.row_li.len(), 1);
    // sum_{i=1..1000} (2*i) + sum_{i=1..10} (2*i) = 1_001_000 + 110 = 1_001_110
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1001110".as_slice()));

    let cnt = sql(session.execute("SELECT count(*) FROM pg4_02_t").await)?;
    assert_eq!(cnt.row_li[0][0].as_deref(), Some(b"1000".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dynamic_execute_2000_distinct_queries_stays_bounded_and_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION pg4_02_dyn_loop() RETURNS bigint LANGUAGE plpgsql AS $$
          DECLARE
            i int;
            v bigint;
            total bigint := 0;
          BEGIN
            FOR i IN 1..2000 LOOP
              EXECUTE 'SELECT ' || i || '::bigint + $1::bigint' INTO v USING i;
              total := total + v;
            END LOOP;
            RETURN total;
          END
          $$;
          "#,
        )
        .await,
    )?;

    let out = sql(session.execute("SELECT pg4_02_dyn_loop()").await)?;
    assert_eq!(out.row_li.len(), 1);
    // sum_{i=1..2000} (2*i) = 2 * 2000 * 2001 / 2 = 4_002_000
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"4002000".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn open_cursor_plan_streams_first_row_without_full_materialization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE pg4_02_big (id int PRIMARY KEY)")
        .await,
    )?;
    sql(
      session
        .execute(
          r#"
          DO $$
          DECLARE
            i int;
          BEGIN
            FOR i IN 1..2000 LOOP
              INSERT INTO pg4_02_big VALUES (i);
            END LOOP;
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION pg4_02_stream_first() RETURNS int LANGUAGE plpgsql AS $$
          DECLARE
            rec record;
            first_val int;
          BEGIN
            FOR rec IN
              SELECT CASE WHEN id = 2000 THEN 1 / 0 ELSE id END AS v
              FROM pg4_02_big
            LOOP
              first_val := rec.v;
              EXIT;
            END LOOP;
            RETURN first_val;
          END
          $$;
          "#,
        )
        .await,
    )?;

    let out = sql(session.execute("SELECT pg4_02_stream_first()").await)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
