//! SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE` (`r7d14`).

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;

use crate::{
  simple::{exec, try_exec},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn seed_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("prep_org", "prep_db", "alice", TimeoutCeiling::default())
    .await?;
  Ok(EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  ))
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

async fn outcome(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, sql)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn err_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("expected SQL error for: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn prepare_execute_repeated_with_explicit_and_inferred_params() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(
      &mut s,
      "CREATE TABLE t (id int PRIMARY KEY, name text);\
       INSERT INTO t VALUES (1, 'a'), (2, 'b');",
    )
    .await?;

    let prep = outcome(
      &mut s,
      "PREPARE get_name (int) AS SELECT name FROM t WHERE id = $1",
    )
    .await?;
    assert_eq!(prep.tag, "PREPARE");
    let out1 = exec(&mut s, "EXECUTE get_name (1)").await?;
    assert_eq!(cell(&out1, 0, 0), "a");
    let out2 = exec(&mut s, "EXECUTE get_name (2)").await?;
    assert_eq!(cell(&out2, 0, 0), "b");

    exec(&mut s, "PREPARE add AS SELECT $1 + 1").await?;
    let out3 = exec(&mut s, "EXECUTE add (41)").await?;
    assert_eq!(cell(&out3, 0, 0), "42");

    exec(&mut s, "PREPARE pair (int, text) AS SELECT $1, $2").await?;
    let out4 = exec(&mut s, "EXECUTE pair (7, 'hi')").await?;
    assert_eq!(cell(&out4, 0, 0), "7");
    assert_eq!(cell(&out4, 0, 1), "hi");
    Ok(())
  }))
}

#[test]
fn prepare_validation_and_error_codes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(&mut s, "PREPARE q1 AS SELECT 1").await?;
    assert_eq!(
      err_sqlstate(&mut s, "PREPARE q1 AS SELECT 2").await?,
      "42P05"
    );
    // Cannot infer the type of an unbounded parameter.
    assert_eq!(
      err_sqlstate(&mut s, "PREPARE no_type AS SELECT $1").await?,
      "42P18"
    );
    // Declared type must resolve.
    assert_eq!(
      err_sqlstate(&mut s, "PREPARE bad_type (nonexistent_type) AS SELECT $1").await?,
      "42704"
    );
    // More placeholders than declared types.
    assert_eq!(
      err_sqlstate(&mut s, "PREPARE too_few (int) AS SELECT $1, $2").await?,
      "42P02"
    );
    // Argument count and type errors at EXECUTE time.
    exec(&mut s, "PREPARE p2 (int, text) AS SELECT $1, $2").await?;
    assert_eq!(err_sqlstate(&mut s, "EXECUTE p2 (1)").await?, "42601");
    assert!(
      err_sqlstate(&mut s, "EXECUTE p2 ('not_int', 'x')")
        .await?
        .starts_with("42")
        || err_sqlstate(&mut s, "EXECUTE p2 ('not_int', 'x')")
          .await?
          .starts_with("22")
    );
    Ok(())
  }))
}

#[test]
fn deallocate_single_all_and_discard_all() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(&mut s, "PREPARE d1 AS SELECT 1").await?;
    exec(&mut s, "PREPARE d2 AS SELECT 2").await?;
    let tag = outcome(&mut s, "DEALLOCATE PREPARE d1").await?.tag;
    assert_eq!(tag, "DEALLOCATE");
    assert_eq!(err_sqlstate(&mut s, "EXECUTE d1").await?, "26000");
    assert_eq!(err_sqlstate(&mut s, "DEALLOCATE d1").await?, "26000");

    let tag = outcome(&mut s, "DEALLOCATE ALL").await?.tag;
    assert_eq!(tag, "DEALLOCATE");
    assert_eq!(err_sqlstate(&mut s, "EXECUTE d2").await?, "26000");

    exec(&mut s, "PREPARE d3 AS SELECT 3").await?;
    exec(&mut s, "DISCARD ALL").await?;
    assert_eq!(err_sqlstate(&mut s, "EXECUTE d3").await?, "26000");
    Ok(())
  }))
}

#[test]
fn prepare_returning_dml_and_transaction_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(&mut s, "CREATE TABLE ins_t (id int PRIMARY KEY, v int)").await?;
    exec(
      &mut s,
      "PREPARE ins (int, int) AS INSERT INTO ins_t VALUES ($1, $2) RETURNING id, v",
    )
    .await?;
    let out = exec(&mut s, "EXECUTE ins (1, 10)").await?;
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 0, 1), "10");

    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "EXECUTE ins (2, 20)").await?;
    exec(&mut s, "ROLLBACK").await?;
    let cnt = exec(&mut s, "SELECT count(*) FROM ins_t").await?;
    assert_eq!(cell(&cnt, 0, 0), "1");

    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "SAVEPOINT a").await?;
    exec(&mut s, "EXECUTE ins (3, 30)").await?;
    exec(&mut s, "ROLLBACK TO SAVEPOINT a").await?;
    exec(&mut s, "EXECUTE ins (4, 40)").await?;
    exec(&mut s, "COMMIT").await?;
    let cnt = exec(&mut s, "SELECT count(*) FROM ins_t").await?;
    assert_eq!(cell(&cnt, 0, 0), "2");
    Ok(())
  }))
}

#[test]
fn prepared_plan_survives_cache_invalidation_and_rebinds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(
      &mut s,
      "CREATE TABLE c (id int PRIMARY KEY, v int);\
       INSERT INTO c VALUES (1, 10);",
    )
    .await?;
    exec(
      &mut s,
      "PREPARE get_v (int) AS SELECT v FROM c WHERE id = $1",
    )
    .await?;
    assert_eq!(cell(&exec(&mut s, "EXECUTE get_v (1)").await?, 0, 0), "10");

    exec(&mut s, "DISCARD PLANS").await?;
    assert_eq!(cell(&exec(&mut s, "EXECUTE get_v (1)").await?, 0, 0), "10");

    exec(&mut s, "ALTER TABLE c ADD COLUMN extra int").await?;
    assert_eq!(cell(&exec(&mut s, "EXECUTE get_v (1)").await?, 0, 0), "10");
    Ok(())
  }))
}
