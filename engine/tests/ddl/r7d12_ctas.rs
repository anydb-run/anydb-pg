//! `CREATE TABLE AS SELECT` and `WITH [NO] DATA` (`r7d12`).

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
    .seed("ctas_org", "ctas_db", "alice", TimeoutCeiling::default())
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

fn col(out: &QueryOutcome, col: usize) -> Vec<String> {
  (0..out.row_li.len())
    .map(|row| cell(out, row, col))
    .collect()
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
fn ctas_derives_types_names_and_copies_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(
      &mut s,
      "CREATE TABLE src (id int, name text);\
       INSERT INTO src VALUES (1, 'a'), (2, 'b');",
    )
    .await?;
    let out = outcome(
      &mut s,
      "CREATE TABLE dst AS SELECT id, name, id + 1 AS next_id FROM src ORDER BY id",
    )
    .await?;
    assert_eq!(out.tag, "SELECT 2");
    let rows = exec(&mut s, "SELECT id, name, next_id FROM dst ORDER BY id").await?;
    assert_eq!(col(&rows, 0), vec!["1", "2"]);
    assert_eq!(col(&rows, 1), vec!["a", "b"]);
    assert_eq!(col(&rows, 2), vec!["2", "3"]);

    let attrs = exec(
      &mut s,
      "SELECT attname, format_type(atttypid, atttypmod), attnotnull \
       FROM pg_attribute \
       WHERE attrelid = 'dst'::regclass AND attnum > 0 AND NOT attisdropped \
       ORDER BY attnum",
    )
    .await?;
    assert_eq!(col(&attrs, 0), vec!["id", "name", "next_id"]);
    assert_eq!(col(&attrs, 1), vec!["integer", "text", "integer"]);
    assert_eq!(col(&attrs, 2), vec!["f", "f", "f"]);

    exec(&mut s, "INSERT INTO dst VALUES (3, 'c', 4)").await?;
    let cnt = exec(&mut s, "SELECT count(*) FROM dst").await?;
    assert_eq!(cell(&cnt, 0, 0), "3");
    Ok(())
  }))
}

#[test]
fn ctas_explicit_column_names_aliases_and_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(
      &mut s,
      "CREATE TABLE dst (x, y) AS SELECT 1 AS a, 't' AS b, 3 AS c",
    )
    .await?;
    let attrs = exec(
      &mut s,
      "SELECT attname FROM pg_attribute \
       WHERE attrelid = 'dst'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
    )
    .await?;
    assert_eq!(col(&attrs, 0), vec!["x", "y", "c"]);
    let row = exec(&mut s, "SELECT x, y, c FROM dst").await?;
    assert_eq!(cell(&row, 0, 0), "1");
    assert_eq!(cell(&row, 0, 1), "t");
    assert_eq!(cell(&row, 0, 2), "3");

    assert_eq!(
      err_sqlstate(&mut s, "CREATE TABLE too_many (a, b) AS SELECT 1").await?,
      "42601"
    );
    // Column constraints and defaults are not part of CREATE TABLE AS.
    assert_eq!(
      err_sqlstate(&mut s, "CREATE TABLE bad (a int DEFAULT 1) AS SELECT 1").await?,
      "42601"
    );
    assert_eq!(
      err_sqlstate(&mut s, "CREATE TABLE bad2 (a int) AS SELECT 1").await?,
      "42601"
    );
    Ok(())
  }))
}

#[test]
fn ctas_with_no_data_if_not_exists_and_empty_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    exec(
      &mut s,
      "CREATE TABLE src (id int); INSERT INTO src VALUES (1), (2);",
    )
    .await?;
    let out = outcome(
      &mut s,
      "CREATE TABLE nodata AS SELECT id FROM src WITH NO DATA",
    )
    .await?;
    assert_eq!(out.tag, "SELECT 0");
    let cnt = exec(&mut s, "SELECT count(*) FROM nodata").await?;
    assert_eq!(cell(&cnt, 0, 0), "0");
    exec(&mut s, "INSERT INTO nodata VALUES (7)").await?;
    assert_eq!(
      cell(&exec(&mut s, "SELECT id FROM nodata").await?, 0, 0),
      "7"
    );

    let empty = outcome(
      &mut s,
      "CREATE TABLE empty_out AS SELECT id FROM src WHERE false",
    )
    .await?;
    assert_eq!(empty.tag, "SELECT 0");
    assert_eq!(
      cell(&exec(&mut s, "SELECT count(*) FROM empty_out").await?, 0, 0),
      "0"
    );

    exec(&mut s, "CREATE TABLE once AS SELECT 1 AS a").await?;
    let out = outcome(&mut s, "CREATE TABLE IF NOT EXISTS once AS SELECT 2 AS a").await?;
    assert_eq!(out.tag, "SELECT 0");
    assert_eq!(cell(&exec(&mut s, "SELECT a FROM once").await?, 0, 0), "1");
    assert_eq!(
      err_sqlstate(&mut s, "CREATE TABLE once AS SELECT 3 AS a").await?,
      "42P07"
    );
    Ok(())
  }))
}

#[test]
fn ctas_failure_rolls_back_table_and_keeps_txn_visibility() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = seed_session().await?;
    // A runtime query failure must not leave the target table behind.
    assert!(
      try_exec(&mut s, "CREATE TABLE boom AS SELECT 1 / 0 AS x")
        .await
        .is_err()
    );
    let cnt = exec(
      &mut s,
      "SELECT count(*) FROM pg_class WHERE relname = 'boom'",
    )
    .await?;
    assert_eq!(cell(&cnt, 0, 0), "0");
    assert_eq!(err_sqlstate(&mut s, "SELECT * FROM boom").await?, "42P01");

    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "CREATE TABLE tx_t AS SELECT 1 AS a").await?;
    assert_eq!(cell(&exec(&mut s, "SELECT a FROM tx_t").await?, 0, 0), "1");
    exec(&mut s, "INSERT INTO tx_t VALUES (2)").await?;
    exec(&mut s, "COMMIT").await?;
    assert_eq!(
      cell(&exec(&mut s, "SELECT count(*) FROM tx_t").await?, 0, 0),
      "2"
    );

    exec(&mut s, "CREATE TEMP TABLE tmp_ctas AS SELECT 9 AS a").await?;
    assert_eq!(
      cell(&exec(&mut s, "SELECT a FROM tmp_ctas").await?, 0, 0),
      "9"
    );
    Ok(())
  }))
}
