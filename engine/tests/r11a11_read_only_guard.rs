//! Read-only transaction guard across SQL `EXECUTE`, extended-query execution
//! and `EXPLAIN ANALYZE`, plus row locking and sequence functions.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map(|_| ())
    .map_err(|diag| format!("`{sql}` failed ({}): {}", diag.sqlstate, diag.message).into())
}

async fn expect_state(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  expected: &str,
) -> TestResult {
  let abort = AbortSource::new();
  let token = abort.token();
  let err = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .err()
    .ok_or_else(|| format!("`{sql}` unexpectedly succeeded"))?;
  assert_eq!(
    err.sqlstate, expected,
    "unexpected state for `{sql}`: {}",
    err.message
  );
  Ok(())
}

async fn exec_extended(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  name: &str,
  sql: &str,
) -> Result<Result<(), String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let no_param: &[Option<&[u8]>] = &[];
  session
    .parse(name, sql, &[], TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("parse `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  session
    .bind(BindReq {
      portal: name,
      stmt: name,
      param_format_li: &[],
      param_val_li: no_param,
      result_format_li: &[],
    })
    .await
    .map_err(|diag| format!("bind `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  Ok(
    session
      .execute_portal(name, 0, TimeoutBudget::empty(), &token)
      .await
      .map(|_| ())
      .map_err(|diag| diag.sqlstate.to_owned()),
  )
}

async fn scalar(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("`{sql}` failed ({}): {}", diag.sqlstate, diag.message))?;
  let Some(ExecOutput::RowSet(batch)) = out_li.into_iter().next() else {
    return Ok(String::new());
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_deref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}

async fn new_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("ro_org", "ro_db", "postgres", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut session = EmbedSqlSession::new(engine, auth);
  exec(&mut session, "CREATE TABLE t (id int8 PRIMARY KEY)").await?;
  exec(&mut session, "INSERT INTO t VALUES (1), (2), (3)").await?;
  exec(&mut session, "CREATE SEQUENCE seq_ro").await?;
  Ok(session)
}

#[test]
fn sql_execute_honors_default_transaction_read_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    exec(&mut session, "SET default_transaction_read_only = on").await?;
    exec(&mut session, "PREPARE p_ro AS INSERT INTO t VALUES (9)").await?;
    expect_state(&mut session, "EXECUTE p_ro", "25006").await?;
    exec(&mut session, "SET default_transaction_read_only = off").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "3");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn extended_fast_path_rejects_write_in_read_only_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    exec(&mut session, "BEGIN READ ONLY").await?;
    let state = exec_extended(&mut session, "ro_insert", "INSERT INTO t VALUES (4)").await?;
    assert_eq!(state.err().as_deref(), Some("25006"));
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "3");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explain_analyze_write_rejected_in_read_only_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    exec(&mut session, "BEGIN READ ONLY").await?;
    expect_state(&mut session, "EXPLAIN ANALYZE DELETE FROM t", "25006").await?;
    exec(&mut session, "ROLLBACK").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "3");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn read_only_rejects_row_locks_and_sequence_updates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    for sql in [
      "SELECT * FROM t FOR UPDATE",
      "SELECT * FROM t FOR SHARE",
      "SELECT nextval('seq_ro')",
      "SELECT setval('seq_ro', 10)",
    ] {
      exec(&mut session, "BEGIN READ ONLY").await?;
      expect_state(&mut session, sql, "25006").await?;
      exec(&mut session, "ROLLBACK").await?;
    }
    // Normal read-write statements and plain read-only queries keep working.
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "3");
    assert_eq!(scalar(&mut session, "SELECT nextval('seq_ro')").await?, "1");
    exec(&mut session, "SELECT * FROM t FOR UPDATE").await?;
    exec(&mut session, "INSERT INTO t VALUES (5)").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_read_write_overrides_default_read_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    exec(&mut session, "SET default_transaction_read_only = on").await?;
    assert_eq!(
      scalar(&mut session, "SHOW transaction_read_only").await?,
      "on"
    );

    // A plain BEGIN inherits the session default and still rejects writes.
    exec(&mut session, "BEGIN").await?;
    assert_eq!(
      scalar(&mut session, "SHOW transaction_read_only").await?,
      "on"
    );
    expect_state(&mut session, "INSERT INTO t VALUES (4)", "25006").await?;
    exec(&mut session, "ROLLBACK").await?;

    // Explicit READ WRITE overrides the session default for this transaction.
    exec(&mut session, "BEGIN READ WRITE").await?;
    assert_eq!(
      scalar(&mut session, "SHOW transaction_read_only").await?,
      "off"
    );
    exec(&mut session, "INSERT INTO t VALUES (4)").await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "4");

    // SET TRANSACTION READ WRITE also overrides the default.
    exec(&mut session, "BEGIN").await?;
    exec(&mut session, "SET TRANSACTION READ WRITE").await?;
    assert_eq!(
      scalar(&mut session, "SHOW transaction_read_only").await?,
      "off"
    );
    exec(&mut session, "INSERT INTO t VALUES (5)").await?;
    exec(&mut session, "COMMIT").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "5");

    // SET TRANSACTION READ ONLY still takes effect inside a read-write block.
    exec(&mut session, "BEGIN READ WRITE").await?;
    exec(&mut session, "SET TRANSACTION READ ONLY").await?;
    assert_eq!(
      scalar(&mut session, "SHOW transaction_read_only").await?,
      "on"
    );
    expect_state(&mut session, "INSERT INTO t VALUES (6)", "25006").await?;
    exec(&mut session, "ROLLBACK").await?;

    // Autocommit statements keep honoring the session default.
    expect_state(&mut session, "INSERT INTO t VALUES (7)", "25006").await?;
    exec(&mut session, "SET default_transaction_read_only = off").await?;
    exec(&mut session, "INSERT INTO t VALUES (7)").await?;
    assert_eq!(scalar(&mut session, "SELECT count(*) FROM t").await?, "6");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
