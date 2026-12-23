//! Transaction-scoped visibility of `CREATE FUNCTION` / `CREATE PROCEDURE`.

use std::error;

use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

fn function_sql(name: &str, value: i32) -> String {
  format!(
    "CREATE FUNCTION {name}() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN {value}; END $$"
  )
}

#[test]
fn routine_ddl_rolls_back_with_transaction() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    let out = sql(session.execute(&function_sql("txn_rollback_fn", 1)).await)?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    sql(session.execute("ROLLBACK").await)?;

    assert!(session.execute("SELECT txn_rollback_fn()").await.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn routine_ddl_rolls_back_to_savepoint() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("SAVEPOINT routine_sp").await)?;
    sql(session.execute(&function_sql("txn_savepoint_fn", 2)).await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT routine_sp").await)?;
    sql(session.execute("COMMIT").await)?;

    assert!(session.execute("SELECT txn_savepoint_fn()").await.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn routine_ddl_commit_publishes_function() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute(&function_sql("txn_commit_fn", 7)).await)?;
    sql(session.execute("COMMIT").await)?;

    let out = sql(session.execute("SELECT txn_commit_fn()").await)?;
    assert_eq!(out.tag, "SELECT 1");
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"7".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn routine_replace_rolls_back_to_savepoint() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute(&function_sql("txn_sp_replace_fn", 4)).await)?;
    sql(session.execute("SAVEPOINT routine_replace_sp").await)?;
    sql(
      session
        .execute(
          "CREATE OR REPLACE FUNCTION txn_sp_replace_fn() RETURNS int LANGUAGE plpgsql \
           AS $$ BEGIN RETURN 5; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute("ROLLBACK TO SAVEPOINT routine_replace_sp")
        .await,
    )?;
    sql(session.execute("COMMIT").await)?;

    let out = sql(session.execute("SELECT txn_sp_replace_fn()").await)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"4".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn routine_replace_rollback_keeps_old_body() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute(&function_sql("txn_replace_fn", 1)).await)?;

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute(
          "CREATE OR REPLACE FUNCTION txn_replace_fn() RETURNS int LANGUAGE plpgsql \
           AS $$ BEGIN RETURN 2; END $$",
        )
        .await,
    )?;
    sql(session.execute("ROLLBACK").await)?;

    let out = sql(session.execute("SELECT txn_replace_fn()").await)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute(
          "CREATE OR REPLACE FUNCTION txn_replace_fn() RETURNS int LANGUAGE plpgsql \
           AS $$ BEGIN RETURN 3; END $$",
        )
        .await,
    )?;
    sql(session.execute("COMMIT").await)?;

    let out = sql(session.execute("SELECT txn_replace_fn()").await)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"3".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
