//! `07h1a`: `SET LOCAL SCHEMA ''`, JSON record table functions, named RPC
//! arguments and real `EXPLAIN (FORMAT JSON)` cost fields.

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::{exec_all as exec, exec_err};
use review::cell;
use row::row_li;

use crate::{pl_sql, review, row};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  review::build("h1a", "h1a_db").await
}

#[test]
fn local_schema_empty_clears_and_rolls_back() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(&mut s, "SET SCHEMA 'public'").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "public");
    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "SET LOCAL SCHEMA ''").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "");
    exec(&mut s, "ROLLBACK").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "public");
    assert_eq!(exec_err(&mut s, "SET SCHEMA public").await?, "42601");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn explain_json_reports_plan_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let text = cell(&mut s, "EXPLAIN (FORMAT JSON) SELECT 1").await?;
    assert!(text.contains("\"Plan Rows\""), "{text}");
    assert!(text.contains("\"Total Cost\""), "{text}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn json_record_functions_map_columns_and_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let row = row_li(
      &mut s,
      "SELECT a, b FROM json_to_record('{\"a\":1,\"b\":\"x\"}') AS t(a int, b text)",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![Some(String::from("1")), Some(String::from("x"))]]
    );
    let row = row_li(
      &mut s,
      "SELECT a FROM jsonb_to_recordset('[{\"a\":1},{\"a\":2}]') AS t(a int)",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![Some(String::from("1"))], vec![Some(String::from("2"))]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn json_each_preserves_object_order_and_json_literals() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let row = row_li(
      &mut s,
      "SELECT key, value FROM json_each('{\"b\":2,\"a\":1}')",
    )
    .await?;
    assert_eq!(
      row,
      vec![
        vec![Some(String::from("b")), Some(String::from("2"))],
        vec![Some(String::from("a")), Some(String::from("1"))],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn reg_catalog_casts_resolve_and_render_names() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(&mut s, "SELECT 'pg_class'::regclass::text").await?,
      "pg_class"
    );
    assert_eq!(
      cell(&mut s, "SELECT 'public'::regnamespace::text").await?,
      "public"
    );
    assert_eq!(
      cell(&mut s, "SELECT '{public}'::regnamespace[]::text[]").await?,
      "{public}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn named_rpc_arguments_reorder_by_parameter_name() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(
      &mut s,
      "CREATE FUNCTION rpc_add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
    )
    .await?;
    assert_eq!(cell(&mut s, "SELECT rpc_add(b => 2, a => 40)").await?, "42");
    assert_eq!(
      exec_err(&mut s, "SELECT rpc_add(nope => 1, a => 2)").await?,
      "42883"
    );
    assert_eq!(
      exec_err(&mut s, "SELECT rpc_add(a => 1, 2)").await?,
      "42883"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
