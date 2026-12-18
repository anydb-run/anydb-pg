//! `ALTER SEQUENCE` option changes must rebase the resident auto-id window.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{pl_sql, support};

type TestResult = Result<(), String>;

async fn session() -> Result<EmbedSqlSession<MockTiKvClient>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, role) = engine
    .seed(
      "rev07f3e4a_seq_opt",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  Ok(EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org, db, role).identity,
  ))
}

#[test]
fn increment_change_rebases_the_cached_window() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut sess = session().await?;
    exec_all(&mut sess, "CREATE SEQUENCE inc_seq").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('inc_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(&mut sess, "ALTER SEQUENCE inc_seq INCREMENT BY 2").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('inc_seq')")
        .await?
        .as_deref(),
      Some("3"),
      "the old window would still serve 2 with the previous step"
    );
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('inc_seq')")
        .await?
        .as_deref(),
      Some("5")
    );
    Ok(())
  })
}

#[test]
fn narrowed_bound_takes_effect_immediately() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut sess = session().await?;
    exec_all(&mut sess, "CREATE SEQUENCE bound_seq MAXVALUE 3").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('bound_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(&mut sess, "ALTER SEQUENCE bound_seq MAXVALUE 2").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('bound_seq')")
        .await?
        .as_deref(),
      Some("2")
    );
    // The cached window still held 3..8; the narrowed bound must reject them.
    let state = exec_err(&mut sess, "SELECT nextval('bound_seq')").await?;
    assert!(!state.is_empty(), "an out-of-bounds value must fail");

    exec_all(&mut sess, "CREATE SEQUENCE min_seq MINVALUE 5 START 5").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('min_seq')")
        .await?
        .as_deref(),
      Some("5")
    );
    exec_all(&mut sess, "ALTER SEQUENCE min_seq MINVALUE 10").await?;
    let state = exec_err(&mut sess, "SELECT nextval('min_seq')").await?;
    assert!(!state.is_empty(), "a value below MINVALUE must fail");
    Ok(())
  })
}

#[test]
fn no_bound_clause_clears_the_cached_limit() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut sess = session().await?;
    exec_all(&mut sess, "CREATE SEQUENCE bound_none MAXVALUE 2").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('bound_none')")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(&mut sess, "ALTER SEQUENCE bound_none NO MAXVALUE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('bound_none')")
        .await?
        .as_deref(),
      Some("2")
    );
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('bound_none')")
        .await?
        .as_deref(),
      Some("3"),
      "NO MAXVALUE must drop the old ceiling from the cached window"
    );

    exec_all(&mut sess, "CREATE SEQUENCE min_none MINVALUE 1").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('min_none')")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(&mut sess, "ALTER SEQUENCE min_none NO MINVALUE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('min_none')")
        .await?
        .as_deref(),
      Some("2")
    );
    Ok(())
  })
}
