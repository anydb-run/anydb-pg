//! `ALTER SEQUENCE` option changes must rebase the resident auto-id window.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{pl_sql, support};

type TestResult = Result<(), String>;

async fn session() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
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
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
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
    let first = cell_str(&mut sess, "SELECT nextval('inc_seq')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      first > 1,
      "the old window would keep serving the previous step: {first}"
    );
    let second = cell_str(&mut sess, "SELECT nextval('inc_seq')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert_eq!(
      second - first,
      2,
      "every following value must advance by the new increment"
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
    // The durable watermark already sits past the narrowed bound; without a
    // RESTART the next allocation must be rejected instead of rewinding.
    let state = exec_err(&mut sess, "SELECT nextval('bound_seq')").await?;
    assert!(!state.is_empty(), "an out-of-bounds value must fail");

    exec_all(&mut sess, "CREATE SEQUENCE min_seq MINVALUE 5 START 5").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT nextval('min_seq')")
        .await?
        .as_deref(),
      Some("5")
    );
    exec_all(&mut sess, "ALTER SEQUENCE min_seq MINVALUE 20").await?;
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
    let first = cell_str(&mut sess, "SELECT nextval('bound_none')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      first > 1,
      "the old ceiling must not cap the refilled window: {first}"
    );
    let second = cell_str(&mut sess, "SELECT nextval('bound_none')")
      .await?
      .ok_or("nextval returned NULL")?
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      second > first,
      "NO MAXVALUE must allow allocation beyond the old ceiling"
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
