//! Uncorrelated integer `IN` keeps null and empty-set three-valued logic.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed("in_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("in_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "in_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn integer_in_set_preserves_three_valued_logic() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(&mut session, "CREATE TABLE in_set (k int8);").await?;
    exec_all(
      &mut session,
      "INSERT INTO in_set VALUES (1), (2), (3), (3), (NULL);",
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT 1 IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 3 IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 4 IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      None
    );
    assert_eq!(
      cell_str(&mut session, "SELECT NULL::int8 IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      None
    );
    exec_all(&mut session, "DELETE FROM in_set WHERE k IS NULL;").await?;
    assert_eq!(
      cell_str(&mut session, "SELECT 4 IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 4 NOT IN (SELECT k FROM in_set)")
        .await?
        .as_deref(),
      Some("t")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 1 IN (SELECT NULL::int8)")
        .await?
        .as_deref(),
      None
    );
    exec_all(&mut session, "CREATE TABLE in_empty (k int8);").await?;
    assert_eq!(
      cell_str(&mut session, "SELECT 1 IN (SELECT k FROM in_empty)")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT NULL::int8 IN (SELECT k FROM in_empty)"
      )
      .await?
      .as_deref(),
      Some("f")
    );
    exec_all(
      &mut session,
      "CREATE TABLE in_probe (a int8); INSERT INTO in_probe VALUES (1), (2), (3), (4);",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM in_probe WHERE a IN (SELECT k FROM in_set)"
      )
      .await?
      .as_deref(),
      Some("3")
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT sum(a) FROM in_probe WHERE a IN (SELECT k FROM in_set)"
      )
      .await?
      .as_deref(),
      Some("6")
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM (SELECT a, a IN (SELECT k FROM in_set) AS hit FROM in_probe) s WHERE hit"
      )
      .await?
      .as_deref(),
      Some("3")
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM in_probe p WHERE p.a IN (SELECT k FROM in_set WHERE k <= p.a)"
      )
      .await?
      .as_deref(),
      Some("3")
    );
    exec_all(
      &mut session,
      "CREATE TABLE in_other (a int8, b int8); INSERT INTO in_other VALUES (1, 10), (2, 20), (4, 40), (9, 90);",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM in_probe p JOIN in_other o ON p.a = o.a WHERE p.a IN (SELECT k FROM in_set)"
      )
      .await?
      .as_deref(),
      Some("2")
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT sum(o.b) FROM in_probe p JOIN in_other o ON p.a = o.a WHERE p.a IN (SELECT k FROM in_set)"
      )
      .await?
      .as_deref(),
      Some("30")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
