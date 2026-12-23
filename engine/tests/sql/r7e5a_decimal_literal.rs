//! Decimal literals bind as exact `numeric` values.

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
    .seed("dec_org", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("dec_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "dec_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn decimal_literals_are_exact_numeric() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      cell_str(&mut session, "SELECT pg_typeof(0.06)::text").await?.as_deref(),
      Some("numeric")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 0.06 - 0.01").await?.as_deref(),
      Some("0.05")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT 0.06 + 0.01").await?.as_deref(),
      Some("0.07")
    );
    assert_eq!(
      cell_str(&mut session, "SELECT pg_typeof(1e3)::text").await?.as_deref(),
      Some("numeric")
    );
    exec_all(&mut session, "CREATE TABLE dec_boundary (v numeric);").await?;
    exec_all(
      &mut session,
      "INSERT INTO dec_boundary VALUES (0.05), (0.07), (0.049999999999999996), (0.07000000000000001);",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT count(*) FROM dec_boundary WHERE v BETWEEN 0.06 - 0.01 AND 0.06 + 0.01",
      )
      .await?
      .as_deref(),
      Some("2")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
