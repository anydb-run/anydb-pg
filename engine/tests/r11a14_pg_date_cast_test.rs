//! r11a14: PostgreSQL date(text) and timestamp(text) cast-style functions.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/mod.rs"]
mod support;

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

async fn cell_str(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(query, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.into_iter().last() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

async fn build() -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(
      "date_cast_org",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("date_cast_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "date_cast_org", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

#[test]
fn pg_date_and_timestamp_cast_functions() -> Result<(), String> {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      cell_str(&mut session, "SELECT date('1994-01-01')").await?,
      Some(String::from("1994-01-01"))
    );
    assert_eq!(
      cell_str(&mut session, "SELECT timestamp('1994-01-01 12:00:00')").await?,
      Some(String::from("1994-01-01 12:00:00"))
    );
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT date('1994-01-01') + interval '1' year"
      )
      .await?,
      Some(String::from("1995-01-01 00:00:00"))
    );
    let abort = AbortSource::new();
    let err = session
      .execute_simple(
        "SELECT date('1994-01-01', 'YYYY')",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("two-argument date must stay unsupported");
    assert_eq!(err.sqlstate, "42883");
    Ok(())
  })
}
