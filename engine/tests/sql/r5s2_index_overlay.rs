//! Secondary-index pushdown must merge a transaction's own uncommitted writes.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|error| format!("{} ({})", error.message, error.sqlstate))?;
  Ok(())
}

async fn text_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|error| format!("{} ({})", error.message, error.sqlstate))?;
  let Some(last) = out_li.into_iter().last() else {
    return Ok(Vec::new());
  };
  let ExecOutput::RowSet(batch) = last else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .iter()
      .filter_map(|row| row.first().and_then(|cell| cell.as_deref()))
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .collect(),
  )
}

#[test]
fn index_lookup_sees_the_transactions_uncommitted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    for sql in [
      "CREATE TABLE idx_overlay (id int8 PRIMARY KEY, grp int4, name text)",
      "CREATE INDEX idx_overlay_grp ON idx_overlay (grp)",
      "INSERT INTO idx_overlay VALUES (1, 1, 'a')",
      "BEGIN",
      "INSERT INTO idx_overlay VALUES (2, 1, 'b')",
      "UPDATE idx_overlay SET name = 'c' WHERE id = 1",
    ] {
      exec_ok(&mut session, sql).await?;
    }
    assert_eq!(
      text_li(
        &mut session,
        "SELECT name FROM idx_overlay WHERE grp = 1 ORDER BY name",
      )
      .await?,
      vec!["b", "c"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
