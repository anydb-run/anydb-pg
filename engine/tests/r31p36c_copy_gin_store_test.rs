//! `r31p36c`: COPY flushes GIN maintenance directly through `KvGinStore`.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

#[test]
fn copy_into_gin_table_maintains_direct_store_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    exec_sql(
      &mut session,
      "CREATE TABLE cp_gin (id int PRIMARY KEY, tag text)",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE INDEX cp_gin_idx ON cp_gin USING gin (to_tsvector('simple', tag))",
    )
    .await?;

    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    session
      .execute_simple("COPY cp_gin FROM STDIN", budget, &abort.token())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    session
      .copy_in_data(b"1\talpha\n2\tbeta\n", budget, &abort.token())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    session
      .copy_in_finish(budget, &abort.token())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;

    let rows = exec_sql(
      &mut session,
      "SELECT id FROM cp_gin WHERE to_tsvector('simple', tag) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));
    Ok::<(), Box<dyn error::Error>>(())
  })
}
