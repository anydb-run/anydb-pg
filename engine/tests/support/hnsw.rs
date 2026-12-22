use std::error;

use anydb_base::TimeoutBudget;
use anydb_kv_spi::KvStore;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{ExecOutput, SessionExecSpi};
use hio_sync::AbortSource;

use crate::worker::diag;

pub(super) async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Reads the first cell of the only result set.
pub(super) async fn scalar_text<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  let cell = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .ok_or("scalar query returned no cell")?
    .unwrap_or_default();
  Ok(String::from_utf8_lossy(cell).into_owned())
}
