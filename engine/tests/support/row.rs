use core::str::from_utf8;

use anydb_base::TimeoutBudget;
use anydb_spi_kv::KvStore;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio_sync::AbortSource;

use crate::pl_sql::sql;

pub(super) async fn row_li<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<Vec<Vec<Option<String>>>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .and_then(|raw| from_utf8(raw).ok())
              .map(str::to_owned)
          })
          .collect()
      })
      .collect(),
  )
}
