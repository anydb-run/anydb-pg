use std::error;

use anydb_base::TimeoutBudget;
use anydb_spi_kv::KvStore;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, own_output};
use anydb_pg_proto::SqlSessionSpi;
use hio_sync::AbortSource;

pub(super) async fn run<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql_text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  run_budget(session, sql_text, TimeoutBudget::empty()).await
}

pub(super) async fn run_budget<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql_text: &str,
  budget: TimeoutBudget,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql_text, budget, &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}
