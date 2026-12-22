use std::{error, time::Instant};

use anydb_kv_spi::KvStore;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, own_output};
use anydb_base::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use hio_sync::AbortSource;

pub(super) async fn try_exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

pub(super) async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}
