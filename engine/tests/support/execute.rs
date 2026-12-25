use anydb_base::TimeoutBudget;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio_sync::AbortSource;

/// Unwraps one statement result into a test error.
pub fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

/// Runs one statement batch on `session`.
pub async fn exec_all<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  batch: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

const _: () = {
  let _ = sql::<()>;
  let _ = exec_all::<ScopedMemKvStore>;
};
