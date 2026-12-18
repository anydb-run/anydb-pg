use anydb_base::TimeoutBudget;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use hio_sync::AbortSource;

pub(super) async fn run_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql_text: &str,
) -> Result<Box<PgDiag>, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected query to fail: {sql_text}")),
    Err(diag) => Ok(diag),
  }
}
