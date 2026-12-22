use core::str::from_utf8;

use anydb_pg_proto::ExecOutput;

include!("execute.rs");

/// Returns the first cell of one query as UTF-8.
pub async fn cell_str<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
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
