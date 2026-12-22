//! SQL execution helpers shared by the PL and ACL regression suites.

include!("statement.rs");

/// Runs one statement expected to fail and returns its `SQLSTATE`.
pub async fn exec_err<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}
