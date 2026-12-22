use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_runtime::AnyDbConfig;

use crate::{auth::login, pl_sql::cell_str, support};

pub(super) async fn cell(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<String, String> {
  Ok(cell_str(session, query).await?.unwrap_or_default())
}

pub(super) async fn build(org: &str, db: &str) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(org, db, "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org)).map_err(|e| e.to_string())?;
  let id = login(&auth, org, "admin", db).await?;
  Ok(EmbedSqlSession::new(engine, id))
}
