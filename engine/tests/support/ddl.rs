use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;

use crate::support;

pub(super) async fn new_session() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
    OrgId,
    DatabaseId,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await?;
  let org_id = org.org_id;
  let db_id = database.db_id;
  let auth = auth_lookup(org, database, role).identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session, org_id, db_id))
}
