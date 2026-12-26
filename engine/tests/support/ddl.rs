use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};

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
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session, org_id, db_id))
}
