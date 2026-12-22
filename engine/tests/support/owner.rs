use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_runtime::AnyDbConfig;

use crate::{auth::login, support};

pub(super) struct Fixture {
  pub(super) engine: Rc<EngineCtx<ScopedMemKvStore>>,
  pub(super) auth: PgOrgAuth<ScopedMemKvStore>,
  pub(super) admin: EmbedSqlSession<ScopedMemKvStore>,
  pub(super) org_id: OrgId,
  pub(super) db_id: DatabaseId,
}

pub(super) async fn build(org: &str) -> Result<Fixture, String> {
  let engine =
    Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())?);
  let (org_meta, db_meta, _) = engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org)).map_err(|err| err.to_string())?;
  let admin_id = login(&auth, org, "admin", "main_db").await?;
  Ok(Fixture {
    admin: EmbedSqlSession::new(Rc::clone(&engine), admin_id),
    engine,
    auth,
    org_id: org_meta.org_id,
    db_id: db_meta.db_id,
  })
}

pub(super) async fn session(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  auth: &PgOrgAuth<ScopedMemKvStore>,
  org: &str,
  role: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let id = login(auth, org, role, "main_db").await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), id))
}
