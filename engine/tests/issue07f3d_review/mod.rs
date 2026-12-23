//! Split modules of the `07f3d` review suite.

use anydb_base::OrgId;

use crate::auth;
mod part_a;
mod part_b;
use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth};
use auth::login;

use crate::{pl_sql, support};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  auth: PgOrgAuth<ScopedMemKvStore>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
  org_id: anydb_base::OrgId,
}

async fn build() -> Result<Fixture, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, ..) = engine
    .seed("review", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("review")).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, "review", "admin", "main_db").await?;
  Ok(Fixture {
    engine: Rc::clone(&engine),
    auth,
    admin: EmbedSqlSession::new(engine, admin_id),
    org_id: OrgId::new(org.tenant_id),
  })
}
