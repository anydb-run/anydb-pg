use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleScope, TimeoutCeiling};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;

use crate::support;

pub(super) struct Fixture {
  pub(super) engine: Rc<EngineCtx<ScopedMemKvStore>>,
  pub(super) org_id: OrgId,
  pub(super) db_id: DatabaseId,
  pub(super) org: anydb_org::OrgMeta,
  pub(super) database: anydb_catalog::DatabaseMeta,
  pub(super) admin_role: anydb_org::OrgRole,
}

pub(super) fn session(f: &Fixture, role: &anydb_org::OrgRole) -> EmbedSqlSession<ScopedMemKvStore> {
  EmbedSqlSession::new(
    Rc::clone(&f.engine),
    auth_lookup(f.org.clone(), f.database.clone(), role.clone()).identity,
  )
}

pub(super) async fn make_role(f: &Fixture, name: &str) -> Result<anydb_org::OrgRole, String> {
  f.engine
    .create_role(f.org_id, f.db_id, name, RoleScope::DatabaseScoped, None)
    .await
    .map_err(|err| err.to_string())
}

pub(super) async fn fixture(
  org: &str,
) -> Result<(Fixture, EmbedSqlSession<ScopedMemKvStore>), String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org_meta, db_meta, admin_role) = engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let f = Fixture {
    engine,
    org_id: org_meta.org_id,
    db_id: db_meta.db_id,
    org: org_meta,
    database: db_meta,
    admin_role,
  };
  let admin = session(&f, &f.admin_role);
  Ok((f, admin))
}
