use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgRoleRecord, auth::try_auth_lookup,
};
use anydb_spi_tenant::CapMask;
use anydb_tenant::TenantMeta;

use crate::support;

pub(super) struct Fixture {
  pub(super) engine: Rc<EngineCtx<ScopedMemKvStore>>,
  pub(super) org_id: OrgId,
  pub(super) db_id: DatabaseId,
  pub(super) org: TenantMeta,
  pub(super) database: anydb_catalog::DatabaseMeta,
  pub(super) admin_role: PgRoleRecord,
}

pub(super) fn session(f: &Fixture, role: &PgRoleRecord) -> EmbedSqlSession<ScopedMemKvStore> {
  EmbedSqlSession::new(
    Rc::clone(&f.engine),
    try_auth_lookup(f.org.clone(), f.database.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  )
}

pub(super) async fn make_role(f: &Fixture, name: &str) -> Result<PgRoleRecord, String> {
  f.engine
    .create_role(CreateRoleSpec::login(
      f.org_id,
      f.db_id,
      name,
      false,
      CapMask::from_raw(0),
      None,
    ))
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
    org_id: OrgId::new(org_meta.tenant_id),
    db_id: db_meta.db_id,
    org: org_meta,
    database: db_meta,
    admin_role,
  };
  let admin = session(&f, &f.admin_role);
  Ok((f, admin))
}
