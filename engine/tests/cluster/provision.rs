//! Provisioning and PG role credential helper checks over `TenantPlane` and `PgProvision`.

use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, OrgId, RoleId, SchemaId, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{MetaKind, meta_object_key};
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, PgDbInstall, PgProvision};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::CAP_TENANT_ADMIN;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn pg_provision_install_db_is_idempotent_and_seeds_strict_acl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let org = engine
      .create_org("prov_org", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let role = engine
      .create_role(CreateRoleSpec::login(
        org_id,
        DatabaseId::new(10),
        "owner",
        false,
        CapMask::from_raw(CAP_TENANT_ADMIN),
        None,
      ))
      .await?;
    let prov = PgProvision::new(engine.kv_backend(), engine.probe().keyspace.id());
    let budget = TimeoutBudget::empty();
    let db_id = DatabaseId::new(10);
    prov
      .install_db(
        PgDbInstall {
          org_id,
          db_id,
          role_id: role.role_id,
          physical_name: "app_db",
          ready: false,
        },
        budget,
      )
      .await?;
    // Second run on the same database must be a clean idempotent no-op.
    prov
      .install_db(
        PgDbInstall {
          org_id,
          db_id,
          role_id: role.role_id,
          physical_name: "app_db",
          ready: true,
        },
        budget,
      )
      .await?;

    let db = engine
      .probe()
      .kv
      .get_database(org_id, db_id, budget)
      .await?
      .ok_or("missing installed database")?;
    assert_eq!(db.name.as_str(), "app_db");
    assert_eq!(db.owner_role_id, role.role_id);

    let public = engine
      .probe()
      .kv
      .get_schema(org_id, db_id, SchemaId::new(1), budget)
      .await?
      .ok_or("missing public schema")?;
    assert_eq!(public.name.as_str(), "public");

    let acl_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db_id.get(),
      0,
      u64::MAX,
    );
    let acl_marker = engine.kv_backend().get(&acl_key, None, None).await?;
    assert!(acl_marker.is_some(), "strict ACL marker must be persisted");

    let tenant_id = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    assert!(
      engine
        .tenant_plane()
        .load_tenant(tenant_id)
        .await?
        .is_some_and(|meta| (meta.engine_mask & (1_u64 << EngineId::PG.get())) != 0)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_provision_credential_and_valid_login_helpers() -> TestResult {
  let engine = support::mock_engine(&AnyDbConfig::default())?;
  let prov = PgProvision::new(engine.kv_backend(), engine.probe().keyspace.id());
  let secret = ServerSecret::from_password(b"pw", b"salt", SCRAM_DEFAULT_ITERATION)?;
  let verifier = secret.encode().into_bytes();
  let cred = prov.credential(verifier.as_slice())?;
  assert!(matches!(cred, AuthCredential::ScramSha256(_)));
  assert!(prov.valid_login(&cred));
  assert!(!prov.valid_login(&AuthCredential::None));
  let _ = RoleId::new(11);
  Ok(())
}
