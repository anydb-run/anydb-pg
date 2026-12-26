//! Regression tests for AR71_02: temporary table reclamation and auth helpers
//! must reject zero organization, tenant and role identifiers instead of
//! falling back to `TenantId::ROOT` or `SYSTEM_PRINCIPAL_ID`.

use std::error;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig,
  auth::{try_auth_lookup, try_session_identity},
};
use anydb_spi_tenant::Error as TenantErr;
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn ar71_02_temp_cleanup_identity_rejects_zero_org_and_role_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (org, db, role) = engine
      .seed(
        "ar71_02_org",
        "ar71_02_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = DatabaseId::new(db.db_id.get());

    let zero_org_err = engine
      .temp_cleanup_identity(OrgId::new(0), db_id, role.role_id)
      .expect_err("zero org_id must be rejected with SQLSTATE 22023");
    assert_eq!(zero_org_err.sqlstate, "22023");

    let zero_role_err = engine
      .temp_cleanup_identity(org_id, db_id, RoleId::default())
      .expect_err("zero role_id must be rejected with SQLSTATE 22023");
    assert_eq!(zero_role_err.sqlstate, "22023");

    let identity = engine
      .temp_cleanup_identity(org_id, db_id, role.role_id)
      .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;
    assert_eq!(identity.tenant_id.get(), org.tenant_id);
    assert_eq!(identity.principal_id.get(), role.role_id.get());
    assert!(identity.is_superuser);
    assert!(identity.is_system);

    let sweep_err = engine
      .sweep_stale_temp_tables(OrgId::new(0), db_id, TimeoutBudget::empty())
      .await
      .expect_err("sweep must reject zero org_id with SQLSTATE 22023");
    assert_eq!(sweep_err.sqlstate, "22023");

    engine
      .sweep_stale_temp_tables(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("{} ({})", err.message, err.sqlstate))?;

    let mut zero_tenant = org.clone();
    zero_tenant.tenant_id = 0;
    assert!(matches!(
      try_session_identity(&zero_tenant, &db, &role),
      Err(TenantErr::InvalidCredential)
    ));
    assert!(matches!(
      try_auth_lookup(zero_tenant, db.clone(), role.clone()),
      Err(TenantErr::InvalidCredential)
    ));

    let mut zero_role = role.clone();
    zero_role.role_id = RoleId::default();
    assert!(matches!(
      try_session_identity(&org, &db, &zero_role),
      Err(TenantErr::InvalidCredential)
    ));
    assert!(matches!(
      try_auth_lookup(org, db, zero_role),
      Err(TenantErr::InvalidCredential)
    ));
    Ok(())
  }))
}
