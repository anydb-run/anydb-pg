use anydb_pg_engine::PgOrgAuth;
use anydb_spi_tenant::{EngineAuthSpi as _, EngineLoginReq};

use super::*;

#[test]
fn r14_principal_freeze_and_cross_tenant_write_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (org_a, db_a, role_a) = engine
      .seed("org_iso_a", "db_a", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, _db_b, role_b) = engine
      .seed("org_iso_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a, role_a.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    // Tenant A cannot insert or update rows targeting Tenant B (`42501`).
    expect_denied(
      &mut sess_a,
      &format!(
        "INSERT INTO anydb.principal (principal_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (9101, {}, 'intruder', 0, false, false, 1, 1)",
        org_b.tenant_id
      ),
    )
    .await?;

    let _ = role_b;
    // Freezing a principal inside Tenant A via ControlledDirect UPDATE works and invalidates auth.
    let updated = exec_ok(
      &mut sess_a,
      &format!(
        "UPDATE anydb.principal SET frozen = true WHERE principal_id = {} RETURNING frozen",
        role_a.role_id.get()
      ),
    )
    .await?;
    assert_eq!(updated, vec![vec![Some(String::from("t"))]]);
    engine.invalidate_org_cache(OrgId::new(org_a.tenant_id));

    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_a.name.as_str()));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "db_a",
      tenant_hint: Some(org_a.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org_a.name.as_str()),
    };
    let abort = AbortSource::new();
    assert!(
      auth.resolve_auth(&req, None, &abort.token()).await.is_err(),
      "frozen principal must fail login"
    );

    exec_ok(
      &mut sess_a,
      &format!(
        "UPDATE anydb.principal SET frozen = false WHERE principal_id = {}",
        role_a.role_id.get()
      ),
    )
    .await?;
    engine.invalidate_org_cache(OrgId::new(org_a.tenant_id));
    assert!(
      auth.resolve_auth(&req, None, &abort.token()).await.is_ok(),
      "unfrozen principal must log in again"
    );
    Ok(())
  })
}
