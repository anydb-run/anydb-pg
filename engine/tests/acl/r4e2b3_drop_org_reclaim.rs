//! Tenant teardown, `PgTenantDestroy` two-phase recovery, and suspended-tenant gates.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgOrgAuth, PgTenantDestroy, RuntimeInvalidation,
  auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, TenantDestroySpi, TenantErr as Error};
use anydb_spi_type::{EngineId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn tenant_destroy_spi_drains_databases_and_recovers_reclaim() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (victim, vdb, vrole) = engine
      .seed(
        "reclaim_victim",
        "vdb",
        "v_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (keeper, kdb, krole) = engine
      .seed(
        "reclaim_keeper",
        "kdb",
        "k_admin",
        TimeoutCeiling::default(),
      )
      .await?;

    let mut victim_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(victim.clone(), vdb.clone(), vrole)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let abort = AbortSource::new();
    victim_sess
      .execute_simple(
        "CREATE TABLE t (id int8 PRIMARY KEY); INSERT INTO t VALUES (1);",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|diag| diag.message.to_string())?;

    let destroy = PgTenantDestroy::new(&engine);
    let victim_tid = TenantId::new(victim.tenant_id).ok_or("zero tenant")?;
    let keeper_tid = TenantId::new(keeper.tenant_id).ok_or("zero tenant")?;
    // Active local session must prevent phase-1 prepare until dropped.
    assert!(
      destroy
        .prepare_tenant_destroy(victim_tid, None)
        .await
        .is_err()
    );

    drop(victim_sess);
    let prepared = destroy.prepare_tenant_destroy(victim_tid, None).await?;
    assert_eq!(prepared, 1);
    destroy
      .finish_tenant_destroy(victim_tid, prepared, None)
      .await?;
    // Second phase-2 call and explicit recovery must remain idempotent.
    destroy
      .finish_tenant_destroy(victim_tid, prepared, None)
      .await?;
    engine
      .recover_org_destroy(OrgId::new(victim.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;

    assert!(
      engine
        .probe()
        .kv
        .get_database(
          OrgId::new(victim.tenant_id),
          vdb.db_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none(),
      "victim database must be removed after commit_tenant_destroy"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(
          OrgId::new(keeper.tenant_id),
          kdb.db_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_some(),
      "sibling tenant database must remain intact"
    );
    let mut keeper_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(keeper, kdb, krole)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    keeper_sess
      .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| diag.message.to_string())?;
    let _ = keeper_tid;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn suspended_tenant_rejects_login_with_55000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, _db, _role) = engine
      .seed("susp_org", "main_db", "alice", TimeoutCeiling::default())
      .await?;
    let tenant_id = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    engine
      .tenant_plane()
      .set_suspended(TenantId::ROOT, tenant_id, true)
      .await?;
    engine.apply_invalidation(RuntimeInvalidation::from(CatalogInvalidation::org(
      org.tenant_id,
    )));

    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("susp_org"));
    let abort = AbortSource::new();
    let err = auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "alice",
          database_name: "main_db",
          tenant_hint: Some("susp_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("susp_org"),
        },
        None,
        &abort.token(),
      )
      .await
      .expect_err("suspended tenant must deny login");
    assert!(matches!(err, Error::GateBlocked));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
