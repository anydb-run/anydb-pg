//! Frozen account rejection on the PostgreSQL login authentication path.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth};
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, Error as TenantErr};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockEngine = Rc<EngineCtx<ScopedMemKvStore>>;
type BoxError = Box<dyn error::Error>;

fn engine() -> Result<MockEngine, BoxError> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default();
  let keyspace = cluster.register_keyspace(&cfg.keyspace)?;
  Ok(Rc::new(EngineCtx::from_backend_with_keyspace(
    cluster.scoped(keyspace.clone()),
    keyspace,
    &cfg,
  )?))
}

async fn set_frozen(
  engine: &EngineCtx<ScopedMemKvStore>,
  tenant: u64,
  principal: u64,
  frozen: bool,
) -> Result<(), BoxError> {
  let tid = TenantId::new(tenant).ok_or("zero tenant")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      PrincipalRow::TABLE,
    )
    .await?;
  let key = PrincipalRowKey {
    tenant_id: tenant,
    principal_id: principal,
  };
  let mut row = PrincipalRow::get(&txn, &key)
    .await?
    .ok_or("principal missing")?;
  row.frozen = frozen;
  PrincipalRow::put(&mut txn, &row).await?;
  txn.commit().await?;
  engine.invalidate_org_cache(OrgId::new(tenant));
  Ok(())
}

#[test]
fn frozen_account_is_rejected_by_pg_login_and_restored_after_unfreeze() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (org, db, role) = engine
      .seed(
        "freeze_org",
        "freeze_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("freeze_org"));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: db.name.as_str(),
      tenant_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    // Baseline login resolves.
    let baseline = auth.resolve_auth(&req, None, &token).await?;
    assert_eq!(baseline.identity.principal_name.as_str(), "alice");
    assert_eq!(baseline.identity.db_name.as_str(), db.name.as_str());

    set_frozen(&engine, org.tenant_id, role.role_id.get(), true).await?;
    let err = auth
      .resolve_auth(&req, None, &token)
      .await
      .expect_err("frozen account must be rejected during authentication");
    assert!(
      matches!(err, TenantErr::InvalidCredential),
      "unexpected frozen login error: {err:?}"
    );

    set_frozen(&engine, org.tenant_id, role.role_id.get(), false).await?;
    let restored = auth.resolve_auth(&req, None, &token).await?;
    assert_eq!(restored.identity.principal_name.as_str(), "alice");
    assert_eq!(restored.identity.db_name.as_str(), db.name.as_str());
    Ok(())
  }))
}
