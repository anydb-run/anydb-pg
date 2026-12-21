//! Frozen account rejection on the PostgreSQL login authentication path.

use std::{error, rc::Rc};

use anydb_admin_core::{AdminIdentity, FrozenAdminSpi};
use anydb_base::{EngineKind, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EngineCtx, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockEngine = Rc<EngineCtx<MockTiKvClient>>;
type BoxError = Box<dyn error::Error>;

fn platform_identity(org_id: anydb_base::OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("anydb"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

fn engine() -> Result<MockEngine, BoxError> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = anydb_base::KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = anydb_kv::KeyspaceCodec::new(id, &codec.name);
  Ok(Rc::new(EngineCtx::from_backend(
    MockTiKvClient::new(cluster, keyspace),
    &cfg,
  )?))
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
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("freeze_org"))?;
    let plane = engine.admin_plane();
    let plat = platform_identity(org.org_id);
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "alice",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    // Baseline login resolves.
    assert!(
      auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );

    assert!(
      plane
        .freeze_account(
          &plat,
          role.name.as_str(),
          org.org_id,
          TimeoutBudget::empty()
        )
        .await?
    );
    assert!(
      auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await
        .is_err(),
      "frozen account must be rejected during authentication"
    );

    assert!(
      plane
        .unfreeze_account(
          &plat,
          role.name.as_str(),
          org.org_id,
          TimeoutBudget::empty()
        )
        .await?
    );
    assert!(
      auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await
        .is_ok(),
      "unfrozen account must log in again"
    );
    Ok(())
  }))
}
