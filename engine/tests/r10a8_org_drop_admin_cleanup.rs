//! `DROP ORG` reclaims organization-scoped admin control-plane tables.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_admin_core::{AdminIdentity, FrozenAdminSpi as _};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("sys"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

#[test]
fn drop_org_clears_frozen_admin_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (admin_org, admin_db, admin_role) = engine
      .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
      .await?;
    let (victim, _victim_db, _victim_role) = engine
      .seed(
        "org_victim",
        "victim_db",
        "victim",
        TimeoutCeiling::default(),
      )
      .await?;
    let plane = engine.admin_plane();
    let plat = platform_identity(admin_org.org_id);
    assert!(
      plane
        .freeze_account(&plat, "victim_login", victim.org_id, budget())
        .await?
    );

    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(admin_org, admin_db, admin_role).identity,
    );
    session
      .execute_simple(
        "DROP ORG org_victim;",
        budget(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;

    assert_eq!(
      plane
        .get_frozen_org(&plat, "victim_login", victim.org_id, budget())
        .await?,
      None
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
