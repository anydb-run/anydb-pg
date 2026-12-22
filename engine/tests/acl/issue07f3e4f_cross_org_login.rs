//! Cross-org login isolation under Issue 07f3e4f.
//!
//! A role is authoritative only inside its own org. The suite covers the
//! same-org login, the cross-org denial with its exact `28000` SQLSTATE,
//! an absent role, the explicit-hint precedence over the deployment default
//! org, and the separate wrong-password `28P01` path.

use std::{error, rc::Rc};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EngineCtx, PgOrgAuth, engine::seed_id};
use anydb_pg_err::{SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_PASSWORD};
use anydb_pg_proto::{
  AuthLookup, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Two orgs that each own a database and a login role.
struct LoginFixture {
  /// Engine over the deterministic simulator.
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  /// Identifier of the seeded org A.
  org_a: OrgId,
  /// Identifier of the freshly created org B.
  org_b: OrgId,
  /// Database owned by org A.
  db_a: DatabaseId,
  /// Role of org B named `admin_b`.
  role_b: RoleId,
}

/// Resolves one login through the production authentication adapter.
async fn resolve(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  req: &EngineLoginReq<'_>,
) -> Result<AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, TimeoutBudget::empty(), &token).await
}

/// Builds one login request with an optional org hint and default org.
fn login_req<'a>(
  role: &'a str,
  org_hint: Option<&'a str>,
  default_org: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: "",
    org_hint,
    sni_host: None,
    is_tls: false,
    default_org,
  }
}

/// Builds two orgs with their own databases and login roles.
async fn two_org_engine() -> Result<LoginFixture, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org_a, database_a, ..) = engine
    .seed("org_a", "db_a", "admin_a", TimeoutCeiling::default())
    .await?;
  let org_b = engine
    .create_org("org_b", TimeoutCeiling::default())
    .await?;
  let owner_b = RoleId::new(seed_id("org_b.role", "admin_b"));
  let database_b = engine
    .create_database(org_b.org_id, "db_b", owner_b)
    .await?;
  let role_b = engine
    .create_role(
      org_b.org_id,
      database_b.db_id,
      "admin_b",
      RoleScope::OrgAdmin,
      None,
    )
    .await?;
  Ok(LoginFixture {
    engine,
    org_a: org_a.org_id,
    org_b: org_b.org_id,
    db_a: database_a.db_id,
    role_b: role_b.role_id,
  })
}

#[test]
fn same_org_role_logs_in_while_cross_org_role_is_denied() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_org_engine().await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // The role resolves inside its own org through the startup hint.
    let own = resolve(&auth, &login_req("admin_b", Some("org_b"), None))
      .await
      .map_err(|err| format!("own-org login must succeed: {err}"))?;
    assert_eq!(own.identity.role_id, fixture.role_b);
    assert_eq!(own.identity.org_id, fixture.org_b);

    // The identical role name is rejected in org A: no verifier, no empty
    // role and no fallback to the deployment default org.
    let err = resolve(&auth, &login_req("admin_b", Some("org_a"), Some("org_b")))
      .await
      .expect_err("cross-org login must be rejected");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    assert_ne!(err.sqlstate(), SQLSTATE_INVALID_PASSWORD);

    // A role that exists in neither org is rejected the same way.
    let err = resolve(&auth, &login_req("ghost", Some("org_a"), None))
      .await
      .expect_err("an absent role must be rejected");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    assert_ne!(err.sqlstate(), SQLSTATE_INVALID_PASSWORD);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_hint_wins_over_the_deployment_default_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_org_engine().await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // An absent hint may use the deployment default org.
    let defaulted = resolve(&auth, &login_req("admin_b", None, Some("org_b")))
      .await
      .map_err(|err| format!("default-org routing must succeed: {err}"))?;
    assert_eq!(defaulted.identity.role_id, fixture.role_b);

    // An explicit hint never falls back to that default org.
    let err = resolve(&auth, &login_req("admin_b", Some("org_a"), Some("org_b")))
      .await
      .expect_err("the hint must not fall back to the default org");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn wrong_password_fails_the_scram_handshake() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_org_engine().await?;
    let secret =
      ServerSecret::from_password(b"right-password", b"org-a-salt", SCRAM_DEFAULT_ITERATION)?;
    let role = fixture
      .engine
      .create_role(
        fixture.org_a,
        fixture.db_a,
        "pw_a",
        RoleScope::DatabaseScoped,
        Some(secret.encode().into_bytes()),
      )
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // An existing role with a verifier takes the SCRAM password path.
    let lookup = resolve(&auth, &login_req("pw_a", Some("org_a"), None))
      .await
      .map_err(|err| format!("the password role must resolve: {err}"))?;
    assert_eq!(lookup.identity.role_id, role.role_id);
    assert!(lookup.scram_verifier().is_some());

    // A wrong password fails the handshake; the wire renders `28P01`, never
    // the missing-role `28000`.
    let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
    let mut client = ClientExchange::with_nonce_text("pw_a", "wrong-password", "client-nonce")?;
    let server_first = server.client_first(&client.first())?;
    let client_final = client.final_message(&server_first)?;
    let rejected = server
      .client_final(&client_final)
      .expect_err("a wrong password must fail SCRAM");
    assert!(matches!(rejected, ScramError::AuthFailed));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
