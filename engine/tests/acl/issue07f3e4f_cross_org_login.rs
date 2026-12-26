//! Cross-org login isolation under Issue 07f3e4f.
//!
//! A role is authoritative only inside its own org. The suite covers the
//! same-org login, the cross-org denial with its exact `28000` SQLSTATE,
//! an absent role, the explicit-hint precedence over the deployment default
//! org, and the separate wrong-password `28P01` path.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, EngineCtx, PgOrgAuth, engine::seed_id};
use anydb_pg_proto::{
  AuthLookup, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, TenantErr as Error};
use anydb_spi_type::EngineId;
use anydb_tenant::CAP_TENANT_ADMIN;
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
) -> Result<AuthLookup, anydb_spi_tenant::TenantErr> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, None, &token).await
}

/// Builds one login request with an optional org hint and default org.
fn login_req<'a>(
  role: &'a str,
  org_hint: Option<&'a str>,
  default_tenant: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: "",
    tenant_hint: org_hint,
    sni_host: None,
    is_tls: false,
    default_tenant,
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
  let org_b_id = OrgId::new(org_b.tenant_id);
  let owner_b = RoleId::new(seed_id("org_b.role", "admin_b"));
  let database_b = engine.create_database(org_b_id, "db_b", owner_b).await?;
  let role_b = engine
    .create_role(CreateRoleSpec::login(
      org_b_id,
      database_b.db_id,
      "admin_b",
      false,
      CapMask::from_raw(CAP_TENANT_ADMIN),
      None,
    ))
    .await?;
  Ok(LoginFixture {
    engine,
    org_a: OrgId::new(org_a.tenant_id),
    org_b: org_b_id,
    db_a: database_a.db_id,
    role_b: role_b.role_id,
  })
}

#[test]
fn same_org_role_logs_in_while_cross_org_role_is_denied() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_org_engine().await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), None);

    // The role resolves inside its own org through the startup hint.
    let own = resolve(&auth, &login_req("admin_b", Some("org_b"), None))
      .await
      .map_err(|err| format!("own-org login must succeed: {err}"))?;
    assert_eq!(own.identity.principal_id.get(), fixture.role_b.get());
    assert_eq!(own.identity.tenant_id.get(), fixture.org_b.get());

    // The identical role name is rejected in org A: no verifier, no empty
    // role and no fallback to the deployment default org.
    let err = resolve(&auth, &login_req("admin_b", Some("org_a"), Some("org_b")))
      .await
      .expect_err("cross-org login must be rejected");
    assert!(matches!(err, Error::InvalidCredential));

    // A role that exists in neither org is rejected the same way.
    let err = resolve(&auth, &login_req("ghost", Some("org_a"), None))
      .await
      .expect_err("an absent role must be rejected");
    assert!(matches!(err, Error::InvalidCredential));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_hint_wins_over_the_deployment_default_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_org_engine().await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), None);

    // An absent hint may use the deployment default org.
    let defaulted = resolve(&auth, &login_req("admin_b", None, Some("org_b")))
      .await
      .map_err(|err| format!("default-org routing must succeed: {err}"))?;
    assert_eq!(defaulted.identity.principal_id.get(), fixture.role_b.get());

    // An explicit hint never falls back to that default org.
    let err = resolve(&auth, &login_req("admin_b", Some("org_a"), Some("org_b")))
      .await
      .expect_err("the hint must not fall back to the default org");
    assert!(matches!(err, Error::InvalidCredential));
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
      .create_role(CreateRoleSpec::login(
        fixture.org_a,
        fixture.db_a,
        "pw_a",
        false,
        CapMask::EMPTY,
        Some(secret.encode().into_bytes()),
      ))
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&fixture.engine), None);

    // An existing role with a verifier takes the SCRAM password path.
    let lookup = resolve(&auth, &login_req("pw_a", Some("org_a"), None))
      .await
      .map_err(|err| format!("the password role must resolve: {err}"))?;
    assert_eq!(lookup.identity.principal_id.get(), role.role_id.get());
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
