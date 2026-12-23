//! Org-plane login routing and durable connection admission.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth, PgRoleRecord};
use anydb_pg_proto::AuthLookup;
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, Error};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn lookup(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  req: &EngineLoginReq<'_>,
) -> Result<AuthLookup, anydb_spi_tenant::Error> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, None, &token).await
}

fn login_req<'a>(
  role: &'a str,
  database: &'a str,
  hint: Option<&'a str>,
  sni: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: database,
    tenant_hint: hint,
    sni_host: sni,
    is_tls: sni.is_some(),
    default_tenant: Some("acme"),
  }
}

/// Builds one mock engine with the `acme` org capped at `max_conn`.
async fn capped_engine(
  max_conn: u32,
) -> Result<Rc<EngineCtx<ScopedMemKvStore>>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, ..) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut capped = org;
  capped.resource_limit = max_conn;
  engine.update_org(&capped).await?;
  Ok(engine)
}

#[test]
fn login_route_selects_the_expected_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;

    let default = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(default.identity.tenant_name.as_ref(), "acme");
    assert_eq!(default.identity.principal_name.as_ref(), "alice");
    assert_eq!(default.identity.timeout_ceiling_ms, 0);
    assert_eq!(default.identity.db_name.as_ref(), "acme_db");

    let hint = lookup(&auth, &login_req("alice", "acme_db", Some("acme"), None)).await?;
    assert_eq!(hint.identity.tenant_name.as_ref(), "acme");

    let compound = lookup(&auth, &login_req("alice@acme", "acme_db", None, None)).await?;
    assert_eq!(compound.identity.principal_name.as_ref(), "alice");

    let sni = lookup(
      &auth,
      &login_req("alice", "acme_db", None, Some("acme.example.com")),
    )
    .await?;
    assert_eq!(sni.identity.tenant_name.as_ref(), "acme");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unknown_org_is_rejected_with_28000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;
    let err = lookup(&auth, &login_req("alice", "acme_db", Some("ghost"), None))
      .await
      .expect_err("unknown org must fail");
    assert!(matches!(err, Error::InvalidCredential));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_login_role_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let group = PgRoleRecord {
      role_id: RoleId::new(77),
      org_id: OrgId::new(org.tenant_id),
      pg_oid: 9001,
      name: "grp".into(),
      superuser: false,
      cap_mask: CapMask::EMPTY,
      allowed_db_id: Some(database.db_id),
      can_login: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
      disabled: false,
      frozen: false,
      scram_verifier: None,
      created_ms: 0,
      updated_ms: 0,
    };
    engine.register_role(&group).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let err = lookup(&auth, &login_req("grp", "acme_db", None, None))
      .await
      .expect_err("a group role cannot log in");
    assert!(matches!(err, Error::InvalidCredential));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn connection_slot_respects_the_org_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = capped_engine(1).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let info = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let first = auth
      .acquire_conn_lease(&info, None, &token)
      .await
      .expect("first slot");
    let err = auth
      .acquire_conn_lease(&info, None, &token)
      .await
      .expect_err("the second slot exceeds the cap");
    assert!(matches!(err, Error::QuotaExceeded));
    auth.release_conn_lease(first).await.expect("release");
    assert!(auth.acquire_conn_lease(&info, None, &token).await.is_ok());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn zero_role_conn_limit_denies_every_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (_org, _database, mut role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    role.conn_limit = 0;
    engine.alter_role(&role).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let info = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(
      info.role_cap,
      Some(0),
      "rolconnlimit = 0 must stay a denial, not become unlimited"
    );
    let abort = AbortSource::new();
    let err = auth
      .acquire_conn_lease(&info, None, &abort.token())
      .await
      .expect_err("a zero role cap rejects the login");
    assert!(matches!(err, Error::QuotaExceeded));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_acquire_does_not_leak_a_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = capped_engine(1).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let info = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    let abort = AbortSource::new();
    abort.abort();
    let err = auth
      .acquire_conn_lease(&info, None, &abort.token())
      .await
      .expect_err("an aborted acquire must fail");
    assert!(matches!(err, Error::Cancelled));

    let live_abort = AbortSource::new();
    let lease = auth
      .acquire_conn_lease(&info, None, &live_abort.token())
      .await
      .expect("the cancelled acquire must not consume the only slot");
    auth.release_conn_lease(lease).await.expect("release");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn timed_out_acquire_does_not_leak_a_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = capped_engine(1).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let info = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    let abort = AbortSource::new();
    let _ = (Instant::now(), Duration::from_millis(1));
    let deadline = Some(DeadlineMs::new(anydb_base::now_ms().saturating_sub(1)));
    let err = auth
      .acquire_conn_lease(&info, deadline, &abort.token())
      .await
      .expect_err("an expired acquire must fail");
    assert!(matches!(err, Error::Timeout));

    let live_abort = AbortSource::new();
    let lease = auth
      .acquire_conn_lease(&info, None, &live_abort.token())
      .await
      .expect("the timed out acquire must not consume the only slot");
    auth.release_conn_lease(lease).await.expect("release");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn distributed_lease_coordinates_the_connection_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = capped_engine(1).await?;
    let auth_a = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let auth_b = PgOrgAuth::new(Rc::clone(&engine), 1, Some("acme"))?;
    let req = login_req("alice", "acme_db", None, None);
    let info_a = lookup(&auth_a, &req).await?;
    let info_b = lookup(&auth_b, &req).await?;
    let abort = AbortSource::new();
    let token = abort.token();

    let slot_a = auth_a
      .acquire_conn_lease(&info_a, None, &token)
      .await
      .expect("the first core takes the only slot");
    let err = auth_b
      .acquire_conn_lease(&info_b, None, &token)
      .await
      .expect_err("the durable slice must reject the second core");
    assert!(matches!(err, Error::QuotaExceeded));

    auth_a.release_conn_lease(slot_a).await.expect("release");
    let slot_b = auth_b
      .acquire_conn_lease(&info_b, None, &token)
      .await
      .expect("the released durable slice admits the second core");
    auth_b.release_conn_lease(slot_b).await.expect("release");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resolve_auth_defers_the_database_scope_load() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, ..) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;
    let before = engine.db_loaded(OrgId::new(org.tenant_id), database.db_id);
    let resolved = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(resolved.identity.db_id.get(), database.db_id.get());
    assert_eq!(
      engine.db_loaded(OrgId::new(org.tenant_id), database.db_id),
      before,
      "resolving a login must not load the database scope"
    );
    // The access check that runs after SCRAM performs the deferred load.
    engine
      .validate_session_access(&resolved.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert!(
      engine.db_loaded(OrgId::new(org.tenant_id), database.db_id),
      "session validation must publish the database scope"
    );
    // A second login of the same org resolves from the resident snapshot
    // and leaves the loaded scope untouched.
    let again = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(again.identity.db_id.get(), database.db_id.get());
    assert!(engine.db_loaded(OrgId::new(org.tenant_id), database.db_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
