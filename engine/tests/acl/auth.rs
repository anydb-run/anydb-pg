//! Org-plane login routing and durable connection admission.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EngineCtx, PgOrgAuth};
use anydb_pg_proto::AuthLookup;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn lookup(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  req: &EngineLoginReq<'_>,
) -> Result<AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, TimeoutBudget::empty(), &token).await
}

fn login_req<'a>(
  role: &'a str,
  database: &'a str,
  hint: Option<&'a str>,
  sni: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: database,
    org_hint: hint,
    sni_host: sni,
    is_tls: sni.is_some(),
    default_org: Some("acme"),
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
  capped.max_conn = max_conn;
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
    assert_eq!(default.identity.org_name.as_str(), "acme");
    assert_eq!(default.identity.role_name.as_str(), "alice");
    assert_eq!(default.identity.org_ceiling.statement_ms, 0);
    assert_eq!(default.identity.db_name.as_str(), "acme_db");

    let hint = lookup(&auth, &login_req("alice", "acme_db", Some("acme"), None)).await?;
    assert_eq!(hint.identity.org_name.as_str(), "acme");

    let compound = lookup(&auth, &login_req("alice@acme", "acme_db", None, None)).await?;
    assert_eq!(compound.identity.role_name.as_str(), "alice");

    let sni = lookup(
      &auth,
      &login_req("alice", "acme_db", None, Some("acme.example.com")),
    )
    .await?;
    assert_eq!(sni.identity.org_name.as_str(), "acme");
    let resolved = login_req("alice", "acme_db", None, Some("acme.example.com")).resolve();
    assert_eq!(resolved.org_name, Some("acme"));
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
    assert_eq!(err.sqlstate(), "28000");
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
    let group = anydb_org::OrgRole {
      user_id: None,
      role_id: RoleId::new(77),
      org_id: org.org_id,
      engine: EngineKind::Pg,
      pg_oid: 9001,
      name: "grp".into(),
      credential: AuthCredential::None,
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(database.db_id),
      can_login: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    engine.register_role(&group).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("acme"))?;
    let err = lookup(&auth, &login_req("grp", "acme_db", None, None))
      .await
      .expect_err("a group role cannot log in");
    assert_eq!(err.sqlstate(), "28000");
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
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await
      .expect("first slot");
    let err = auth
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the second slot exceeds the cap");
    assert!(matches!(err, BaseError::LimitExceeded(_)));
    auth.release_conn_lease(first).await.expect("release");
    assert!(
      auth
        .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );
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
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &abort.token())
      .await
      .expect_err("a zero role cap rejects the login");
    assert!(matches!(err, BaseError::LimitExceeded(_)));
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
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &abort.token())
      .await
      .expect_err("an aborted acquire must fail");
    assert!(matches!(err, BaseError::Canceled));

    let live_abort = AbortSource::new();
    let lease = auth
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &live_abort.token())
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
    let budget = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
    let err = auth
      .acquire_conn_lease(&info, budget, &abort.token())
      .await
      .expect_err("an expired acquire must fail");
    assert!(matches!(err, BaseError::Timeout(_)));

    let live_abort = AbortSource::new();
    let lease = auth
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &live_abort.token())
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
    // This test asserts that a released quota slice is immediately available.
    auth_a.plane().set_disconnect_grace_ms(0);
    auth_b.plane().set_disconnect_grace_ms(0);
    let req = login_req("alice", "acme_db", None, None);
    let info_a = lookup(&auth_a, &req).await?;
    let info_b = lookup(&auth_b, &req).await?;
    let abort = AbortSource::new();
    let token = abort.token();

    let slot_a = auth_a
      .acquire_conn_lease(&info_a, TimeoutBudget::empty(), &token)
      .await
      .expect("the first core takes the only slot");
    let err = auth_b
      .acquire_conn_lease(&info_b, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the durable slice must reject the second core");
    assert!(matches!(err, BaseError::LimitExceeded(_)));

    auth_a.release_conn_lease(slot_a).await.expect("release");
    let slot_b = auth_b
      .acquire_conn_lease(&info_b, TimeoutBudget::empty(), &token)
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
    let before = engine.db_loaded(org.org_id, database.db_id);
    let resolved = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(resolved.identity.db_id, database.db_id);
    assert_eq!(
      engine.db_loaded(org.org_id, database.db_id),
      before,
      "resolving a login must not load the database scope"
    );
    // The access check that runs after SCRAM performs the deferred load.
    engine
      .validate_session_access(&resolved.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert!(
      engine.db_loaded(org.org_id, database.db_id),
      "session validation must publish the database scope"
    );
    // A second login of the same org resolves from the resident snapshot
    // and leaves the loaded scope untouched.
    let again = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(again.identity.db_id, database.db_id);
    assert!(engine.db_loaded(org.org_id, database.db_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
