//! Regression coverage for the precise session-open SQLSTATE mapping of
//! Issue 07f3e3: missing databases, disabled logins and closed databases must
//! never collapse into an administrative shutdown.

use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId as AnydbBaseDatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, EngineId};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), String>;

async fn exec(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

const ORG: &str = "rev07f3e3_state";

async fn login(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: db,
    tenant_hint: Some(ORG),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(ORG),
  };
  auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn build() -> Result<(Rc<EngineCtx<ScopedMemKvStore>>, PgOrgAuth<ScopedMemKvStore>), String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
  engine
    .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|err| err.to_string())?;
  Ok((engine, auth))
}

#[test]
fn validate_session_access_reports_exact_sqlstate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (engine, auth) = build().await?;
    let admin_id = login(&auth, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    exec(
      &mut admin,
      r#"
      CREATE ROLE gate_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO gate_u;
      "#,
    )
    .await?;
    let gate_id = login(&auth, "gate_u", "main_db").await?;
    engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;

    let mut missing = gate_id.clone();
    missing.db_id = AnydbSpiTypeDatabaseId::new(9_999);
    let diag = engine
      .validate_session_access(&missing, false, TimeoutBudget::empty())
      .await
      .expect_err("a missing database must be rejected");
    assert_eq!(diag.sqlstate, "3D000");

    // An expired budget faults the first catalog read. The KV timeout class
    // must pass through instead of collapsing into an internal error.
    engine.mark_db_stale(
      OrgId::new(gate_id.tenant_id.get()),
      AnydbBaseDatabaseId::new(gate_id.db_id.get()),
      0,
      None,
    );
    let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
    let diag = engine
      .validate_session_access(&gate_id, false, expired)
      .await
      .expect_err("an expired budget must surface the KV timeout");
    assert_eq!(diag.sqlstate, "57014");

    exec(&mut admin, "ALTER ROLE gate_u NOLOGIN").await?;
    let diag = engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a disabled login must be rejected");
    assert_eq!(diag.sqlstate, "28000");

    exec(&mut admin, "ALTER ROLE gate_u LOGIN").await?;
    exec(
      &mut admin,
      "ALTER DATABASE main_db ALLOW_CONNECTIONS = false",
    )
    .await?;
    let diag = engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a database refusing connections must be rejected");
    assert_eq!(diag.sqlstate, "55000");
    Ok::<(), String>(())
  })
}

#[test]
fn startup_role_missing_and_database_scope_report_exact_sqlstate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (engine, auth) = build().await?;
    let admin_id = login(&auth, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    exec(
      &mut admin,
      r#"
      CREATE DATABASE db_a;
      CREATE DATABASE db_b;
      CREATE ROLE gone_r NOLOGIN;
      CREATE ROLE scope_r NOLOGIN;
      CREATE ROLE miss_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE scope_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      ALTER DATABASE db_b OWNER TO scope_u;
      GRANT CONNECT ON DATABASE main_db TO miss_u;
      GRANT CONNECT ON DATABASE db_a TO scope_r, scope_u;
      GRANT gone_r TO miss_u;
      GRANT scope_r TO scope_u;
      ALTER ROLE miss_u SET role = gone_r;
      ALTER ROLE scope_u SET role = scope_r;
      "#,
    )
    .await?;

    let db_a_id = engine
      .probe()
      .dir
      .borrow()
      .database(OrgId::new(admin_id.tenant_id.get()), "db_a")
      .ok_or("db_a missing")?;
    let mut scoped_role = engine
      .get_role_by_name(
        OrgId::new(admin_id.tenant_id.get()),
        "scope_r",
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?
      .ok_or("scope_r missing")?;
    scoped_role.allowed_db_id = Some(db_a_id);
    engine
      .alter_role_budget(&scoped_role, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;

    // Capture both identities while every referenced role still exists.
    let miss_id = login(&auth, "miss_u", "main_db").await?;
    let session_a = login(&auth, "scope_u", "db_a").await?;
    exec(&mut admin, "DROP ROLE gone_r").await?;
    let diag = engine
      .validate_session_access(&miss_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a missing startup role must be rejected");
    assert_eq!(diag.sqlstate, "42704");

    // The configured startup role is bound to `db_a`; opening `db_b` must
    // report the database-scope conflict instead of silently staying on the
    // login role.
    let db_b_id = engine
      .probe()
      .dir
      .borrow()
      .database(OrgId::new(miss_id.tenant_id.get()), "db_b")
      .ok_or("db_b missing")?;
    let mut in_b = session_a;
    in_b.db_id = AnydbSpiTypeDatabaseId::new(db_b_id.get());
    let diag = engine
      .validate_session_access(&in_b, false, TimeoutBudget::empty())
      .await
      .expect_err("a database-scoped startup role must be rejected");
    assert_eq!(diag.sqlstate, "22023");
    Ok::<(), String>(())
  })
}
