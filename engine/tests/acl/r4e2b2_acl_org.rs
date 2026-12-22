//! Organization teardown, role grants, row security and enum changes through SQL.

use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use auth::login as login_role;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

use crate::{auth, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn login_id(
  auth: &PgOrgAuth<ScopedMemKvStore>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<anydb_engine_spi::SessionIdentity, Box<dyn error::Error>> {
  login_role(auth, org, role, db)
    .await
    .map_err(|err| format!("login failed: {err}").into())
}

#[test]
fn drop_org_removes_databases_and_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (admin_org, admin_db, admin_role) = engine
      .seed("org_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed("org_victim", "victim_db", "victim", Default::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(admin_org, admin_db, admin_role).identity,
    );
    session
      .execute_simple(
        "DROP ORG org_victim;",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    let store = engine.org_store()?;
    assert!(
      store
        .get_org(victim.org_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP ORG must delete the org metadata row"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP ORG must delete every database of the org"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn run_ok(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(diag)
}

async fn run_err(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected error for: {sql}")),
    Err(err) => Ok(err.sqlstate.to_owned()),
  }
}

async fn query_col0_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, String> {
  let abort = AbortSource::new();
  let mut out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .into_iter()
      .map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_ref())
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
          .unwrap_or_default()
      })
      .collect(),
  )
}

#[test]
fn r4e1b_handoff_no_force_rls_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, super_role) = engine
      .seed(
        "t_rls_noforce",
        "main_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let owner_role = engine
      .create_role(
        org.org_id,
        db.db_id,
        "tbl_owner",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db.clone(), super_role).identity,
    );
    run_ok(
      &mut admin,
      "GRANT CONNECT, CREATE ON DATABASE main_db TO tbl_owner;
       GRANT USAGE, CREATE ON SCHEMA public TO tbl_owner;",
    )
    .await?;
    let mut owner = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, db, owner_role).identity,
    );
    run_ok(
      &mut owner,
      "CREATE TABLE rls_doc (id int8 PRIMARY KEY, tag text);
       INSERT INTO rls_doc VALUES (1, 'keep'), (2, 'hide');
       ALTER TABLE rls_doc ENABLE ROW LEVEL SECURITY;
       CREATE POLICY p_keep ON rls_doc FOR SELECT USING (tag = 'keep');
       ALTER TABLE rls_doc FORCE ROW LEVEL SECURITY;",
    )
    .await?;
    assert_eq!(
      query_col0_li(&mut owner, "SELECT id FROM rls_doc ORDER BY id").await?,
      vec!["1"]
    );
    run_ok(
      &mut owner,
      "ALTER TABLE rls_doc NO FORCE ROW LEVEL SECURITY;",
    )
    .await?;
    assert_eq!(
      query_col0_li(&mut owner, "SELECT id FROM rls_doc ORDER BY id").await?,
      vec!["1", "2"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r4e1b_handoff_alter_type_anchor_direction_and_rename_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, super_role) = engine
      .seed(
        "t_enum_ast",
        "main_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, db, super_role).identity,
    );
    run_ok(
      &mut sess,
      "CREATE TYPE stage AS ENUM ('a', 'c', 'e');
       ALTER TYPE stage ADD VALUE 'b' BEFORE 'c';
       ALTER TYPE stage ADD VALUE 'd' AFTER 'c';
       ALTER TYPE stage ADD VALUE IF NOT EXISTS 'b' BEFORE 'c';
       ALTER TYPE stage RENAME VALUE 'b' TO 'b2';",
    )
    .await?;
    let label_li = query_col0_li(
      &mut sess,
      "SELECT e.enumlabel
       FROM pg_enum e
       JOIN pg_type t ON t.oid = e.enumtypid
       WHERE t.typname = 'stage'
       ORDER BY e.enumsortorder",
    )
    .await?;
    assert_eq!(label_li, vec!["a", "b2", "c", "d", "e"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r4e1b_handoff_grant_distinguishes_role_vs_privilege_keyword_and_ast_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (_org, _db, _) = engine
      .seed("t_kw_grant", "main_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("t_kw_grant"))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_role(&auth, "t_kw_grant", "admin", "main_db").await?,
    );
    run_ok(
      &mut admin,
      r#"
      CREATE ROLE "select" LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT ON DATABASE main_db TO bob;
      CREATE TABLE kw_t (id int8 PRIMARY KEY);
      INSERT INTO kw_t VALUES (1);
      GRANT "select" TO bob;
      "#,
    )
    .await?;
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_role(&auth, "t_kw_grant", "bob", "main_db").await?,
    );
    // Role membership grant (`object == None`) must not leak table SELECT privilege.
    assert_eq!(run_err(&mut bob, "SELECT id FROM kw_t;").await?, "42501");
    // Now grant table SELECT privilege (`object == Some(Table)`) to the `"select"` role.
    run_ok(&mut admin, r#"GRANT SELECT ON TABLE kw_t TO "select";"#).await?;
    assert_eq!(
      query_col0_li(&mut bob, "SELECT id FROM kw_t;").await?,
      vec!["1"]
    );
    // AST edge cases: literal keyword-named columns and `NO CYCLE` sequences.
    run_ok(
      &mut admin,
      r#"
      CREATE SEQUENCE my_cycle_seq NO CYCLE NO MINVALUE;
      ALTER TABLE kw_t ADD COLUMN if_not_exists int4 DEFAULT 7;
      ALTER TABLE kw_t ALTER COLUMN if_not_exists SET DATA TYPE int8;
      "#,
    )
    .await?;
    // Changing a column with a typed missing_val to a different storage encoding requires rewrite.
    assert_eq!(
      run_err(
        &mut admin,
        "ALTER TABLE kw_t ALTER COLUMN if_not_exists SET DATA TYPE varchar(16);"
      )
      .await?,
      "0A000"
    );
    // `DROP COLUMN if_exists` (no `IF EXISTS` clause) must still raise 42703!
    assert_eq!(
      run_err(&mut admin, "ALTER TABLE kw_t DROP COLUMN if_exists;").await?,
      "42703"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_schema_and_object_acl_enforced_from_first_connection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_acl";
    let (..) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE plain LOGIN PASSWORD 'p' NOSUPERUSER;
       GRANT CONNECT ON DATABASE main_db TO plain;",
    )
    .await?;
    let mut plain = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "plain", "main_db").await?,
    );
    assert_eq!(
      run_err(&mut plain, "CREATE SCHEMA s_denied;").await?,
      "42501"
    );
    run_ok(&mut admin, "GRANT CREATE ON DATABASE main_db TO plain;").await?;
    run_ok(&mut plain, "CREATE SCHEMA s_allowed;").await?;
    run_ok(&mut admin, "REVOKE CREATE ON DATABASE main_db FROM plain;").await?;
    assert_eq!(
      run_err(&mut plain, "CREATE SCHEMA s_revoked;").await?,
      "42501"
    );
    run_ok(
      &mut admin,
      "CREATE DATABASE fresh_db;
       GRANT CONNECT ON DATABASE fresh_db TO plain;",
    )
    .await?;
    let mut plain_fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "plain", "fresh_db").await?,
    );
    assert_eq!(
      run_err(&mut plain_fresh, "CREATE SCHEMA fresh_denied;").await?,
      "42501"
    );
    run_ok(&mut admin, "GRANT CREATE ON DATABASE fresh_db TO plain;").await?;
    run_ok(&mut plain_fresh, "CREATE SCHEMA fresh_allowed;").await?;

    run_ok(
      &mut admin,
      "CREATE SCHEMA app;
       CREATE TABLE app.t (id int8 PRIMARY KEY, v text);
       INSERT INTO app.t VALUES (1, 'x');
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;
       GRANT CONNECT ON DATABASE main_db TO bob;",
    )
    .await?;
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "bob", "main_db").await?,
    );
    assert_eq!(run_err(&mut bob, "SELECT v FROM app.t;").await?, "42501");
    run_ok(&mut admin, "GRANT USAGE ON SCHEMA app TO bob;").await?;
    assert_eq!(run_err(&mut bob, "SELECT v FROM app.t;").await?, "42501");
    run_ok(&mut admin, "GRANT SELECT ON TABLE app.t TO bob;").await?;
    assert_eq!(
      query_col0_li(&mut bob, "SELECT v FROM app.t WHERE id = 1;").await?,
      vec![String::from("x")]
    );
    assert_eq!(
      run_err(&mut bob, "INSERT INTO app.t VALUES (2, 'y');").await?,
      "42501"
    );
    run_ok(&mut admin, "GRANT INSERT ON TABLE app.t TO bob;").await?;
    run_ok(&mut bob, "INSERT INTO app.t VALUES (2, 'y');").await?;
    assert_eq!(
      run_err(&mut bob, "CREATE TABLE app.b (id int8);").await?,
      "42501"
    );
    run_ok(&mut admin, "GRANT CREATE ON SCHEMA app TO bob;").await?;
    run_ok(&mut bob, "CREATE TABLE app.b (id int8);").await?;
    run_ok(&mut admin, "REVOKE USAGE ON SCHEMA app FROM bob;").await?;
    assert_eq!(run_err(&mut bob, "SELECT v FROM app.t;").await?, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_create_schema_authorization_checks_proxy_and_records_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_auth";
    let (org, db, _) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE proxy LOGIN PASSWORD 'p' NOSUPERUSER;
       CREATE ROLE other_u NOLOGIN;
       GRANT CONNECT, CREATE ON DATABASE main_db TO proxy;",
    )
    .await?;
    let other_role = engine
      .org_store()?
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "other_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing other_u")?;
    let mut proxy = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "proxy", "main_db").await?,
    );
    assert_eq!(
      run_err(&mut proxy, "CREATE SCHEMA s_auth AUTHORIZATION other_u;").await?,
      "42501"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org.org_id, db.db_id, "s_auth")
        .is_none()
    );
    assert!(
      !engine
        .probe()
        .kv
        .schema_exists_by_name(org.org_id, db.db_id, "s_auth", TimeoutBudget::empty())
        .await?
    );
    run_ok(&mut admin, "GRANT other_u TO proxy;").await?;
    run_ok(&mut proxy, "CREATE SCHEMA s_auth AUTHORIZATION other_u;").await?;
    let owner = engine
      .probe()
      .dir
      .borrow()
      .schema(org.org_id, db.db_id, "s_auth")
      .map(|schema| schema.owner_role_id)
      .ok_or("missing s_auth")?;
    assert_eq!(owner, other_role.role_id);
    run_ok(&mut proxy, "CREATE SCHEMA AUTHORIZATION other_u;").await?;
    let inferred = engine
      .probe()
      .dir
      .borrow()
      .schema(org.org_id, db.db_id, "other_u")
      .map(|schema| schema.owner_role_id)
      .ok_or("missing inferred schema")?;
    assert_eq!(inferred, other_role.role_id);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_session_keeps_authenticated_user_id_across_set_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_user";
    let (org, db, ..) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE login_u LOGIN PASSWORD 'p' NOSUPERUSER;
       CREATE ROLE target_u LOGIN PASSWORD 'p' NOSUPERUSER;
       GRANT CONNECT ON DATABASE main_db TO login_u, target_u;
       GRANT target_u TO login_u;",
    )
    .await?;
    let login_role_meta = engine
      .org_store()?
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "login_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing login_u")?;
    let target_role_meta = engine
      .org_store()?
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "target_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing target_u")?;
    let store = engine.org_store()?;
    let (login_user, _) = store
      .create_user(
        org.org_id,
        "login_u_user",
        Some(db.db_id),
        TimeoutBudget::empty(),
      )
      .await?;
    let (target_user_row, _) = store
      .create_user(org.org_id, "target_u_user", None, TimeoutBudget::empty())
      .await?;
    store
      .bind_login(
        org.org_id,
        login_user.user_id,
        EngineKind::Pg,
        login_role_meta.role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    store
      .bind_login(
        org.org_id,
        target_user_row.user_id,
        EngineKind::Pg,
        target_role_meta.role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    let user_id = login_user.user_id;
    let target_user = target_user_row.user_id;
    assert_ne!(user_id, target_user);
    let login_identity = login_id(&auth, org_name, "login_u", "main_db").await?;
    assert_eq!(login_identity.user_id, Some(user_id));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), login_identity);
    run_ok(&mut session, "SET ROLE target_u;").await?;
    assert_eq!(session.auth().role_id, target_role_meta.role_id);
    assert_eq!(session.auth().user_id, Some(user_id));
    run_ok(&mut session, "RESET ROLE;").await?;
    assert_eq!(session.auth().role_id, login_role_meta.role_id);
    assert_eq!(session.auth().user_id, Some(user_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_drop_pg_role_keeps_other_engine_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_drop";
    let (org, db, ..) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE shared_u LOGIN PASSWORD 'p' NOSUPERUSER;",
    )
    .await?;
    let store = engine.org_store()?;
    let pg_role = store
      .get_role_by_name(
        org.org_id,
        EngineKind::Pg,
        "shared_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing pg role")?;
    let mut vk_role = pg_role.clone();
    vk_role.engine = EngineKind::Valkey;
    vk_role.user_id = None;
    vk_role.credential = AuthCredential::None;
    store.create_role(&vk_role, TimeoutBudget::empty()).await?;
    let (user, _) = store
      .create_user(
        org.org_id,
        "shared_u_user",
        Some(db.db_id),
        TimeoutBudget::empty(),
      )
      .await?;
    store
      .bind_login(
        org.org_id,
        user.user_id,
        EngineKind::Pg,
        pg_role.role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    store
      .bind_login(
        org.org_id,
        user.user_id,
        EngineKind::Valkey,
        pg_role.role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    let vk_user = user.user_id;
    run_ok(&mut admin, "DROP ROLE shared_u;").await?;
    assert!(
      store
        .get_role(
          org.org_id,
          EngineKind::Pg,
          pg_role.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let kept = store
      .get_role(
        org.org_id,
        EngineKind::Valkey,
        pg_role.role_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("other engine role was deleted")?;
    assert_eq!(kept.user_id, Some(vk_user));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_template_clone_does_not_copy_db_grants_or_roles() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_clone";
    let (org, ..) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE tpl_u LOGIN PASSWORD 'p' NOSUPERUSER;
       CREATE DATABASE tpl_src;
       GRANT CONNECT, CREATE ON DATABASE tpl_src TO tpl_u;",
    )
    .await?;
    let mut src = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "tpl_src").await?,
    );
    run_ok(&mut src, "CREATE TABLE t (id int8 PRIMARY KEY);").await?;
    let role_cnt = engine
      .org_store()?
      .list_role_li(org.org_id, TimeoutBudget::empty())
      .await?
      .len();
    run_ok(&mut admin, "CREATE DATABASE dst_tpl TEMPLATE tpl_src;").await?;
    assert_eq!(
      engine
        .org_store()?
        .list_role_li(org.org_id, TimeoutBudget::empty())
        .await?
        .len(),
      role_cnt,
      "template cloning must not copy login roles or credentials"
    );
    assert!(
      login_role(&auth, org_name, "tpl_u", "dst_tpl")
        .await
        .is_err(),
      "source database grants must not authorize the cloned database"
    );
    let mut dst = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "dst_tpl").await?,
    );
    run_ok(&mut dst, "CREATE SCHEMA cloned_s;").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7t2_login_rejects_database_without_strict_acl_marker() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_marker";
    let (org, db, _) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name))?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE raw_u LOGIN PASSWORD 'p' NOSUPERUSER;",
    )
    .await?;
    let raw_role = engine
      .org_store()?
      .get_role_by_name(org.org_id, EngineKind::Pg, "raw_u", TimeoutBudget::empty())
      .await?
      .ok_or("missing raw_u")?;
    let mut raw_db = db.clone();
    raw_db.db_id = DatabaseId::new(987_654);
    raw_db.name = "raw_db".into();
    raw_db.owner_role_id = raw_role.role_id;
    engine
      .probe()
      .kv
      .register_database(org.org_id, &raw_db, None, TimeoutBudget::empty())
      .await?;
    let identity = login_id(&auth, org_name, "raw_u", "raw_db").await?;
    let diag = engine
      .validate_session_access(&identity, false, TimeoutBudget::empty())
      .await
      .expect_err("a database without its strict ACL marker must reject access");
    assert_eq!(diag.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
