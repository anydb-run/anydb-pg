//! Real SQL integration tests for session-scoped temp-schema authorization and view ACL checks.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_SCHEMA_NAME, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::SqlSessionSpi;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

#[path = "support/auth.rs"]
mod auth;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), String>;

#[test]
fn real_sql_temp_table_is_isolated_between_sessions_for_same_non_superuser() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, ..) = engine
      .seed("tmp_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|err| err.to_string())?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("tmp_org"));
    let admin_id = login(&org_auth, &org.name, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN;
       GRANT CONNECT ON DATABASE main_db TO alice;
       GRANT CREATE, USAGE ON SCHEMA public TO alice;",
    )
    .await?;
    let alice_id = login(&org_auth, &org.name, "alice", "main_db").await?;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine), alice_id.clone());
    s1.set_backend_pid(3101);
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine), alice_id);
    s2.set_backend_pid(3102);

    exec_all(
      &mut s1,
      "CREATE TEMP TABLE tmp_priv (id int);
       INSERT INTO tmp_priv VALUES (11);",
    )
    .await?;
    let pid1 = cell_str(&mut s1, "SELECT pg_backend_pid()")
      .await?
      .ok_or_else(|| String::from("missing session 1 backend pid"))?;
    assert_eq!(pid1, "3101");
    assert_eq!(
      cell_str(&mut s1, "SELECT id FROM tmp_priv").await?,
      Some(String::from("11"))
    );
    assert_eq!(
      cell_str(&mut s1, &format!("SELECT id FROM pg_temp_{pid1}.tmp_priv")).await?,
      Some(String::from("11"))
    );

    // A sibling session of the very same non-superuser must be rejected when
    // querying either the unqualified temp name or the explicit pg_temp_<pid>.
    assert_eq!(
      exec_err(&mut s2, "SELECT id FROM tmp_priv").await?,
      SQLSTATE_UNDEFINED_TABLE
    );
    let cross_temp_err =
      exec_err(&mut s2, &format!("SELECT id FROM pg_temp_{pid1}.tmp_priv")).await?;
    assert!(
      matches!(
        cross_temp_err.as_str(),
        SQLSTATE_UNDEFINED_TABLE | SQLSTATE_INVALID_SCHEMA_NAME
      ),
      "expected 42P01 or 3F000 for other session temp table, got {cross_temp_err}"
    );

    // Creating a same-named temp table in session 2 stays completely isolated.
    exec_all(
      &mut s2,
      "CREATE TEMP TABLE tmp_priv (id int);
       INSERT INTO tmp_priv VALUES (22);",
    )
    .await?;
    assert_eq!(
      cell_str(&mut s1, "SELECT id FROM tmp_priv").await?,
      Some(String::from("11"))
    );
    assert_eq!(
      cell_str(&mut s2, "SELECT id FROM tmp_priv").await?,
      Some(String::from("22"))
    );

    exec_all(
      &mut s1,
      "BEGIN; LOCK TABLE tmp_priv IN ACCESS SHARE MODE; TRUNCATE tmp_priv; COMMIT;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut s1, "SELECT count(*) FROM tmp_priv").await?,
      Some(String::from("0"))
    );
    Ok(())
  })
}

#[test]
fn acl_strict_view_requires_grant_and_missing_view_errors_with_42p01() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, ..) = engine
      .seed("view_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|err| err.to_string())?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("view_org"));
    let admin_id = login(&org_auth, &org.name, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE ROLE bob LOGIN;
       GRANT CONNECT ON DATABASE main_db TO bob;
       GRANT USAGE ON SCHEMA public TO bob;
       CREATE TABLE secret_tbl (id int PRIMARY KEY, v text);
       INSERT INTO secret_tbl VALUES (1, 'ok');
       CREATE VIEW secret_view AS SELECT id, v FROM secret_tbl;",
    )
    .await?;
    let bob_id = login(&org_auth, &org.name, "bob", "main_db").await?;
    let mut bob = EmbedSqlSession::new(Rc::clone(&engine), bob_id);

    assert_eq!(
      exec_err(&mut bob, "SELECT v FROM secret_view").await?,
      SQLSTATE_INSUFFICIENT_PRIVILEGE
    );

    exec_all(&mut admin, "GRANT SELECT ON secret_view TO bob;").await?;
    assert_eq!(
      exec_err(&mut bob, "SELECT v FROM secret_view").await?,
      SQLSTATE_INSUFFICIENT_PRIVILEGE
    );

    exec_all(&mut admin, "GRANT SELECT ON secret_tbl TO bob;").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT v FROM secret_view").await?,
      Some(String::from("ok"))
    );

    exec_all(&mut admin, "DROP VIEW secret_view;").await?;
    assert_eq!(
      exec_err(&mut bob, "SELECT v FROM secret_view").await?,
      SQLSTATE_UNDEFINED_TABLE
    );
    Ok(())
  })
}
