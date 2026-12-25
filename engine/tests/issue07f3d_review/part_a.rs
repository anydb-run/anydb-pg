//! Regression coverage for the two `07f3d` review passes.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;

use super::{
  TestResult,
  auth::login,
  build,
  pl_sql::{cell_str, exec_all, exec_err},
};

#[test]
fn password_literals_never_flip_role_attributes() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE ROLE victim LOGIN PASSWORD 'first' NOSUPERUSER NOBYPASSRLS;",
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER ROLE victim PASSWORD 'superuser bypassrls login';",
    )
    .await?;
    let role = f
      .engine
      .get_role_by_name(f.org_id, "victim", TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| String::from("victim role missing"))?;
    assert!(!role.superuser);
    assert_eq!(role.cap_mask.raw(), 0);
    assert!(!role.bypass_rls);
    assert!(role.can_login);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn database_grant_requires_owner_or_org_admin() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE intruder LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE DATABASE intruder_db OWNER intruder;
      CREATE DATABASE secret_db OWNER admin;
      "#,
    )
    .await?;
    let intruder = login(&f.auth, "review", "intruder", "intruder_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), intruder);
    let state = exec_err(
      &mut session,
      "GRANT CONNECT ON DATABASE secret_db TO intruder;",
    )
    .await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn reassign_owned_requires_role_membership() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE object_owner NOLOGIN;
      CREATE ROLE attacker LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE DATABASE attacker_db OWNER attacker;
      "#,
    )
    .await?;
    let attacker = login(&f.auth, "review", "attacker", "attacker_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), attacker);
    let state = exec_err(&mut session, "REASSIGN OWNED BY object_owner TO attacker;").await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn drop_database_rejects_active_sessions_and_force_drops() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE DATABASE busy_db;").await?;
    let busy = login(&f.auth, "review", "admin", "busy_db").await?;
    let _busy_session = EmbedSqlSession::new(Rc::clone(&f.engine), busy);
    let state = exec_err(&mut f.admin, "DROP DATABASE busy_db;").await?;
    assert_eq!(state, "55006");
    exec_all(&mut f.admin, "DROP DATABASE busy_db WITH (FORCE);").await?;
    let exists = cell_str(
      &mut f.admin,
      "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'busy_db');",
    )
    .await?;
    assert_eq!(exists.as_deref(), Some("f"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn nested_exists_in_plpgsql_terminates() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE FUNCTION nested_exists() RETURNS bool LANGUAGE plpgsql AS $$
      BEGIN
        RETURN EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 WHERE 1 = 1));
      END
      $$;
      "#,
    )
    .await?;
    let value = cell_str(&mut f.admin, "SELECT nested_exists();").await?;
    assert_eq!(value.as_deref(), Some("t"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn do_block_flushes_ddl_and_keeps_dml() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      DO $$
      BEGIN
        CREATE TABLE do_atomic (id int);
        INSERT INTO do_atomic VALUES (1), (2);
      END
      $$;
      "#,
    )
    .await?;
    let cnt = cell_str(&mut f.admin, "SELECT count(*) FROM do_atomic;").await?;
    assert_eq!(cnt.as_deref(), Some("2"));
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_remaps_enum_and_policy_state() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE tpl_db;
      "#,
    )
    .await?;
    let tpl = login(&f.auth, "review", "admin", "tpl_db").await?;
    let mut tpl_session = EmbedSqlSession::new(Rc::clone(&f.engine), tpl.clone());
    exec_all(
      &mut tpl_session,
      r#"
      CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
      CREATE TABLE mood_log (id int PRIMARY KEY, feeling mood);
      INSERT INTO mood_log VALUES (1, 'ok');
      CREATE TABLE policy_tbl (id int);
      CREATE POLICY p ON policy_tbl USING (id > 0);
      "#,
    )
    .await?;
    let src_meta = f
      .engine
      .probe()
      .dir
      .borrow()
      .table(
        OrgId::new(tpl.tenant_id.get()),
        DatabaseId::new(tpl.db_id.get()),
        "mood_log",
      )
      .cloned()
      .ok_or_else(|| String::from("source table missing"))?;
    exec_all(&mut f.admin, "CREATE DATABASE clone_db TEMPLATE tpl_db;").await?;
    let clone = login(&f.auth, "review", "admin", "clone_db").await?;
    let clone_org = OrgId::new(clone.tenant_id.get());
    let clone_db = DatabaseId::new(clone.db_id.get());
    let mut clone_session = EmbedSqlSession::new(Rc::clone(&f.engine), clone.clone());
    let value = cell_str(
      &mut clone_session,
      "SELECT feeling::text FROM mood_log WHERE id = 1;",
    )
    .await?;
    assert_eq!(value.as_deref(), Some("ok"));
    let clone_meta = f
      .engine
      .probe()
      .dir
      .borrow()
      .table(clone_org, clone_db, "mood_log")
      .cloned()
      .ok_or_else(|| String::from("cloned table missing"))?;
    assert_ne!(clone_meta.meta.table_id, src_meta.meta.table_id);
    let enum_oid = clone_meta
      .meta
      .column_li
      .iter()
      .find(|column| column.name.as_str() == "feeling")
      .and_then(|column| column.enum_type_oid)
      .ok_or_else(|| String::from("cloned enum oid missing"))?;
    let cloned_enum = f
      .engine
      .probe()
      .dir
      .borrow()
      .enum_by_oid(clone_org, clone_db, enum_oid)
      .map(|item| item.pg_oid);
    assert_eq!(cloned_enum, Some(enum_oid));
    // Row-security policies are persisted and registered in Tier-2, with the
    // policy table id remapped to the cloned table.
    let policy_tbl = f
      .engine
      .probe()
      .dir
      .borrow()
      .table(clone_org, clone_db, "policy_tbl")
      .cloned()
      .ok_or_else(|| String::from("cloned policy table missing"))?;
    assert_eq!(policy_tbl.policy_li.len(), 1);
    assert_eq!(policy_tbl.policy_li[0].table_id, policy_tbl.meta.table_id);
    let persisted = f
      .engine
      .probe()
      .kv
      .list_policy_li(
        clone_org,
        clone_db,
        policy_tbl.meta.schema_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(persisted.len(), 1);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn revoke_connect_and_default_role_scope() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE revoke_db;
      CREATE ROLE revoke_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      "#,
    )
    .await?;
    // A freshly created role has no database boundary and no grant yet.
    let err = login(&f.auth, "review", "revoke_user", "revoke_db")
      .await
      .expect_err("role without grant must fail login");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    let err = login(&f.auth, "review", "revoke_user", "main_db")
      .await
      .expect_err("role without grant must fail main_db login");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE revoke_db TO revoke_user;",
    )
    .await?;
    let granted = login(&f.auth, "review", "revoke_user", "revoke_db").await?;
    assert_eq!(granted.principal_name.as_str(), "revoke_user");
    assert_eq!(granted.db_name.as_str(), "revoke_db");
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE revoke_db FROM revoke_user;",
    )
    .await?;
    let err = login(&f.auth, "review", "revoke_user", "revoke_db")
      .await
      .expect_err("REVOKE CONNECT must actually remove access");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn database_scoped_role_needs_explicit_access_and_revoke_is_scoped() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE db_a;
      CREATE DATABASE db_b;
      CREATE ROLE scoped_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      "#,
    )
    .await?;
    // A newly created database-scoped role has no direct database boundary, so
    // neither a control database nor an unrelated one may be opened.
    let err = login(&f.auth, "review", "scoped_user", "main_db")
      .await
      .expect_err("a fresh database-scoped role must not enter the control database");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    let err = login(&f.auth, "review", "scoped_user", "db_a")
      .await
      .expect_err("a fresh database-scoped role must not enter an unrelated database");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    // Ownership is an independent access path.
    exec_all(&mut f.admin, "CREATE DATABASE owner_db OWNER scoped_user;").await?;
    let owned = login(&f.auth, "review", "scoped_user", "owner_db").await?;
    assert_eq!(owned.principal_name.as_str(), "scoped_user");
    assert_eq!(owned.db_name.as_str(), "owner_db");
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE db_a TO scoped_user;",
    )
    .await?;
    let db_a_id = login(&f.auth, "review", "scoped_user", "db_a").await?;
    assert_eq!(db_a_id.db_name.as_str(), "db_a");
    // A second grant moves the single stored boundary to db_b.
    exec_all(
      &mut f.admin,
      "GRANT CONNECT ON DATABASE db_b TO scoped_user;",
    )
    .await?;
    let db_b_id = login(&f.auth, "review", "scoped_user", "db_b").await?;
    assert_eq!(db_b_id.db_name.as_str(), "db_b");
    // Revoking db_a must not clear the live db_b boundary.
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE db_a FROM scoped_user;",
    )
    .await?;
    let db_b_after = login(&f.auth, "review", "scoped_user", "db_b").await?;
    assert_eq!(db_b_after.db_name.as_str(), "db_b");
    exec_all(
      &mut f.admin,
      "REVOKE CONNECT ON DATABASE db_b FROM scoped_user;",
    )
    .await?;
    let err = login(&f.auth, "review", "scoped_user", "db_b")
      .await
      .expect_err("revoking the held database must remove access");
    assert!(err.contains("InvalidCredential"), "unexpected error: {err}");
    Ok::<(), String>(())
  })?;
  Ok(())
}
