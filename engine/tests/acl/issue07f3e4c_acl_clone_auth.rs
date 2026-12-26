//! Regression coverage for function `EXECUTE`, cloned routine ownership and
//! password login classification under Issue 07f3e4c:
//! - `REVOKE EXECUTE` reaches storage, blocks the call and flips
//!   `has_function_privilege`
//! - a template clone keeps the source routine owner and ACL
//! - an absent role and a `NOLOGIN` role both keep the precise `28000`
//!   authorization denial instead of an empty-role placeholder

use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth, auth::try_auth_lookup, engine::CreateRoleSpec};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, TenantErr as Error};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use hio_sync::AbortSource;
use identity::{fixture, make_role, session};
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{identity, pl_sql};

type TestResult = Result<(), String>;

fn login_req<'a>(role: &'a str, org: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: "main_db",
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  }
}

#[test]
fn revoke_and_grant_execute_gate_routine_call() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("acl_exec").await?;
    let exec_role = make_role(&f, "exec_u").await?;
    let mut exec_sess = session(&f, &exec_role);
    for stmt in [
      "CREATE FUNCTION secure_fn() RETURNS int4 LANGUAGE sql AS $$ SELECT 7 $$;",
      r#"
      CREATE FUNCTION secure_pl() RETURNS int4 LANGUAGE plpgsql AS $$
      BEGIN RETURN 9; END
      $$;
      "#,
    ] {
      exec_all(&mut admin, stmt).await?;
    }
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t")),
      "a new function grants EXECUTE to PUBLIC"
    );
    assert_eq!(
      cell_str(&mut exec_sess, "SELECT secure_fn();").await?,
      Some(String::from("7"))
    );

    exec_all(
      &mut admin,
      "REVOKE EXECUTE ON FUNCTION secure_fn() FROM PUBLIC;",
    )
    .await?;
    exec_all(
      &mut admin,
      "REVOKE EXECUTE ON FUNCTION secure_pl() FROM PUBLIC;",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("f")),
      "has_function_privilege must read the stored ACL"
    );
    assert_eq!(
      exec_err(&mut exec_sess, "SELECT secure_fn();").await?,
      "42501"
    );
    assert_eq!(
      exec_err(&mut exec_sess, "SELECT secure_pl();").await?,
      "42501"
    );

    exec_all(
      &mut admin,
      "GRANT EXECUTE ON FUNCTION secure_fn() TO exec_u;",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut admin,
        "SELECT has_function_privilege('exec_u', 'secure_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t"))
    );
    assert_eq!(
      cell_str(&mut exec_sess, "SELECT secure_fn();").await?,
      Some(String::from("7"))
    );
    // The owner keeps implicit EXECUTE even after the PUBLIC grant is revoked.
    assert_eq!(
      cell_str(&mut admin, "SELECT secure_pl();").await?,
      Some(String::from("9"))
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_keeps_routine_owner_and_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("acl_clone").await?;
    // The owner must not be bound to the template database, because a cloned
    // database keeps that same owner.
    f.engine
      .create_role_budget(
        CreateRoleSpec {
          org_id: f.org_id,
          allowed_db_id: None,
          name: "low_u",
          superuser: false,
          cap_mask: CapMask::EMPTY,
          can_login: true,
          can_create_db: false,
          can_create_role: false,
          bypass_rls: false,
          can_replicate: false,
          scram_verifier: None,
        },
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let exec_role = make_role(&f, "exec_u").await?;
    let other_role = make_role(&f, "other_u").await?;
    let tpl = f
      .engine
      .create_database(f.org_id, "tpl_r", f.admin_role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_admin = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      try_auth_lookup(f.org.clone(), tpl.clone(), f.admin_role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut tpl_admin,
      r#"
      CREATE FUNCTION low_fn() RETURNS text
      LANGUAGE sql SECURITY DEFINER AS $$ SELECT current_user $$;
      "#,
    )
    .await?;
    exec_all(&mut tpl_admin, "ALTER FUNCTION low_fn() OWNER TO low_u;").await?;
    exec_all(
      &mut tpl_admin,
      "REVOKE EXECUTE ON FUNCTION low_fn() FROM PUBLIC;",
    )
    .await?;
    exec_all(
      &mut tpl_admin,
      "GRANT EXECUTE ON FUNCTION low_fn() TO exec_u;",
    )
    .await?;

    exec_all(&mut admin, "CREATE DATABASE dst_r TEMPLATE tpl_r;").await?;
    let dst = f
      .engine
      .probe()
      .kv
      .list_database_li(f.org_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_r")
      .ok_or("missing cloned dst_r")?;
    let mut dst_exec = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      try_auth_lookup(f.org.clone(), dst.clone(), exec_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut dst_other = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      try_auth_lookup(f.org.clone(), dst.clone(), other_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    assert_eq!(
      cell_str(&mut dst_exec, "SELECT low_fn();").await?,
      Some(String::from("low_u")),
      "a definer routine cloned from the template must keep its source owner"
    );
    assert_eq!(
      cell_str(
        &mut dst_exec,
        "SELECT has_function_privilege('exec_u', 'low_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("t")),
      "a clone must copy the source EXECUTE grant"
    );
    assert_eq!(
      cell_str(
        &mut dst_other,
        "SELECT has_function_privilege('other_u', 'low_fn()', 'EXECUTE');",
      )
      .await?,
      Some(String::from("f")),
      "a clone must keep the revoked PUBLIC grant"
    );
    assert_eq!(exec_err(&mut dst_other, "SELECT low_fn();").await?, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn missing_role_login_is_denied_with_28000() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("auth_enum").await?;
    let auth = PgOrgAuth::new(Rc::clone(&f.engine), Some("auth_enum"));
    let abort = AbortSource::new();
    let token = abort.token();

    let denied = auth
      .resolve_auth(&login_req("ghost_u", "auth_enum"), None, &token)
      .await
      .expect_err("a missing role must be rejected instead of becoming an empty role");
    assert!(matches!(denied, Error::InvalidCredential));

    // An existing `NOLOGIN` role keeps its precise `28000`.
    exec_all(&mut admin, "CREATE ROLE nologin_u NOLOGIN;").await?;
    let err = auth
      .resolve_auth(&login_req("nologin_u", "auth_enum"), None, &token)
      .await
      .expect_err("a NOLOGIN role keeps the precise authorization failure");
    assert!(matches!(err, Error::InvalidCredential));

    let err = auth
      .resolve_auth(&login_req("admin", "ghost_org"), None, &token)
      .await
      .expect_err("an unknown org keeps the precise authorization failure");
    assert!(matches!(err, Error::InvalidCredential));

    Ok::<(), String>(())
  })?;
  Ok(())
}
