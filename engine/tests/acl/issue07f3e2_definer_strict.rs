//! Regression coverage for the strict `SECURITY DEFINER` and host ACL guards of
//! Issue 07f3e2:
//! - A definer routine whose owner role disappeared is rejected instead of
//!   silently falling back to the caller identity
//! - The PL/pgSQL and `LANGUAGE sql` hosts deny a data-modifying CTE before it
//!   can touch storage, observed through a non-transactional sequence value

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  auth: PgOrgAuth<ScopedMemKvStore>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
}

async fn build(org: &str) -> Result<Fixture, String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  let (org_meta, db_meta, _) = engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org)).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, org, "admin", "main_db").await?;
  Ok(Fixture {
    admin: EmbedSqlSession::new(Rc::clone(&engine), admin_id),
    engine,
    auth,
    org_id: org_meta.org_id,
    db_id: db_meta.db_id,
  })
}

/// Asserts the next sequence value, so a denied statement that pre-ran its
/// data-modifying CTE is visible even though its rows rolled back.
async fn next_value(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  seq: &str,
) -> Result<String, String> {
  cell_str(session, &format!("SELECT nextval('{seq}');"))
    .await?
    .ok_or_else(|| String::from("nextval returned no row"))
}

#[test]
fn definer_routine_with_dropped_owner_role_is_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let f = build("strict_definer").await?;
    let mut admin = f.admin;
    for stmt in [
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;",
      "CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;",
      "GRANT CONNECT ON DATABASE main_db TO alice, bob;",
      "CREATE TABLE public.owner_probe (id int8 PRIMARY KEY, val text);",
      "INSERT INTO public.owner_probe VALUES (1, 'visible');",
      "GRANT SELECT ON TABLE owner_probe TO bob;",
      "CREATE SCHEMA alice_s;",
      "ALTER SCHEMA alice_s OWNER TO alice;",
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("setup `{stmt}`: {err}"))?;
    }
    let alice_id = login(&f.auth, "strict_definer", "alice", "main_db").await?;
    let bob_id = login(&f.auth, "strict_definer", "bob", "main_db").await?;
    let mut alice = EmbedSqlSession::new(Rc::clone(&f.engine), alice_id);
    let mut bob = EmbedSqlSession::new(Rc::clone(&f.engine), bob_id);

    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alice_s.probe() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        out_v text;
      BEGIN
        SELECT val INTO out_v FROM public.owner_probe WHERE id = 1;
        RETURN out_v;
      END
      $$;
      "#,
    )
    .await
    .map_err(|err| format!("create probe: {err}"))?;
    for stmt in [
      "GRANT USAGE ON SCHEMA alice_s TO bob;",
      "GRANT USAGE ON SCHEMA public TO bob;",
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("grant `{stmt}`: {err}"))?;
    }
    // The definer identity is Alice, who holds no privilege on the table.
    assert_eq!(
      exec_err(&mut bob, "SELECT alice_s.probe();").await?,
      "42501"
    );

    // The owner role is gone, so the definer identity cannot be resolved.
    // Bob holds SELECT on the table, which would let a caller-identity fallback
    // return a row; the statement must fail instead.
    exec_all(&mut admin, "DROP ROLE alice;").await?;
    assert_eq!(
      exec_err(&mut bob, "SELECT alice_s.probe();").await?,
      "42704"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn definer_routine_without_recorded_owner_is_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let f = build("strict_owner_less").await?;
    let mut admin = f.admin;
    for stmt in [
      "CREATE ROLE carol LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;",
      "GRANT CONNECT ON DATABASE main_db TO carol;",
      "GRANT USAGE ON SCHEMA public TO carol;",
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("setup `{stmt}`: {err}"))?;
    }
    // Registers a routine whose catalog row never recorded a creator, which is
    // the shape an orphaned definition takes after a restore. Invoking it must
    // fail rather than run under the caller identity.
    f.engine
      .tier2
      .register_function(
        f.org_id,
        f.db_id,
        "CREATE FUNCTION public.orphan_pl() RETURNS int8 LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN 7; END $$;",
        false,
      )
      .map_err(|err| format!("register orphan: {err}"))?;
    let carol_id = login(&f.auth, "strict_owner_less", "carol", "main_db").await?;
    let mut carol = EmbedSqlSession::new(Rc::clone(&f.engine), carol_id);
    assert_eq!(
      exec_err(&mut carol, "SELECT public.orphan_pl();").await?,
      "55000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn pl_host_and_sql_host_check_acl_before_modifying_cte() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let f = build("strict_acl_order").await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE ro_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO ro_user;
      GRANT USAGE ON SCHEMA public TO ro_user;
      CREATE SEQUENCE public.guard_seq;
      CREATE TABLE public.guard_tbl (
        id int8 PRIMARY KEY DEFAULT nextval('guard_seq'),
        val text
      );
      CREATE FUNCTION public.guard_udf() RETURNS int8 LANGUAGE sql AS $$
        WITH i AS (
          INSERT INTO public.guard_tbl (val) VALUES ('udf')
          RETURNING id
        )
        SELECT count(*) FROM i;
      $$;
      "#,
    )
    .await?;
    assert_eq!(next_value(&mut admin, "guard_seq").await?, "1");

    let ro_id = login(&f.auth, "strict_acl_order", "ro_user", "main_db").await?;
    let mut ro = EmbedSqlSession::new(Rc::clone(&f.engine), ro_id);

    assert_eq!(
      exec_err(
        &mut ro,
        "DO $$ BEGIN WITH i AS (INSERT INTO public.guard_tbl (val) VALUES ('do') RETURNING id) SELECT count(*) FROM i; END $$;",
      )
      .await?,
      "42501"
    );
    // The denied block must not have consumed the sequence through its CTE.
    assert_eq!(next_value(&mut admin, "guard_seq").await?, "2");

    assert_eq!(
      exec_err(&mut ro, "SELECT public.guard_udf();").await?,
      "42501"
    );
    assert_eq!(next_value(&mut admin, "guard_seq").await?, "3");
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*) FROM public.guard_tbl;")
        .await?
        .as_deref(),
      Some("0")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
