//! Regression coverage for issue 07f3e2d: the creator of a routine staged
//! inside a transaction is captured when the definition is staged.
//! - a non-superuser can replace a definition created earlier in the same
//!   transaction, and the committed owner stays that creator
//! - `SET ROLE` after staging never transfers the persisted owner
//! - rolling back to a savepoint restores the first definition and its owner

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  auth: PgOrgAuth<ScopedMemKvStore>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
}

async fn build(org: &str) -> Result<Fixture, String> {
  let engine =
    Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())?);
  engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org)).map_err(|err| err.to_string())?;
  let admin_id = login(&auth, org, "admin", "main_db").await?;
  Ok(Fixture {
    admin: EmbedSqlSession::new(Rc::clone(&engine), admin_id),
    engine,
    auth,
  })
}

async fn session(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  auth: &PgOrgAuth<ScopedMemKvStore>,
  org: &str,
  role: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, String> {
  let id = login(auth, org, role, "main_db").await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), id))
}

const ROLE_SETUP: &str = r#"
CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE main_db TO alice, bob;
GRANT USAGE ON SCHEMA public TO alice, bob;
"#;

const DEFINER_SOURCE: &str = r#"
DECLARE
  v text;
BEGIN
  SELECT val INTO v FROM public.secret_t WHERE id = 1;
  RETURN v;
END
"#;

#[test]
fn same_transaction_replace_keeps_creator_ownership() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2d_replace";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        GRANT USAGE ON SCHEMA alice_s TO bob;
        CREATE TABLE public.secret_t (id int8 PRIMARY KEY, val text);
        INSERT INTO public.secret_t VALUES (1, 'visible');
        GRANT SELECT ON public.secret_t TO alice;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(&mut alice, "BEGIN;").await?;
    exec_all(
      &mut alice,
      &format!(
        "CREATE FUNCTION alice_s.f() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $${DEFINER_SOURCE}$$;"
      ),
    )
    .await?;
    // Replacing the definition staged in this transaction must succeed for its
    // creator, even though it is not yet in the routine registry.
    exec_all(
      &mut alice,
      "CREATE OR REPLACE FUNCTION alice_s.f() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE v text; BEGIN SELECT val INTO v FROM public.secret_t WHERE id = 1; RETURN v || '-replaced'; END $$;",
    )
    .await?;
    exec_all(&mut alice, "COMMIT;").await?;

    // The committed owner is Alice, so Bob executes under her definer rights.
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT alice_s.f();").await?.as_deref(),
      Some("visible-replaced")
    );
    assert_eq!(
      exec_err(
        &mut bob,
        "CREATE OR REPLACE FUNCTION alice_s.f() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'other'; END $$;",
      )
      .await?,
      "42501"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn set_role_before_commit_keeps_staged_creator() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2d_set_role";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE TABLE public.secret_t (id int8 PRIMARY KEY, val text);
        INSERT INTO public.secret_t VALUES (1, 'visible');
        "#
      ),
    )
    .await?;
    exec_all(
      &mut admin,
      &format!(
        "BEGIN; CREATE FUNCTION public.definer_fn() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $${DEFINER_SOURCE}$$;"
      ),
    )
    .await?;
    // The creator is Admin; switching the effective role before the commit
    // must not move the persisted definition to Bob.
    exec_all(&mut admin, "SET ROLE bob;").await?;
    exec_all(&mut admin, "COMMIT;").await?;

    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT public.definer_fn();")
        .await?
        .as_deref(),
      Some("visible")
    );
    assert_eq!(
      exec_err(
        &mut bob,
        "CREATE OR REPLACE FUNCTION public.definer_fn() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'hijacked'; END $$;",
      )
      .await?,
      "42501"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn savepoint_rollback_restores_definition_and_owner() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2d_savepoint";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        GRANT USAGE ON SCHEMA alice_s TO bob;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(&mut alice, "BEGIN;").await?;
    exec_all(
      &mut alice,
      "CREATE FUNCTION alice_s.sp_fn() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'first'; END $$;",
    )
    .await?;
    exec_all(&mut alice, "SAVEPOINT sp;").await?;
    exec_all(
      &mut alice,
      "CREATE OR REPLACE FUNCTION alice_s.sp_fn() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'second'; END $$;",
    )
    .await?;
    exec_all(&mut alice, "ROLLBACK TO SAVEPOINT sp;").await?;
    exec_all(&mut alice, "COMMIT;").await?;

    assert_eq!(
      cell_str(&mut alice, "SELECT alice_s.sp_fn();")
        .await?
        .as_deref(),
      Some("first")
    );
    // The rolled-back replacement leaves Alice, the first creator, as owner.
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    assert_eq!(
      exec_err(
        &mut bob,
        "CREATE OR REPLACE FUNCTION alice_s.sp_fn() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'other'; END $$;",
      )
      .await?,
      "42501"
    );
    exec_all(
      &mut alice,
      "CREATE OR REPLACE FUNCTION alice_s.sp_fn() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'third'; END $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut alice, "SELECT alice_s.sp_fn();")
        .await?
        .as_deref(),
      Some("third")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
