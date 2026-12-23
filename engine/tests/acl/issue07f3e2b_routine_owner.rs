//! Regression coverage for the issue 07f3e2b routine ownership fixes:
//! - `ALTER FUNCTION / PROCEDURE ... OWNER TO <name>(<args>)` transfers one
//!   exact overload instead of every same-named routine
//! - a missing argument list is a syntax error, never a wildcard
//! - the transferred definer identity and the untouched overload survive a
//!   reload on a peer core

use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_engine::AnyDbConfig;
use auth::login;
use hio::MockRuntime;
use owner::{build, session};
use pl_sql::{cell_str, exec_all, exec_err};
use support::SimEngine;

use crate::{auth, owner, pl_sql, support};

type TestResult = Result<(), String>;

const ROLE_SETUP: &str = r#"
CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE carol LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE main_db TO alice, bob, carol;
GRANT USAGE ON SCHEMA public TO alice, bob, carol;
"#;

#[test]
fn alter_function_owner_transfers_one_exact_overload() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2b_overload";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        GRANT USAGE ON SCHEMA alice_s TO bob, carol;
        CREATE TABLE public.secret_t (id int8 PRIMARY KEY, val text);
        INSERT INTO public.secret_t VALUES (1, 'visible');
        GRANT SELECT ON public.secret_t TO alice;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alice_s.dual(a int) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        v text;
      BEGIN
        SELECT val INTO v FROM public.secret_t WHERE id = 1;
        RETURN v || '-int';
      END
      $$;
      CREATE FUNCTION alice_s.dual(a text) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        v text;
      BEGIN
        SELECT val INTO v FROM public.secret_t WHERE id = 1;
        RETURN v || '-text';
      END
      $$;
      "#,
    )
    .await?;
    let mut carol = session(&f.engine, &f.auth, org, "carol").await?;
    assert_eq!(
      cell_str(&mut carol, "SELECT alice_s.dual('x');")
        .await?
        .as_deref(),
      Some("visible-text")
    );

    // Only the `int` overload moves to Bob, who holds no table privilege.
    exec_all(&mut admin, "ALTER FUNCTION alice_s.dual(int) OWNER TO bob;").await?;
    assert_eq!(
      exec_err(&mut carol, "SELECT alice_s.dual(1);").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut carol, "SELECT alice_s.dual('x');")
        .await?
        .as_deref(),
      Some("visible-text")
    );

    // Alice lost the `int` overload but still owns the `text` overload.
    assert_eq!(
      exec_err(
        &mut alice,
        "ALTER FUNCTION alice_s.dual(int) OWNER TO alice;"
      )
      .await?,
      "42501"
    );
    exec_all(
      &mut alice,
      "ALTER FUNCTION alice_s.dual(text) OWNER TO alice;",
    )
    .await?;

    // A peer core must rebuild the same split from `SYS_META_EXT`.
    let peer = Rc::new(
      f.engine
        .clone_core(&AnyDbConfig::default())
        .map_err(|err| err.to_string())?,
    );
    peer.mark_db_stale(f.org_id, f.db_id, 0, None);
    peer
      .ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let peer_auth =
      PgOrgAuth::new(Rc::clone(&peer), 0, Some(org)).map_err(|err| err.to_string())?;
    let peer_carol_id = login(&peer_auth, org, "carol", "main_db").await?;
    let mut peer_carol = EmbedSqlSession::new(Rc::clone(&peer), peer_carol_id);
    assert_eq!(
      exec_err(&mut peer_carol, "SELECT alice_s.dual(1);").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut peer_carol, "SELECT alice_s.dual('x');")
        .await?
        .as_deref(),
      Some("visible-text")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_procedure_owner_transfers_one_exact_overload() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2b_proc";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE PROCEDURE alice_s.proc(a int) LANGUAGE plpgsql AS $$ BEGIN NULL; END $$;
      CREATE PROCEDURE alice_s.proc(a text) LANGUAGE plpgsql AS $$ BEGIN NULL; END $$;
      "#,
    )
    .await?;
    exec_all(
      &mut admin,
      "ALTER PROCEDURE alice_s.proc(int) OWNER TO bob;",
    )
    .await?;
    assert_eq!(
      exec_err(
        &mut alice,
        "ALTER PROCEDURE alice_s.proc(int) OWNER TO alice;"
      )
      .await?,
      "42501"
    );
    exec_all(
      &mut alice,
      "ALTER PROCEDURE alice_s.proc(text) OWNER TO alice;",
    )
    .await?;
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_routine_owner_requires_argument_list() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2b_noarg";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE FUNCTION public.plain(a int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN a; END $$;
        "#
      ),
    )
    .await?;
    assert_eq!(
      exec_err(&mut admin, "ALTER FUNCTION public.plain OWNER TO bob;").await?,
      "42601"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
