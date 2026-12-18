//! Regression coverage for the issue 07f3e2a review fixes:
//! - cross-node `CREATE OR REPLACE` owner validation and owner preservation
//! - `DROP FUNCTION` ownership and `search_path` isolation
//! - `ALTER FUNCTION ... OWNER TO` validation and persistence
//! - `IndexScan` / `ViewScan` table ACL enforcement and `EXPLAIN ANALYZE` CTE guard
//! - `LANGUAGE sql` and trigger `SECURITY DEFINER` identity switching
//! - `MERGE` rejection of `GENERATED ALWAYS` targets
//! - PL/pgSQL + `LANGUAGE sql` overload coexistence and `3F000` default schema
//! - out-of-database and expired `SECURITY DEFINER` owners

use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, TimeoutBudget};
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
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
fn cross_node_replace_checks_and_preserves_routine_owner() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_replace";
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
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alice_s.owned_fn() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        v text;
      BEGIN
        SELECT val INTO v FROM public.secret_t WHERE id = 1;
        RETURN v;
      END
      $$;
      "#,
    )
    .await?;
    // Alice owns the schema but cannot read `secret_t`; the function body runs
    // as her, so a caller other than the owner sees a privilege error.
    exec_all(&mut admin, "ALTER SCHEMA alice_s OWNER TO bob;").await?;

    let peer = Rc::new(
      f.engine
        .clone_core(&AnyDbConfig::default())
        .map_err(|err| err.to_string())?,
    );
    let peer_auth =
      PgOrgAuth::new(Rc::clone(&peer), 0, Some(org)).map_err(|err| err.to_string())?;
    let peer_admin_id = login(&peer_auth, org, "admin", "main_db").await?;
    let mut peer_admin = EmbedSqlSession::new(Rc::clone(&peer), peer_admin_id);
    let peer_bob_id = login(&peer_auth, org, "bob", "main_db").await?;
    let mut peer_bob = EmbedSqlSession::new(Rc::clone(&peer), peer_bob_id);

    // Bob owns the schema, so only the persisted creator can stop his replace.
    assert_eq!(
      exec_err(
        &mut peer_bob,
        r#"
        CREATE OR REPLACE FUNCTION alice_s.owned_fn() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
        BEGIN RETURN 'hijacked'; END
        $$;
        "#,
      )
      .await?,
      "42501"
    );
    // A superuser maintenance replace must keep Alice as the definer, so Bob
    // still observes Alice's missing table privilege.
    exec_all(
      &mut peer_admin,
      r#"
      CREATE OR REPLACE FUNCTION alice_s.owned_fn() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        v text;
      BEGIN
        SELECT val INTO v FROM public.secret_t WHERE id = 1;
        RETURN v || '-r';
      END
      $$;
      "#,
    )
    .await?;
    assert_eq!(
      exec_err(&mut peer_bob, "SELECT alice_s.owned_fn();").await?,
      "42501"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn drop_function_requires_owner_and_honours_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_drop";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA s1;
        CREATE SCHEMA s2;
        ALTER SCHEMA s1 OWNER TO bob;
        ALTER SCHEMA s2 OWNER TO bob;
        "#
      ),
    )
    .await?;
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    let mut carol = session(&f.engine, &f.auth, org, "carol").await?;
    exec_all(
      &mut bob,
      r#"
      CREATE FUNCTION s1.f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;
      CREATE FUNCTION s2.f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$;
      "#,
    )
    .await?;
    // Carol holds no ownership of either overload.
    assert_eq!(
      exec_err(&mut carol, "DROP FUNCTION s1.f();").await?,
      "42501"
    );

    // The unqualified drop resolves `s1` first and must not touch `s2`.
    exec_all(&mut bob, "SET search_path = s1, public;").await?;
    exec_all(&mut bob, "DROP FUNCTION f();").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT s2.f();").await?.as_deref(),
      Some("2")
    );
    assert_eq!(exec_err(&mut bob, "SELECT s1.f();").await?, "42883");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_function_owner_checks_creator_and_persists() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_alter";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE ROLE bob_admin LOGIN PASSWORD 'p' SUPERUSER;
        GRANT CONNECT ON DATABASE main_db TO bob_admin;
        GRANT USAGE ON SCHEMA public TO bob_admin;
        CREATE SCHEMA alter_s;
        ALTER SCHEMA alter_s OWNER TO alice;
        CREATE TABLE public.secret_t (id int8 PRIMARY KEY, val text);
        INSERT INTO public.secret_t VALUES (1, 'visible');
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alter_s.f() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        v text;
      BEGIN
        SELECT val INTO v FROM public.secret_t WHERE id = 1;
        RETURN v;
      END
      $$;
      "#,
    )
    .await?;
    // The schema owner is not the routine owner, so the transfer must be
    // rejected on the routine's real creator.
    exec_all(&mut admin, "ALTER SCHEMA alter_s OWNER TO carol;").await?;
    let mut carol = session(&f.engine, &f.auth, org, "carol").await?;
    assert_eq!(
      exec_err(&mut carol, "ALTER FUNCTION alter_s.f() OWNER TO carol;").await?,
      "42501"
    );
    exec_all(&mut admin, "ALTER FUNCTION alter_s.f() OWNER TO bob_admin;").await?;
    assert_eq!(
      cell_str(&mut carol, "SELECT alter_s.f();")
        .await?
        .as_deref(),
      Some("visible")
    );

    // A reload on a peer must recover the transferred owner from the row.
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
      cell_str(&mut peer_carol, "SELECT alter_s.f();")
        .await?
        .as_deref(),
      Some("visible")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn index_and_view_scan_enforce_base_table_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_view";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE TABLE public.base_t (id int8 PRIMARY KEY, val text);
        CREATE INDEX base_val_idx ON public.base_t (val);
        INSERT INTO public.base_t VALUES (1, 'visible');
        CREATE VIEW public.base_v AS SELECT id, val FROM public.base_t;
        GRANT SELECT ON public.base_v TO bob;
        "#
      ),
    )
    .await?;
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    // The view definition reads `base_t`, which Bob may not select.
    assert_eq!(
      exec_err(&mut bob, "SELECT * FROM public.base_v;").await?,
      "42501"
    );
    // An index scan must not bypass the same table ACL.
    assert_eq!(
      exec_err(&mut bob, "SELECT val FROM public.base_t WHERE id = 1;").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT val FROM public.base_t WHERE id = 1;")
        .await?
        .as_deref(),
      Some("visible")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn explain_analyze_rejects_modifying_cte_before_write() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_explain";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SEQUENCE public.guard_seq;
        CREATE TABLE public.guard_tbl (
          id int8 PRIMARY KEY DEFAULT nextval('guard_seq'),
          val text
        );
        "#
      ),
    )
    .await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT nextval('guard_seq');")
        .await?
        .as_deref(),
      Some("1")
    );
    let mut carol = session(&f.engine, &f.auth, org, "carol").await?;
    assert_eq!(
      exec_err(
        &mut carol,
        "EXPLAIN ANALYZE WITH i AS (INSERT INTO public.guard_tbl (val) VALUES ('x') RETURNING id) SELECT count(*) FROM i;",
      )
      .await?,
      "42501"
    );
    // The denied `ANALYZE` must not have consumed the sequence through its CTE.
    assert_eq!(
      cell_str(&mut admin, "SELECT nextval('guard_seq');")
        .await?
        .as_deref(),
      Some("2")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn sql_routine_security_definer_runs_as_owner_and_reports_prosecdef() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_sql_definer";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        GRANT USAGE ON SCHEMA alice_s TO bob;
        CREATE TABLE public.sql_src (id int8 PRIMARY KEY, val text);
        INSERT INTO public.sql_src VALUES (1, 'visible');
        GRANT SELECT ON public.sql_src TO alice;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alice_s.sql_probe() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$
        SELECT val FROM public.sql_src WHERE id = 1
      $$;
      "#,
    )
    .await?;
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT alice_s.sql_probe();")
        .await?
        .as_deref(),
      Some("visible")
    );
    assert_eq!(
      cell_str(
        &mut bob,
        "SELECT count(*) FROM pg_proc WHERE proname = 'sql_probe' AND prosecdef;",
      )
      .await?
      .as_deref(),
      Some("1")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn definer_trigger_runs_as_owner() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_trigger";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE SCHEMA alice_s;
        ALTER SCHEMA alice_s OWNER TO alice;
        CREATE TABLE public.audit_t (id int8 PRIMARY KEY, note text);
        GRANT INSERT ON public.audit_t TO alice;
        CREATE TABLE public.main_t (id int8 PRIMARY KEY);
        GRANT INSERT ON public.main_t TO bob;
        "#
      ),
    )
    .await?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    exec_all(
      &mut alice,
      r#"
      CREATE FUNCTION alice_s.log_trg() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
      BEGIN
        INSERT INTO public.audit_t (id, note) VALUES (NEW.id, 'fired');
        RETURN NEW;
      END
      $$;
      "#,
    )
    .await?;
    exec_all(
      &mut admin,
      "CREATE TRIGGER main_log AFTER INSERT ON public.main_t FOR EACH ROW EXECUTE FUNCTION alice_s.log_trg();",
    )
    .await?;
    let mut bob = session(&f.engine, &f.auth, org, "bob").await?;
    exec_all(&mut bob, "INSERT INTO public.main_t VALUES (1);").await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT count(*) FROM public.audit_t;")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn merge_rejects_generated_always_target() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let f = build("rev07f3e2a_merge").await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      "CREATE TABLE public.mt (id int8 PRIMARY KEY, val text, doubled int8 GENERATED ALWAYS AS (id * 2) STORED);",
    )
    .await?;
    assert_eq!(
      exec_err(
        &mut admin,
        "MERGE INTO public.mt t USING (VALUES (5, 'x', 10)) AS s(id, val, doubled) ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, val, doubled) VALUES (s.id, s.val, s.doubled);",
      )
      .await?,
      "428C9"
    );
    exec_all(&mut admin, "INSERT INTO public.mt (id, val) VALUES (1, 'row');").await?;
    assert_eq!(
      exec_err(
        &mut admin,
        "MERGE INTO public.mt t USING (VALUES (1)) AS s(id) ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET doubled = 9;",
      )
      .await?,
      "428C9"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn mixed_pl_and_sql_overload_and_missing_default_schema() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_overload";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      r#"
      CREATE TABLE public.mixed_src (id int8 PRIMARY KEY, val text);
      INSERT INTO public.mixed_src VALUES (1, 'sql-value');
      CREATE FUNCTION public.mixed(a int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN a + 1; END $$;
      CREATE FUNCTION public.mixed(a text) RETURNS text LANGUAGE sql AS $$
        SELECT val FROM public.mixed_src WHERE id = 1
      $$;
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT public.mixed(1);").await?.as_deref(),
      Some("2")
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT public.mixed('ignored');")
        .await?
        .as_deref(),
      Some("sql-value")
    );
    exec_all(&mut admin, "SET search_path = no_such_schema;").await?;
    assert_eq!(
      exec_err(
        &mut admin,
        "CREATE FUNCTION unqualified_pl() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;",
      )
      .await?,
      "3F000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn definer_owner_out_of_database_and_expired_are_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let org = "rev07f3e2a_owner_scope";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      &format!(
        r#"{ROLE_SETUP}
        CREATE ROLE cross_u LOGIN PASSWORD 'p';
        CREATE ROLE expired_u LOGIN PASSWORD 'p';
        GRANT CONNECT ON DATABASE main_db TO cross_u, expired_u;
        CREATE TABLE public.secret_t (id int8 PRIMARY KEY, val text);
        INSERT INTO public.secret_t VALUES (1, 'visible');
        CREATE FUNCTION public.scoped() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
        DECLARE
          v text;
        BEGIN
          SELECT val INTO v FROM public.secret_t WHERE id = 1;
          RETURN v;
        END
        $$;
        "#
      ),
    )
    .await?;
    let store = f.engine.org_store().map_err(|err| err.to_string())?;
    let budget = TimeoutBudget::empty();
    let mut cross = store
      .get_role_by_name(f.org_id, EngineKind::Pg, "cross_u", budget)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("cross_u missing")?;
    cross.allowed_db_id = Some(DatabaseId::new(f.db_id.get().wrapping_add(1)));
    f.engine
      .alter_role_budget(&cross, budget)
      .await
      .map_err(|err| err.to_string())?;
    let mut expired = store
      .get_role_by_name(f.org_id, EngineKind::Pg, "expired_u", budget)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("expired_u missing")?;
    expired.valid_until_us = Some(1);
    f.engine
      .alter_role_budget(&expired, budget)
      .await
      .map_err(|err| err.to_string())?;
    let mut carol = session(&f.engine, &f.auth, org, "carol").await?;
    exec_all(
      &mut admin,
      "ALTER FUNCTION public.scoped() OWNER TO cross_u;",
    )
    .await?;
    assert_eq!(
      exec_err(&mut carol, "SELECT public.scoped();").await?,
      "42501"
    );
    exec_all(
      &mut admin,
      "ALTER FUNCTION public.scoped() OWNER TO expired_u;",
    )
    .await?;
    assert_eq!(
      exec_err(&mut carol, "SELECT public.scoped();").await?,
      "28000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
