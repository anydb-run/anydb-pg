//! Acceptance coverage for r10p9: plan cache invalidation completeness across
//! CDC metadata invalidations and search_path shadowing DDL.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::CapMask;
use hio::MockRuntime;
use support::SimEngine;

use crate::{
  cdc::scalar,
  simple::{exec, try_exec},
  support, watch,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

#[test]
fn cdc_metadata_changes_invalidate_peer_plans_for_rls_trigger_view_and_revoke() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, admin_role) = node_a
      .seed("r10p9_rls", "r10p9_db", "admin", TimeoutCeiling::default())
      .await?;
    let admin_auth = try_auth_lookup(org.clone(), db.clone(), admin_role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut admin_a = EmbedSqlSession::new(Rc::clone(&node_a), admin_auth.clone());

    let reader_role = node_a
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "reader",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let reader_auth = try_auth_lookup(org.clone(), db.clone(), reader_role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity;

    exec(
      &mut admin_a,
      "CREATE TABLE t (id int8 PRIMARY KEY, v text);
       INSERT INTO t VALUES (1, 'one');
       ALTER TABLE t ENABLE ROW LEVEL SECURITY;
       CREATE POLICY p_allow ON t FOR SELECT USING (true);
       GRANT CONNECT ON DATABASE r10p9_db TO reader;
       GRANT USAGE ON SCHEMA public TO reader;
       GRANT SELECT, UPDATE ON t TO reader;",
    )
    .await?;

    exec(
      &mut admin_a,
      "CREATE TABLE upd_t (id int8 PRIMARY KEY, v text);
       INSERT INTO upd_t VALUES (1, 'seed');
       CREATE TABLE audit_t (msg text);",
    )
    .await?;

    exec(
      &mut admin_a,
      "CREATE VIEW view_t AS SELECT 1 AS x;",
    )
    .await?;

    let _ = watch::drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let mut admin_b = EmbedSqlSession::new(Rc::clone(&node_b), admin_auth);
    let mut reader_b = EmbedSqlSession::new(Rc::clone(&node_b), reader_auth);

    // Warm the shared cache and a session prepared plan on node B.
    assert_eq!(
      scalar(&exec(&mut reader_b, "SELECT v FROM t WHERE id = 1").await?),
      "one"
    );
    exec(&mut reader_b, "PREPARE p_t AS SELECT v FROM t WHERE id = 1").await?;
    assert_eq!(scalar(&exec(&mut reader_b, "EXECUTE p_t").await?), "one");

    // Warm the fast point-update plan before the trigger exists.
    exec(
      &mut admin_b,
      "UPDATE upd_t SET v = 'warm' WHERE id = 1",
    )
    .await?;

    // Warm the cached constant view plan.
    assert_eq!(scalar(&exec(&mut admin_b, "SELECT x FROM view_t").await?), "1");

    // Node A changes RLS, trigger, and view metadata without bumping table
    // versions; node B must rebind affected plans after the CDC batch.
    exec(
      &mut admin_a,
      "CREATE POLICY p_deny ON t AS RESTRICTIVE FOR SELECT USING (false);
       CREATE FUNCTION audit_upd() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_t (msg) VALUES (NEW.v); RETURN NEW; END $$;
       CREATE TRIGGER upd_audit BEFORE UPDATE ON upd_t FOR EACH ROW EXECUTE FUNCTION audit_upd();
       CREATE OR REPLACE VIEW view_t AS SELECT 2 AS x;",
    )
    .await?;
    for (_, ev) in watch::drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }

    assert_eq!(
      scalar(&exec(&mut reader_b, "SELECT v FROM t WHERE id = 1").await?),
      "",
      "restrictive RLS policy must invalidate a cached peer plan"
    );
    assert_eq!(
      scalar(&exec(&mut reader_b, "EXECUTE p_t").await?),
      "",
      "restrictive RLS policy must invalidate a prepared peer plan"
    );

    exec(
      &mut admin_b,
      "UPDATE upd_t SET v = 'after' WHERE id = 1",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut admin_b, "SELECT count(*) FROM audit_t").await?),
      "1",
      "new trigger must invalidate the cached fast update plan"
    );
    assert_eq!(
      scalar(&exec(&mut admin_b, "SELECT x FROM view_t").await?),
      "2",
      "replaced view must invalidate the cached view plan"
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn revoke_role_cdc_invalidates_cached_plan_on_peer() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, admin_role) = node_a
      .seed(
        "r10p9_rev",
        "r10p9_rev_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let admin_auth = try_auth_lookup(org.clone(), db.clone(), admin_role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut admin_a = EmbedSqlSession::new(Rc::clone(&node_a), admin_auth);

    exec(&mut admin_a, "CREATE ROLE reader_group NOLOGIN;").await?;
    let bob_role = node_a
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "bob",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let bob_auth = try_auth_lookup(org.clone(), db.clone(), bob_role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    exec(
      &mut admin_a,
      "CREATE TABLE secret (id int8 PRIMARY KEY, v text);
       INSERT INTO secret VALUES (1, 'hidden');
       GRANT CONNECT ON DATABASE r10p9_rev_db TO reader_group, bob;
       GRANT USAGE ON SCHEMA public TO reader_group;
       GRANT SELECT ON secret TO reader_group;
       GRANT reader_group TO bob;",
    )
    .await?;
    let _ = watch::drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let mut bob_b = EmbedSqlSession::new(Rc::clone(&node_b), bob_auth);
    assert_eq!(
      scalar(&exec(&mut bob_b, "SELECT v FROM secret WHERE id = 1").await?),
      "hidden"
    );

    exec(&mut admin_a, "REVOKE reader_group FROM bob;").await?;
    for (_, ev) in watch::drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    let err = try_exec(&mut bob_b, "SELECT v FROM secret WHERE id = 1")
      .await
      .expect_err("revoked role membership must invalidate the cached peer plan");
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn search_path_shadow_table_invalidates_cached_select_and_prepare() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let node = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = node
      .seed(
        "r10p9_shadow",
        "r10p9_shadow_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&node), auth);

    exec(
      &mut session,
      "CREATE SCHEMA s1;
       CREATE TABLE t (x int8);
       INSERT INTO t VALUES (1);
       SET search_path TO s1, public;",
    )
    .await?;
    assert_eq!(scalar(&exec(&mut session, "SELECT x FROM t").await?), "1");
    exec(&mut session, "PREPARE p_t AS SELECT x FROM t").await?;
    assert_eq!(scalar(&exec(&mut session, "EXECUTE p_t").await?), "1");

    exec(
      &mut session,
      "CREATE TABLE s1.t (x int8);
       INSERT INTO s1.t VALUES (2);",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut session, "SELECT x FROM t").await?),
      "2",
      "new shadowing table must invalidate a cached SELECT plan"
    );
    assert_eq!(
      scalar(&exec(&mut session, "EXECUTE p_t").await?),
      "2",
      "new shadowing table must invalidate a cached prepared plan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn search_path_shadow_temp_table_invalidates_cached_select() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let node = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = node
      .seed(
        "r10p9_shadow_temp",
        "r10p9_shadow_temp_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&node), auth);
    session.set_backend_pid(4242);

    exec(
      &mut session,
      "CREATE SCHEMA s1;
       CREATE TEMP TABLE keep_temp (x int8);
       SELECT set_config('search_path', 's1, public', false);
       CREATE TABLE public.t (x int8);
       INSERT INTO public.t VALUES (1);",
    )
    .await?;
    assert_eq!(scalar(&exec(&mut session, "SELECT x FROM t").await?), "1");

    exec(
      &mut session,
      "CREATE TEMP TABLE t (x int8);
       INSERT INTO t VALUES (3);",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut session, "SELECT x FROM t").await?),
      "3",
      "new shadowing temporary table must invalidate the cached SELECT plan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn peer_new_shadow_table_invalidates_cached_select() -> TestResult {
  rt()?.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, role) = node_a
      .seed(
        "r10p9_peer_shadow",
        "r10p9_peer_shadow_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
    exec(
      &mut session_a,
      "CREATE SCHEMA s1;
       CREATE TABLE t (x int8);
       INSERT INTO t VALUES (1);",
    )
    .await?;
    let _ = watch::drain_after_commit(&mut instance).await?;

    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
    exec(&mut session_b, "SET search_path TO s1, public").await?;
    assert_eq!(scalar(&exec(&mut session_b, "SELECT x FROM t").await?), "1");

    exec(
      &mut session_a,
      "CREATE TABLE s1.t (x int8);
       INSERT INTO s1.t VALUES (2);",
    )
    .await?;
    for (_, ev) in watch::drain_after_commit(&mut instance).await? {
      let _ = node_b.apply_invalidation(ev);
    }
    assert_eq!(
      scalar(&exec(&mut session_b, "SELECT x FROM t").await?),
      "2",
      "peer-created shadow table must invalidate the cached SELECT plan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
