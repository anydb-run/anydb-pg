//! Regression tests ensuring owner/ACL DDL statements reload evicted
//! per-DB metadata (`dir`, `tier2`, `acl`) across internal `.await` points.

use std::{pin::pin, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation};
use anydb_pg_proto::SqlSessionSpi;
use auth::login;
use hio::{MockRuntime, join};
use hio_exec::sleep;
use hio_sync::AbortSource;
use poll::{poll_once, poll_ready};
use statement::{cell_str, exec_all, sql};
use support::SimEngine;

use crate::{auth, poll, statement, support};

type TestResult = Result<(), String>;

/// Applies a non-drop database invalidation and asserts the resident view stays
/// readable until the next entry point replaces it atomically.
fn evict_db(engine: &EngineCtx<ScopedMemKvStore>, org_id: OrgId, db_id: DatabaseId) {
  let before = engine.db_inv_gen(org_id, db_id);
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::Database { org_id, db_id },
    Tso::new(100),
  ));
  assert!(
    !engine.db_loaded(org_id, db_id),
    "a non-drop invalidation must mark the database stale"
  );
  assert!(
    engine.db_inv_gen(org_id, db_id) > before,
    "a non-drop invalidation must advance the invalidation generation"
  );
  let dir = engine.probe().dir.borrow();
  assert!(
    dir.database_meta(org_id, db_id).is_some(),
    "a non-drop invalidation must keep the resident database descriptor"
  );
  assert!(
    dir.table(org_id, db_id, "items").is_some(),
    "a non-drop invalidation must keep resident tables readable"
  );
}

#[test]
fn database_invalidation_keeps_resident_view_until_atomic_reload() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed("ddl_inv_res", "app_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth =
      PgOrgAuth::new(Rc::clone(&engine), 0, Some("ddl_inv_res")).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "ddl_inv_res", "admin", "app_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE TABLE items(id bigint PRIMARY KEY);
       CREATE SEQUENCE items_seq;
       CREATE FUNCTION uid_get() RETURNS bigint LANGUAGE sql AS $$ SELECT 42 $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT uid_get()").await?,
      Some(String::from("42"))
    );

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .sequence_in(
          OrgId::new(org.tenant_id),
          db.db_id,
          SchemaId::new(1),
          "items_seq"
        )
        .is_some(),
      "a non-drop invalidation must keep the resident sequence cache"
    );
    assert!(
      engine
        .tier2
        .sql_function(OrgId::new(org.tenant_id), db.db_id, "uid_get")
        .is_some(),
      "a non-drop invalidation must keep the resident routine cache"
    );

    assert!(
      engine
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      "the next entry point must reload a stale database"
    );
    assert!(engine.db_loaded(OrgId::new(org.tenant_id), db.db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .sequence_in(
          OrgId::new(org.tenant_id),
          db.db_id,
          SchemaId::new(1),
          "items_seq"
        )
        .is_some(),
      "the atomic reload must leave the sequence resident"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT uid_get()").await?,
      Some(String::from("42"))
    );
    Ok::<(), String>(())
  })
}

#[test]
fn ddl_owner_and_grant_survive_database_eviction() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, ..) = engine
      .seed("ddl_inv_t", "app_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth =
      PgOrgAuth::new(Rc::clone(&engine), 0, Some("ddl_inv_t")).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "ddl_inv_t", "admin", "app_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE ROLE site_rw LOGIN PASSWORD 'pw';
       CREATE ROLE site_ro LOGIN PASSWORD 'pw';
       CREATE TABLE items(id bigint PRIMARY KEY);
       INSERT INTO items VALUES (42);
       CREATE FUNCTION uid_get() RETURNS bigint LANGUAGE sql AS $$ SELECT 42 $$;",
    )
    .await?;

    // Evict DB state and verify every owner/grant DDL path reloads cleanly.
    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "ALTER SCHEMA public OWNER TO site_rw").await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "ALTER TABLE items OWNER TO site_rw").await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "ALTER FUNCTION uid_get() OWNER TO site_rw").await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(
      &mut admin,
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO site_ro",
    )
    .await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(
      &mut admin,
      "GRANT SELECT ON ALL TABLES IN SCHEMA public TO site_ro",
    )
    .await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "GRANT CONNECT ON DATABASE app_db TO site_ro").await?;

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "REASSIGN OWNED BY site_rw TO admin").await?;

    // Verify site_ro retains the granted SELECT privilege on `items`.
    let ro_id = login(&auth, "ddl_inv_t", "site_ro", "app_db").await?;
    let mut ro = EmbedSqlSession::new(Rc::clone(&engine), ro_id);
    assert_eq!(
      cell_str(&mut ro, "SELECT id::text FROM items").await?,
      Some(String::from("42"))
    );

    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "CREATE TABLE temp_owned(id int PRIMARY KEY)").await?;
    exec_all(&mut admin, "ALTER TABLE temp_owned OWNER TO site_rw").await?;
    evict_db(&engine, OrgId::new(org.tenant_id), db.db_id);
    exec_all(&mut admin, "DROP OWNED BY site_rw").await?;
    Ok::<(), String>(())
  })
}

/// Seeds an engine with one org, database and superuser session.
async fn seed_engine(
  org_name: &str,
) -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    OrgId,
    DatabaseId,
    PgOrgAuth<ScopedMemKvStore>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  String,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, ..) = engine
    .seed(org_name, "app_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name)).map_err(|e| e.to_string())?;
  let identity = login(&auth, org_name, "admin", "app_db").await?;
  let admin = EmbedSqlSession::new(Rc::clone(&engine), identity);
  Ok((engine, OrgId::new(org.tenant_id), db.db_id, auth, admin))
}

/// Deletes one database descriptor and every dependent catalog row.
async fn delete_stored_database(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> Result<(), String> {
  engine
    .probe()
    .kv
    .delete_database(org_id, db_id, TimeoutBudget::empty())
    .await
    .map_err(|e| e.to_string())
}

/// Deletes one database from catalog storage and evicts its resident scope.
async fn drop_stored_database(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> Result<(), String> {
  let drop_ts = engine
    .probe()
    .kv
    .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
    .await
    .map_err(|e| e.to_string())?;
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::DatabaseDropped { org_id, db_id },
    drop_ts,
  ));
  Ok(())
}

/// A cold load suspended before publication must observe `All`, `Org` and
/// `Database` invalidations delivered on the same core.
async fn cold_load_invalidation_case(case: u8) -> TestResult {
  // Seed without a login: resolving a session already loads the scope.
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, ..) = engine
    .seed("ddl_inv_cold", "app_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let (org_id, db_id) = (OrgId::new(org.tenant_id), db.db_id);
  assert!(
    !engine.db_loaded(org_id, db_id),
    "the seeded database stays cold"
  );
  let mut load = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
  assert!(
    poll_once(load.as_mut()).await.is_pending(),
    "a cold load must suspend before publishing its snapshot"
  );
  let key = match case {
    0 => InvalidationKey::All,
    1 => InvalidationKey::Org { org_id },
    _ => InvalidationKey::Database { org_id, db_id },
  };
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(key, Tso::new(100)));
  assert!(
    engine.db_inv_gen(org_id, db_id) > 0,
    "an in-flight cold scope must receive the invalidation generation bump"
  );
  assert!(
    poll_ready(load.as_mut()).await.map_err(|e| e.to_string())?,
    "the suspended load still publishes its snapshot"
  );
  assert!(
    !engine.db_loaded(org_id, db_id),
    "an invalidation across the read must keep the scope stale"
  );
  assert!(
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?,
    "the next entry point must reload the stale scope"
  );
  assert!(
    engine.db_loaded(org_id, db_id),
    "the next entry point must observe the latest catalog"
  );
  Ok(())
}

#[test]
fn cold_load_invalidation_keeps_scope_stale() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    for case in 0..3 {
      cold_load_invalidation_case(case).await?;
    }
    Ok(())
  })
}

#[test]
fn dropped_database_during_reload_is_not_resurrected() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, .., mut admin) = seed_engine("ddl_inv_drop").await?;
    exec_all(&mut admin, "CREATE TABLE items(id bigint PRIMARY KEY)").await?;
    assert!(engine.db_loaded(org_id, db_id));

    engine.mark_db_stale(org_id, db_id, 0, None);
    let mut load = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(load.as_mut()).await.is_pending());
    let drop_ts = Tso::new(engine.probe().tso.tso().await.map_err(|e| e.to_string())?);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(!engine.db_loaded(org_id, db_id));
    assert!(
      poll_ready(load.as_mut()).await.map_err(|e| e.to_string())?,
      "the pre-drop storage read still returned a snapshot"
    );
    assert!(!engine.db_loaded(org_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "items")
        .is_none(),
      "an older snapshot must not resurrect a dropped database"
    );
    Ok(())
  })
}

#[test]
fn out_of_order_reload_keeps_the_newer_view() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, .., mut admin) = seed_engine("ddl_inv_order").await?;
    exec_all(&mut admin, "CREATE TABLE items(id bigint PRIMARY KEY)").await?;
    assert!(engine.db_loaded(org_id, db_id));

    // Generation N reads a snapshot before `added` exists, then suspends.
    engine.mark_db_stale(org_id, db_id, 0, None);
    let mut stale = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(stale.as_mut()).await.is_pending());
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(100),
    ));
    exec_all(&mut admin, "CREATE TABLE added(id int)").await?;
    engine.mark_db_stale(org_id, db_id, 0, None);
    assert!(
      engine
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      "the newer generation applies its own snapshot"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "added")
        .is_some(),
      "the newer snapshot owns the resident view"
    );
    assert!(engine.db_loaded(org_id, db_id));

    assert!(
      poll_ready(stale.as_mut())
        .await
        .map_err(|e| e.to_string())?,
      "the older generation still returns its snapshot"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "added")
        .is_some(),
      "an older generation must not roll back the newer view"
    );
    assert!(
      engine.db_loaded(org_id, db_id),
      "an older generation must not clear the newer loaded mark"
    );
    Ok(())
  })
}

#[test]
fn sequence_rename_invalidates_the_old_local_state() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, .., mut admin) = seed_engine("ddl_inv_seq").await?;
    exec_all(
      &mut admin,
      "CREATE SEQUENCE seq_a;
       SELECT nextval('seq_a')",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    assert!(
      engine
        .probe()
        .sequence
        .borrow()
        .last_val(org_id, db_id, schema_id, "seq_a")
        .is_some(),
      "nextval must cache a local counter"
    );
    let pg_oid = engine
      .probe()
      .dir
      .borrow()
      .sequence_in(org_id, db_id, schema_id, "seq_a")
      .ok_or("seq_a missing from the resident view")?
      .meta
      .pg_oid;
    let mut row = engine
      .probe()
      .kv
      .get_seq(
        org_id,
        db_id,
        schema_id,
        u64::from(pg_oid.get()),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?
      .ok_or("seq_a missing from the catalog")?;
    // Rename in storage while keeping the object id and every numeric field.
    row.name = "seq_b".into();
    engine
      .probe()
      .kv
      .put_seq(&row, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .sequence_in(org_id, db_id, schema_id, "seq_b")
        .is_some(),
      "the reload must register the renamed sequence"
    );
    assert!(
      engine
        .probe()
        .sequence
        .borrow()
        .last_val(org_id, db_id, schema_id, "seq_a")
        .is_none(),
      "a rename must invalidate the old local counter"
    );
    Ok(())
  })
}

#[test]
fn evict_db_scope_clears_database_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, auth, mut admin) = seed_engine("ddl_inv_acl").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE grp NOLOGIN;
       CREATE ROLE self_u LOGIN PASSWORD 'pw';
       GRANT grp TO self_u;
       GRANT CONNECT ON DATABASE app_db TO self_u, grp;
       CREATE TABLE items(id int);
       GRANT SELECT ON items TO grp;
       ALTER ROLE self_u IN DATABASE app_db SET role = grp",
    )
    .await?;
    let self_id = login(&auth, "ddl_inv_acl", "self_u", "app_db").await?;
    let mut self_sess = EmbedSqlSession::new(Rc::clone(&engine), self_id);
    assert_eq!(
      cell_str(&mut self_sess, "SELECT current_user")
        .await?
        .as_deref(),
      Some("grp")
    );

    let drop_ts = Tso::new(engine.probe().tso.tso().await.map_err(|e| e.to_string())?);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(org_id, db_id)
        .is_none(),
      "eviction must clear the dropped database scope"
    );
    Ok(())
  })
}

#[test]
fn reload_refreshes_the_database_scoped_role_default() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, auth, mut admin) = seed_engine("ddl_inv_role").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE grp NOLOGIN;
       CREATE ROLE self_u LOGIN PASSWORD 'pw';
       GRANT grp TO self_u;
       GRANT CONNECT ON DATABASE app_db TO self_u, grp;
       ALTER ROLE self_u IN DATABASE app_db SET role = grp",
    )
    .await?;
    let self_id = login(&auth, "ddl_inv_role", "self_u", "app_db").await?;
    let mut self_sess = EmbedSqlSession::new(Rc::clone(&engine), self_id);
    assert_eq!(
      cell_str(&mut self_sess, "SELECT current_user")
        .await?
        .as_deref(),
      Some("grp")
    );

    // A peer removes the persisted default; only a reload can drop the stale
    // in-memory entry of this engine.
    let peer = Rc::new(
      engine
        .clone_core(&AnyDbConfig::default())
        .map_err(|e| e.to_string())?,
    );
    let peer_auth =
      PgOrgAuth::new(Rc::clone(&peer), 0, Some("ddl_inv_role")).map_err(|e| e.to_string())?;
    let peer_identity = login(&peer_auth, "ddl_inv_role", "admin", "app_db").await?;
    let mut peer_admin = EmbedSqlSession::new(Rc::clone(&peer), peer_identity);
    exec_all(
      &mut peer_admin,
      "ALTER ROLE self_u IN DATABASE app_db SET role = none",
    )
    .await?;
    let stale_id = login(&auth, "ddl_inv_role", "self_u", "app_db").await?;
    let mut stale_sess = EmbedSqlSession::new(Rc::clone(&engine), stale_id);
    assert_eq!(
      cell_str(&mut stale_sess, "SELECT current_user")
        .await?
        .as_deref(),
      Some("grp"),
      "the local engine still holds the stale default before reload"
    );

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let fresh_id = login(&auth, "ddl_inv_role", "self_u", "app_db").await?;
    let mut fresh_sess = EmbedSqlSession::new(Rc::clone(&engine), fresh_id);
    assert_eq!(
      cell_str(&mut fresh_sess, "SELECT current_user")
        .await?
        .as_deref(),
      Some("self_u"),
      "a reload must drop a removed database-scoped role default"
    );
    Ok(())
  })
}

#[test]
fn org_database_index_refreshes_after_invalidation() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, ..) = seed_engine("ddl_inv_idx").await?;
    assert!(
      engine
        .ensure_org_dbs_loaded(org_id, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?
    );
    let mut meta = engine
      .probe()
      .kv
      .get_database(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or("seeded database descriptor missing")?;
    meta.name = "renamed_db".into();
    engine
      .probe()
      .kv
      .update_database(org_id, &meta, None, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;

    // A non-drop invalidation drops the residency mark but keeps the stale
    // name index readable until the next refresh.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(100),
    ));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database(org_id, "app_db")
        .is_some(),
      "the stale resident name index survives until the refresh"
    );
    assert!(
      engine
        .ensure_org_dbs_loaded(org_id, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database(org_id, "app_db")
        .is_none(),
      "the refresh must drop the old database name"
    );
    assert_eq!(
      engine.probe().dir.borrow().database(org_id, "renamed_db"),
      Some(db_id)
    );
    Ok(())
  })
}

#[test]
fn call_after_stored_delete_reports_undefined_database() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, .., mut admin) = seed_engine("ddl_inv_call").await?;
    exec_all(
      &mut admin,
      "CREATE PROCEDURE keep_alive() LANGUAGE plpgsql AS $$ BEGIN NULL; END $$",
    )
    .await?;
    drop_stored_database(&engine, org_id, db_id).await?;

    let abort = AbortSource::new();
    let err = sql(
      admin
        .execute_simple("CALL keep_alive()", TimeoutBudget::empty(), &abort.token())
        .await,
    )
    .expect_err("a deleted database must not be reported as a missing procedure");
    assert!(err.contains("3D000"), "unexpected error: {err}");
    assert!(!err.contains("42883"), "unexpected error: {err}");
    Ok::<(), String>(())
  })
}

#[test]
fn routine_host_after_stored_delete_reports_undefined_database() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, auth, mut admin) = seed_engine("ddl_inv_host").await?;
    exec_all(&mut admin, "CREATE TABLE host_probe(id int4 PRIMARY KEY)").await?;

    // The holder keeps the advisory lock so the routine suspends after its
    // host is live but before the dynamic statement runs.
    let holder_id = login(&auth, "ddl_inv_host", "admin", "app_db").await?;
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), holder_id);
    exec_all(&mut holder, "BEGIN; SELECT pg_advisory_xact_lock(90210)").await?;

    let engine_rc = Rc::clone(&engine);
    let routine = async {
      exec_all(
        &mut admin,
        "DO $$ BEGIN PERFORM pg_advisory_lock(90210); EXECUTE 'SELECT 1'; END $$",
      )
      .await
    };
    let deleter = async {
      sleep(Duration::from_millis(20)).await;
      delete_stored_database(&engine_rc, org_id, db_id).await?;
      // Marking the scope stale lets the resumed host re-enter the loader,
      // which finds no stored descriptor and evicts the resident view.
      engine_rc.mark_db_stale(org_id, db_id, 0, None);
      // Rolling back the holder releases the transaction-class lock without
      // touching the deleted catalog.
      exec_all(&mut holder, "ROLLBACK").await?;
      Ok::<(), String>(())
    };
    let (routine_res, drop_res) = join(routine, deleter).await;
    drop_res?;
    let err = routine_res.expect_err("the live routine host must report the deleted database");
    assert!(err.contains("3D000"), "unexpected error: {err}");
    assert!(!err.contains("42883"), "unexpected error: {err}");
    Ok::<(), String>(())
  })
}
