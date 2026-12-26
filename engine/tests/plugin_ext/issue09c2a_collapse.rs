//! Regression coverage for the scoped lazy catalog and unified advisory locks.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::DatabaseMeta;
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation,
  auth::try_auth_lookup,
};
use anydb_spi_tenant::{CapMask, SessionIdentity, TenantErr as Error};
use auth::{exec, login_with as lookup};
use hio::MockRuntime;
use hio_exec::sleep;
use hipstr::LocalHipStr;
use simple::try_exec;
use support::SimEngine;
use watch::{drain_after_commit, drain_in_order as drain_watch_li};

use crate::{lookup as auth, simple, support, watch};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn query_text(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}

fn session_for(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  auth: &SessionIdentity,
) -> EmbedSqlSession<ScopedMemKvStore> {
  EmbedSqlSession::new(Rc::clone(engine), auth.clone())
}

#[test]
fn org_ddl_leaves_a_peer_org_caches_untouched() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, db_a, role_a) = engine
      .seed("iso_a", "iso_a_db", "iso_a_u", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("iso_b", "iso_b_db", "iso_b_u", TimeoutCeiling::default())
      .await?;
    let mut sess_a = session_for(
      &engine,
      &try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = session_for(
      &engine,
      &try_auth_lookup(org_b.clone(), db_b.clone(), role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(&mut sess_b, "CREATE TABLE b_probe (id int8)").await?;
    exec(&mut sess_b, "INSERT INTO b_probe VALUES (1)").await?;
    exec(&mut sess_a, "CREATE TABLE a_probe (id int8)").await?;

    let org_b_id = OrgId::new(org_b.tenant_id);
    let epoch_b = engine.db_epoch(org_b_id, db_b.db_id);
    let table_b_li = engine
      .probe()
      .dir
      .borrow()
      .table_id_li(org_b_id, db_b.db_id);
    let store_b_li: Vec<_> = engine
      .probe()
      .table_store
      .borrow()
      .keys()
      .copied()
      .collect();
    assert!(engine.db_loaded(org_b_id, db_b.db_id));

    // A single-table DDL of org A must not advance org B's epoch, evict
    // its resident tables, or close its table stores.
    exec(&mut sess_a, "CREATE TABLE a_probe_2 (id int8)").await?;
    assert_eq!(
      engine.db_epoch(org_b_id, db_b.db_id),
      epoch_b,
      "org A must not advance org B's database epoch"
    );
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .table_id_li(org_b_id, db_b.db_id),
      table_b_li,
      "org B's resident tables must survive org A's DDL"
    );
    let after_store_li: Vec<_> = engine
      .probe()
      .table_store
      .borrow()
      .keys()
      .copied()
      .collect();
    assert_eq!(
      after_store_li, store_b_li,
      "org A's DDL must not evict org B's open table stores"
    );
    assert!(
      engine.db_loaded(org_b_id, db_b.db_id),
      "org B must stay loaded"
    );

    // The cached plan and rows of org B keep working without a reload.
    assert_eq!(
      query_text(&mut sess_b, "SELECT count(*) FROM b_probe").await?,
      "1"
    );
    assert_eq!(engine.db_epoch(org_b_id, db_b.db_id), epoch_b);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scoped_reload_preserves_role_defaults_and_extensions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "preserve_t",
        "preserve_db",
        "preserve_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let target = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "preserve_target",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = session_for(&engine, &auth);

    exec(
      &mut session,
      &format!(
        "ALTER ROLE \"{}\" IN DATABASE \"{}\" SET role TO \"{}\"",
        auth.principal_name, auth.db_name, target.name
      ),
    )
    .await?;
    exec(&mut session, "CREATE EXTENSION pg_trgm").await?;
    assert_eq!(
      query_text(
        &mut session,
        "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'"
      )
      .await?,
      "1"
    );

    // A scoped CDC-style reload of exactly this database must preserve the
    // org-wide startup role default and the installed extension.
    engine.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    engine
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    let mut reloaded = session_for(&engine, &auth);
    assert_eq!(
      query_text(&mut reloaded, "SELECT current_user").await?,
      "preserve_target",
      "ALTER ROLE ... IN DATABASE ... SET role must survive a scoped reload"
    );
    assert_eq!(
      query_text(
        &mut reloaded,
        "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'"
      )
      .await?,
      "1",
      "CREATE EXTENSION must survive a scoped reload"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn blocking_shared_advisory_acquire_wakes_without_polling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("wake_t", "wake_db", "wake_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut holder = session_for(&engine, &auth);
    let mut waiter = session_for(&engine, &auth);

    exec(&mut holder, "SELECT pg_advisory_lock_shared(91)").await?;
    assert_eq!(
      query_text(&mut waiter, "SELECT pg_try_advisory_lock(91)").await?,
      "f"
    );

    let release = async {
      sleep(Duration::from_millis(10)).await;
      exec(&mut holder, "SELECT pg_advisory_unlock_shared(91)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let acquire = async {
      exec(&mut waiter, "SELECT pg_advisory_lock(91)").await?;
      exec(&mut waiter, "SELECT pg_advisory_unlock(91)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let (release_res, acquire_res) = hio::join(release, acquire).await;
    release_res?;
    acquire_res?;
    assert_eq!(engine.probe().advisory.held_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn peer_node_advisory_release_wakes_a_separate_process() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    // A separate process shares the cluster but owns its own release signal.
    let node_b = Rc::new(node_a.clone_node(&cfg)?);
    let (org, db, role) = node_a
      .seed("peer_t", "peer_db", "peer_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut holder = session_for(&node_a, &auth);
    let mut waiter = session_for(&node_b, &auth);

    exec(&mut holder, "SELECT pg_advisory_lock(71)").await?;
    // Start the driver from a quiet feed so only the release can wake the peer.
    let _ = drain_after_commit(&mut instance).await?;

    let done = Rc::new(Cell::new(false));
    let acquire = {
      let done = Rc::clone(&done);
      async move {
        exec(&mut waiter, "SELECT pg_advisory_lock(71)").await?;
        exec(&mut waiter, "SELECT pg_advisory_unlock(71)").await?;
        done.set(true);
        Ok::<(), Box<dyn error::Error>>(())
      }
    };
    let release = async {
      sleep(Duration::from_millis(10)).await;
      exec(&mut holder, "SELECT pg_advisory_unlock(71)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let drive = async {
      for _ in 0..500 {
        instance.infra_tick().await?;
        let batch = drain_watch_li(&instance);
        let applied = !batch.is_empty();
        for (_, event) in batch {
          let _ = node_b.apply_invalidation(event);
        }
        if done.get() && !applied {
          break;
        }
        sleep(Duration::from_millis(1)).await;
      }
      Ok::<(), Box<dyn error::Error>>(())
    };
    let (release_res, (acquire_res, drive_res)) =
      hio::join(release, hio::join(acquire, drive)).await;
    release_res?;
    acquire_res?;
    drive_res?;
    assert!(
      done.get(),
      "the peer must wake from the CDC notification after the release"
    );
    assert_eq!(node_a.probe().advisory.held_cnt(), 0);
    assert_eq!(node_b.probe().advisory.held_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn database_allow_connections_false_reaches_peer_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let node_a = instance.engine_handle();
    let (org, db, role) = node_a
      .seed("conn_t", "conn_db", "conn_u", TimeoutCeiling::default())
      .await?;
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    let auth = PgOrgAuth::new(Rc::clone(&node_b), Some("conn_t"));
    // Consume the bootstrap stream first, so only the ALTER below can invalidate
    // the peer snapshot primed by the next login.
    let _ = drain_after_commit(&mut instance).await?;

    // A successful login primes B's org snapshot.
    let _ = lookup(&auth, "conn_u", "conn_db", "conn_t").await?;

    let mut session_a = session_for(
      &node_a,
      &try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut session_a,
      "ALTER DATABASE \"conn_db\" ALLOW_CONNECTIONS = false",
    )
    .await?;
    let event_li = drain_after_commit(&mut instance).await?;
    for (_, event) in &event_li {
      let _ = node_b.apply_invalidation(event.clone());
    }

    let err = lookup(&auth, "conn_u", "conn_db", "conn_t")
      .await
      .expect_err("the peer login must observe ALLOW_CONNECTIONS = false");
    assert!(matches!(err, Error::PermissionDenied));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sibling_database_survives_one_database_lazy_load() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db_a, role) = engine
      .seed("sib_t", "sib_a", "sib_u", TimeoutCeiling::default())
      .await?;
    let _db_b = engine
      .ensure_database(OrgId::new(org.tenant_id), "sib_b", role.role_id)
      .await?;

    // Drop the org view without touching the per-database load state, so the
    // next statement loads exactly one database before listing the org.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org.tenant_id),
      },
      Tso::new(1),
    ));

    let mut session = session_for(
      &engine,
      &try_auth_lookup(org, db_a, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let out = try_exec(
      &mut session,
      "SELECT datname FROM pg_database ORDER BY datname",
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let name_li: Vec<String> = out
      .row_li
      .iter()
      .filter_map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_ref())
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
      })
      .collect();
    assert!(name_li.iter().any(|name| name == "sib_a"));
    assert!(
      name_li.iter().any(|name| name == "sib_b"),
      "loading one database must still list its sibling: {name_li:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn local_catalog_bump_advances_the_schema_proof() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let fence = anydb_catalog::SchemaFence {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(7),
      version: 0,
    };
    engine.record_schema_fence_verified(&fence, Instant::now());
    assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));

    // The issuing core applies its own invalidation, so a stale retry inside
    // the lease window can no longer pass the local proof.
    engine.bump_catalog_epoch(fence.org_id, fence.db_id, None);
    assert!(
      !engine.is_schema_fence_fresh(&fence, Instant::now()),
      "a local catalog bump must raise the local schema floor"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn org_invalidation_keeps_resident_objects_until_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("tinv_t", "tinv_db", "tinv_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = session_for(&engine, &auth);

    exec(&mut session, "CREATE TABLE keep_tbl (id int8)").await?;
    exec(&mut session, "INSERT INTO keep_tbl VALUES (42)").await?;
    let table_id_li = engine
      .probe()
      .dir
      .borrow()
      .table_id_li(OrgId::new(org.tenant_id), db.db_id);

    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org.tenant_id),
      },
      Tso::ZERO,
    ));
    assert!(
      !engine.db_loaded(OrgId::new(org.tenant_id), db.db_id),
      "an org invalidation must mark the resident databases stale"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database_meta(OrgId::new(org.tenant_id), db.db_id)
        .is_some(),
      "an org invalidation must keep the resident database descriptor"
    );
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .table_id_li(OrgId::new(org.tenant_id), db.db_id),
      table_id_li,
      "an org invalidation must keep resident object rows readable"
    );

    let reloaded = engine
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    assert!(reloaded, "a stale database must reload on the next entry");
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .database_name(OrgId::new(org.tenant_id), db.db_id),
      Some("tinv_db")
    );
    assert_eq!(
      engine
        .probe()
        .dir
        .borrow()
        .table_id_li(OrgId::new(org.tenant_id), db.db_id),
      table_id_li
    );
    assert_eq!(
      query_text(&mut session, "SELECT id FROM keep_tbl").await?,
      "42"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ensure_db_loaded_does_not_mask_sibling_pg_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("dbs_t", "dbs_primary", "dbs_u", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;

    let sibling = DatabaseMeta {
      pg_oid: 77_001,
      db_id: DatabaseId::new(77_001),
      owner_role_id: role.role_id,
      name: LocalHipStr::from("dbs_sibling"),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    };
    engine
      .probe()
      .kv
      .register_database(
        OrgId::new(auth.tenant_id.get()),
        &sibling,
        None,
        TimeoutBudget::empty(),
      )
      .await?;

    // Load only the primary database before querying `pg_database`, mirroring a
    // cold core right after login.
    engine.mark_db_stale(OrgId::new(auth.tenant_id.get()), db.db_id, 0, None);
    engine
      .ensure_db_loaded(
        OrgId::new(auth.tenant_id.get()),
        db.db_id,
        TimeoutBudget::empty(),
      )
      .await?;
    let mut session = session_for(&engine, &auth);
    assert_eq!(
      query_text(
        &mut session,
        "SELECT count(*) FROM pg_database WHERE datname = 'dbs_sibling'"
      )
      .await?,
      "1",
      "pg_database must list sibling databases written by other cores"
    );

    // Dropping the database list cache via invalidation forces a fresh scan.
    let sibling_v2 = DatabaseMeta {
      pg_oid: 77_002,
      db_id: DatabaseId::new(77_002),
      name: LocalHipStr::from("dbs_sibling_v2"),
      ..sibling
    };
    engine
      .probe()
      .kv
      .register_database(
        OrgId::new(auth.tenant_id.get()),
        &sibling_v2,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: sibling_v2.db_id,
      },
      Tso::ZERO,
    ));
    assert_eq!(
      query_text(
        &mut session,
        "SELECT count(*) FROM pg_database WHERE datname = 'dbs_sibling_v2'"
      )
      .await?,
      "1",
      "Database invalidation must refresh the org database list"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
