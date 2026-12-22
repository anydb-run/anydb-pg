//! Regression tests for delayed `DatabaseDropped` invalidations arriving
//! after a same-name database is recreated under a fresh generation id.

use std::{pin::pin, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation, engine::seed_id,
};
use anydb_runtime::AnyDbConfig;
use auth::login;
use execute::exec_all;
use hio::MockRuntime;
use poll::{poll_once, poll_ready};

use crate::{auth, execute, poll, support};

type TestResult = Result<(), String>;

async fn setup_recreated_site_db(
  org_name: &str,
) -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    OrgId,
    DatabaseId,
    Tso,
    PgOrgAuth<ScopedMemKvStore>,
  ),
  String,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, .., admin_role) = engine
    .seed(org_name, "postgres", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let org_id = org.org_id;
  let db_id = DatabaseId::new(seed_id(&format!("{}.db", org_id.get()), "site$0"));

  let initial = engine
    .create_database(org_id, "site$0", admin_role.role_id)
    .await
    .map_err(|e| e.to_string())?;
  assert_eq!(initial.db_id, db_id);
  let drop_ts = engine
    .probe()
    .kv
    .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
    .await
    .map_err(|e| e.to_string())?;
  engine.probe().dir.borrow_mut().drop_database(org_id, db_id);
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::DatabaseDropped { org_id, db_id },
    drop_ts,
  ));

  let recreated = engine
    .create_database(org_id, "site$0", admin_role.role_id)
    .await
    .map_err(|e| e.to_string())?;
  assert_ne!(recreated.db_id, db_id);
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name)).map_err(|e| e.to_string())?;
  Ok((engine, org_id, recreated.db_id, drop_ts, auth))
}

#[test]
fn stale_database_dropped_after_recreate_keeps_public_schema() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, drop_ts, auth) =
      setup_recreated_site_db("drop_recreate_keep").await?;
    let site_id = login(&auth, "drop_recreate_keep", "admin", "site$0").await?;
    let mut site_sess = EmbedSqlSession::new(Rc::clone(&engine), site_id);
    // The server opener loads the database scope after SCRAM; a direct test
    // session performs the same deferred load before its first statement.
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert!(engine.db_loaded(org_id, db_id));

    // Delayed CDC DatabaseDropped from before recreation arrives mid-DDL.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));

    assert!(engine.db_loaded(org_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org_id, db_id, "public")
        .is_some(),
      "stale DatabaseDropped must not evict public schema of recreated DB"
    );
    exec_all(
      &mut site_sess,
      "CREATE TABLE t1(id bigint PRIMARY KEY);
       CREATE FUNCTION fn1() RETURNS bigint LANGUAGE sql AS $$ SELECT 7 $$;",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn stale_database_dropped_during_inflight_reload_allows_recreated_db() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, drop_ts, _auth) =
      setup_recreated_site_db("drop_recreate_inflight").await?;
    // Simulate a worker core that saw the drop (or starts cold) and loads the recreated DB.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      drop_ts,
    ));
    let mut load = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(load.as_mut()).await.is_pending());

    // Delayed DatabaseDropped (drop_ts < read_ts of recreated load) arrives mid-load.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      drop_ts,
    ));
    assert!(poll_ready(load.as_mut()).await.map_err(|e| e.to_string())?);
    assert!(engine.db_loaded(org_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(org_id, db_id, "public")
        .is_some(),
      "post-drop snapshot with read_ts > drop_ts must publish public schema"
    );
    Ok(())
  })
}

#[test]
fn newer_database_dropped_still_evicts_and_blocks_resurrection() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, org_id, db_id, _old_drop_ts, auth) =
      setup_recreated_site_db("drop_recreate_real").await?;
    let site_id = login(&auth, "drop_recreate_real", "admin", "site$0").await?;
    let mut site_sess = EmbedSqlSession::new(Rc::clone(&engine), site_id);
    exec_all(&mut site_sess, "CREATE TABLE items(id bigint PRIMARY KEY)").await?;

    let pre_drop_gen = engine.db_inv_gen(org_id, db_id);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(pre_drop_gen + 10),
    ));
    let mut stale_load = pin!(engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(stale_load.as_mut()).await.is_pending());

    let newer_drop_ts = engine
      .probe()
      .kv
      .delete_database_ts(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { org_id, db_id },
      newer_drop_ts,
    ));
    assert!(!engine.db_loaded(org_id, db_id));
    let _ = poll_ready(stale_load.as_mut())
      .await
      .map_err(|e| e.to_string())?;
    assert!(!engine.db_loaded(org_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "items")
        .is_none(),
      "pre-drop snapshot with read_ts <= drop_ts must not resurrect dropped DB"
    );
    Ok(())
  })
}
