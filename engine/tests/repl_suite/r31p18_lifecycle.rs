use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation, engine::subscription_state_key};
use anydb_pg_proto::SqlSessionSpi;
use hio::Runtime;
use hio_exec::sleep;
use hio_sync::AbortSource;

use super::*;
use crate::support::{self, SimEngine};

/// Waits until the distributed subscription lease of `pg_oid` is visible.
async fn wait_sub_lease(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
) -> Result<bool, Box<dyn error::Error>> {
  for _ in 0..80 {
    let lease = engine
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    if lease.is_some() {
      return Ok(true);
    }
    sleep(Duration::from_millis(10)).await;
  }
  Ok(false)
}

/// Waits until the distributed subscription lease is gone.
async fn wait_sub_lease_gone(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
) -> Result<bool, Box<dyn error::Error>> {
  for _ in 0..80 {
    let lease = engine
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    if lease.is_none() {
      return Ok(true);
    }
    sleep(Duration::from_millis(10)).await;
  }
  Ok(false)
}

fn subscription_oid(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Option<u32> {
  engine
    .probe()
    .dir
    .borrow()
    .subscription_li(org_id, db_id)
    .find(|entry| entry.name == name)
    .map(|entry| entry.pg_oid)
}

fn subscription_state_keys(org_id: OrgId, db_id: DatabaseId, pg_oid: u32) -> Vec<Vec<u8>> {
  let sync_key = subscription_state_key(org_id, db_id, pg_oid);
  let mut pending = sync_key.clone();
  pending.extend_from_slice(b"pend");
  let mut copy = sync_key.clone();
  copy.extend_from_slice(b"copy");
  copy.extend_from_slice(&6_u32.to_be_bytes());
  copy.extend_from_slice(b"public");
  copy.extend_from_slice(&4_u32.to_be_bytes());
  copy.extend_from_slice(b"tbl1");
  vec![sync_key, pending, copy]
}

#[test]
fn r31p18_restart_reconciles_enabled_subscriptions_and_acquires_lease() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine
      .seed(
        "r31p18_restart",
        "r31p18_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_restart \
       CONNECTION 'host=127.0.0.1 port=1 user=repl dbname=postgres' \
       PUBLICATION pub_restart WITH (create_slot = false, copy_data = false)",
    )
    .await?;
    let pg_oid = subscription_oid(&engine, org_id, db_id, "sub_restart")
      .ok_or("missing persisted subscription entry")?;
    assert!(
      wait_sub_lease(&engine, org_id, db_id, pg_oid).await?,
      "the first engine must acquire the subscription lease"
    );
    let old_owner = engine
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?
      .ok_or("missing first subscription lease")?
      .owner_id;

    engine.stop_all_subscription();
    assert!(
      wait_sub_lease_gone(&engine, org_id, db_id, pg_oid).await?,
      "stopping the worker must release the subscription lease"
    );
    let backend = engine.backend.clone();
    drop(session);
    drop(engine);

    let restarted = Rc::new(EngineCtx::from_backend(backend, &cfg)?);
    restarted
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(
      subscription_oid(&restarted, org_id, db_id, "sub_restart").is_some(),
      "the restarted engine must reload the enabled subscription"
    );
    assert!(
      wait_sub_lease(&restarted, org_id, db_id, pg_oid).await?,
      "the restarted engine must auto-start the subscription worker"
    );
    let new_lease = restarted
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?
      .ok_or("missing restarted subscription lease")?;
    assert_ne!(
      new_lease.owner_id, old_owner,
      "each worker run must acquire a new lease generation"
    );
    assert!(
      !restarted
        .probe()
        .kv
        .release_sub_lease(
          org_id.get(),
          db_id.get(),
          u64::from(pg_oid),
          old_owner,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?,
      "an old lease owner must not release its successor generation"
    );
    let still_live = restarted
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?
      .ok_or("successor lease must survive stale release")?;
    assert_eq!(still_live.owner_id, new_lease.owner_id);
    Ok(())
  })
}

#[test]
fn r31p18_cross_core_drop_stops_worker_cleans_state_and_reports_missing() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine_a = Rc::new(support::mock_engine(&cfg)?);
    let (org, database, role) = engine_a
      .seed(
        "r31p18_drop",
        "r31p18_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth.clone());
    run_sql(
      &mut session_a,
      "CREATE SUBSCRIPTION sub_cross \
       CONNECTION 'host=127.0.0.1 port=1 user=repl dbname=postgres' \
       PUBLICATION pub_cross WITH (create_slot = false, copy_data = false)",
    )
    .await?;
    let pg_oid = subscription_oid(&engine_a, org_id, db_id, "sub_cross")
      .ok_or("missing subscription entry on owner core")?;
    assert!(
      wait_sub_lease(&engine_a, org_id, db_id, pg_oid).await?,
      "owner core must hold the subscription lease"
    );
    let state_keys = subscription_state_keys(org_id, db_id, pg_oid);
    for key in &state_keys {
      engine_a
        .probe()
        .kv
        .put_raw(key, b"state", TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?;
    }

    let engine_b = Rc::new(engine_a.clone_node(&cfg)?);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth);
    session_b
      .execute_simple(
        "DROP SUBSCRIPTION sub_cross",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;

    for key in &state_keys {
      assert!(
        engine_b
          .probe()
          .kv
          .get_raw(key, TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?
          .is_none(),
        "DROP SUBSCRIPTION must remove sync, pending and copy cursor rows"
      );
    }
    assert!(
      wait_sub_lease_gone(&engine_b, org_id, db_id, pg_oid).await?,
      "cross-core DROP must release the owner lease"
    );

    // Deliver the committed catalog invalidation the same way the CDC watcher
    // does on the old owner core, then confirm the worker never reacquires.
    let _ = engine_a.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(100),
    ));
    sleep(Duration::from_millis(80)).await;
    assert!(
      engine_a
        .probe()
        .kv
        .get_sub_lease(
          org_id.get(),
          db_id.get(),
          u64::from(pg_oid),
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .is_none(),
      "the stopped worker must not reacquire the dropped subscription lease"
    );
    for key in &state_keys {
      assert!(
        engine_a
          .probe()
          .kv
          .get_raw(key, TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?
          .is_none(),
        "a stopped worker must not recreate dropped subscription state"
      );
    }
    assert!(
      subscription_oid(&engine_a, org_id, db_id, "sub_cross").is_none(),
      "the CDC reconcile must remove the dropped generation from the directory"
    );

    let missing = session_b
      .execute_simple(
        "DROP SUBSCRIPTION sub_missing",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await;
    let diag = missing.err().ok_or("missing subscription must fail")?;
    assert_eq!(diag.sqlstate, "42704");
    let if_exists = session_b
      .execute_simple(
        "DROP SUBSCRIPTION IF EXISTS sub_missing",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await;
    assert!(
      if_exists.is_ok(),
      "IF EXISTS must suppress the missing error"
    );
    Ok(())
  })
}
