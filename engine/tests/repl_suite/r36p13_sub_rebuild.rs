use core::time::Duration;
use std::{cell::RefCell, error};

use anydb_base::{DatabaseId, LeaseOwnerId, OrgId, Tso};
use anydb_cdc::InvalidationKey;
use anydb_kv::KvError;
use anydb_pg_engine::{
  EngineCtx, RuntimeInvalidation,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use hio::time::sleep;

use super::*;
use crate::support;

type TestResult2<T> = Result<T, Box<dyn error::Error>>;

fn hnsw_relation() -> InboundRelation {
  InboundRelation {
    rel_id: 913,
    nspname: String::from("public"),
    relname: String::from("r36p13_vec"),
    replica_identity: b'd',
    col_li: vec![
      InboundColumn {
        name: String::from("id"),
        flag: COLUMN_FLAG_PART_OF_KEY,
        remote_oid: 20,
        type_modifier: -1,
        sql_type: Some(SqlType::Int8),
        elem_type: None,
      },
      InboundColumn {
        name: String::from("emb"),
        flag: 0,
        remote_oid: 0,
        type_modifier: -1,
        sql_type: Some(SqlType::Vector),
        elem_type: None,
      },
    ],
  }
}

fn vec_row(id: i64, emb: &str) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(emb.as_bytes().to_vec()),
    ],
    binary_li: vec![false, false],
  }
}

async fn wait_lease_owner(
  engine: &EngineCtx<MockTiKvClient>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
) -> TestResult2<Option<LeaseOwnerId>> {
  for _ in 0..120 {
    let lease = engine
      .probe()
      .kv
      .get_sub_lease(
        org_id.get(),
        db_id.get(),
        u64::from(pg_oid),
        TimeoutBudget::empty(),
      )
      .await?;
    if let Some(lease) = lease {
      return Ok(Some(lease.owner_id));
    }
    sleep(Duration::from_millis(10)).await;
  }
  Ok(None)
}

fn subscription_oid(
  engine: &EngineCtx<MockTiKvClient>,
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

#[test]
fn r36p13_pending_reply_loss_meters_usage_and_flushes_hnsw() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36p13_u", "r36p13_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
    run_sql(
      &mut session,
      "CREATE TABLE r36p13_vec (id int8 PRIMARY KEY, emb vector(3))",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX r36p13_hnsw ON r36p13_vec USING hnsw (emb vector_l2_ops)",
    )
    .await?;

    let cluster = engine.sim_cluster().ok_or("missing mock cluster")?;
    cluster.set_one_pc(false);
    let captured = Rc::new(RefCell::new(None));
    let sink_capture = Rc::clone(&captured);
    let key = b"r36p13_pending_sync".to_vec();
    let rel = hnsw_relation();
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      org.org_id,
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth)
    .with_usage_meter(Rc::new(move |_, _, _, delta| {
      *sink_capture.borrow_mut() = Some(delta);
    }))
    .with_subscription_sync(key, SubscriptionSyncState::default());
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &vec_row(1, "[1,0,0]")).await?;
    cluster.inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
    sink.commit(0x20).await?;

    let delta = captured
      .borrow()
      .ok_or("committed pending reply loss must invoke the usage meter")?;
    assert!(
      delta.write_row_cnt > 0 && delta.storage_byte_delta != 0,
      "unexpected usage delta: {delta:?}"
    );
    let rows = run_sql(
      &mut session,
      "SELECT id::text FROM r36p13_vec ORDER BY emb <-> '[1,0,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    sink.abort().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p13_public_ddl_invalidation_keeps_active_subscription_running() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed(
        "r36p13_ddl",
        "r36p13_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION r36p13_sub \
       CONNECTION 'host=127.0.0.1 port=1 user=repl dbname=postgres' \
       PUBLICATION pub_r36p13 WITH (create_slot = false, copy_data = false)",
    )
    .await?;
    let pg_oid =
      subscription_oid(&engine, org_id, db_id, "r36p13_sub").ok_or("missing subscription entry")?;
    let owner = wait_lease_owner(&engine, org_id, db_id, pg_oid)
      .await?
      .ok_or("missing subscription lease")?;
    let schema_id = engine
      .probe()
      .dir
      .borrow()
      .schema(org_id, db_id, "public")
      .ok_or("missing public schema")?
      .schema_id;

    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Schema {
        org_id,
        db_id,
        schema_id,
      },
      Tso::new(100),
    ));
    sleep(Duration::from_millis(80)).await;
    let after_ddl = wait_lease_owner(&engine, org_id, db_id, pg_oid)
      .await?
      .ok_or("schema invalidation dropped the subscription lease")?;
    assert_eq!(
      after_ddl, owner,
      "unrelated public DDL must not restart the active subscription worker"
    );

    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { org_id, db_id },
      Tso::new(110),
    ));
    sleep(Duration::from_millis(80)).await;
    let after_db = wait_lease_owner(&engine, org_id, db_id, pg_oid)
      .await?
      .ok_or("database invalidation dropped the subscription lease")?;
    assert_eq!(
      after_db, owner,
      "differential reconcile must preserve an unchanged active worker"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p13_drop_removes_pending_recovery_row_family() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed(
        "r36p13_drop",
        "r36p13_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION r36p13_drop_sub \
       CONNECTION 'host=127.0.0.1 port=1 user=repl dbname=postgres' \
       PUBLICATION pub_r36p13_drop WITH (create_slot = false, copy_data = false)",
    )
    .await?;
    let pg_oid = subscription_oid(&engine, org_id, db_id, "r36p13_drop_sub")
      .ok_or("missing subscription entry")?;
    let sync_key = subscription_state_key(org_id, db_id, pg_oid);
    let mut recovery_key = sync_key.clone();
    recovery_key.extend_from_slice(b"pusg");
    engine
      .probe()
      .kv
      .put_raw(&recovery_key, b"recovery", TimeoutBudget::empty())
      .await?;
    run_sql(&mut session, "DROP SUBSCRIPTION r36p13_drop_sub").await?;
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&recovery_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP SUBSCRIPTION must delete every suffix under the subscription state key"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
