use core::time::Duration;
use std::{error, io};

use anydb_base::{DatabaseId, LeaseOwnerId, OrgId, RawUsageDelta, Tso};
use anydb_cdc::InvalidationKey;
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KvError;
use anydb_kv_mock::MockCluster;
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

fn pending_recovery_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = sync_key.to_vec();
  key.extend_from_slice(b"pusg");
  key
}

fn encode_pending_commit(start_ts: u64, expected_lsn: u64, expected_raw: &[u8]) -> Vec<u8> {
  encode_pending_commit_full(start_ts, 0, expected_lsn, None, expected_raw)
}

fn encode_pending_commit_full(
  start_ts: u64,
  before_lsn: u64,
  expected_lsn: u64,
  before_raw: Option<&[u8]>,
  expected_raw: &[u8],
) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(1_u8);
  out.extend_from_slice(&start_ts.to_be_bytes());
  out.extend_from_slice(&before_lsn.to_be_bytes());
  out.extend_from_slice(&expected_lsn.to_be_bytes());
  match before_raw {
    Some(raw) => {
      out.push(1);
      out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
      out.extend_from_slice(raw);
    }
    None => out.push(0),
  }
  out.extend_from_slice(&(expected_raw.len() as u32).to_be_bytes());
  out.extend_from_slice(expected_raw);
  out.push(0);
  out
}

fn encode_pending_recovery(
  pending: &[u8],
  usage: RawUsageDelta,
  had_hnsw: bool,
) -> Vec<u8> {
  let mut out = Vec::with_capacity(5 + pending.len() + 41);
  out.push(1_u8);
  out.extend_from_slice(&(pending.len() as u32).to_be_bytes());
  out.extend_from_slice(pending);
  out.extend_from_slice(&usage.read_row_cnt.to_be_bytes());
  out.extend_from_slice(&usage.write_row_cnt.to_be_bytes());
  out.extend_from_slice(&usage.storage_byte_delta.to_be_bytes());
  out.extend_from_slice(&usage.read_byte.to_be_bytes());
  out.extend_from_slice(&usage.write_byte.to_be_bytes());
  out.push(u8::from(had_hnsw));
  out
}

async fn seed_confirmed_recovery(
  engine: &EngineCtx<MockTiKvClient>,
  key: &[u8],
  applied_lsn: u64,
  usage: RawUsageDelta,
  had_hnsw: bool,
  include_pending: bool,
) -> TestResult2<()> {
  let state = SubscriptionSyncState {
    applied_lsn,
    ..SubscriptionSyncState::default()
  };
  let sync_raw = state.encode();
  engine
    .probe()
    .kv
    .put_raw(key, &sync_raw, TimeoutBudget::empty())
    .await?;
  let pending = encode_pending_commit(42, applied_lsn, &sync_raw);
  let recovery = encode_pending_recovery(&pending, usage, had_hnsw);
  if include_pending {
    let mut pending_key = key.to_vec();
    pending_key.extend_from_slice(b"pend");
    engine
      .probe()
      .kv
      .put_raw(&pending_key, &pending, TimeoutBudget::empty())
      .await?;
  }
  engine
    .probe()
    .kv
    .put_raw(
      &pending_recovery_key(key),
      &recovery,
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

#[hio::test]
async fn r36p13_pending_reply_loss_meters_usage() -> io::Result<()> {
  let body: TestResult = async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36p13_u", "r36p13_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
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
    let cluster = engine.sim_cluster().ok_or("missing mock cluster")?;
    cluster.set_one_pc(false);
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
    .with_subscription_sync(key, SubscriptionSyncState::default());
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &vec_row(1, "[1,0,0]")).await?;
    cluster.inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
    sink.commit(0x20).await?;

    let delta = engine.committed_usage(org_id, db_id);
    assert!(
      delta.write_row_cnt > 0 && delta.storage_byte_delta != 0,
      "unexpected usage delta: {delta:?}"
    );
    let rows = run_sql(
      &mut session,
      "SELECT id::text FROM r36p13_vec ORDER BY id LIMIT 1",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    sink.abort().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p13_public_ddl_invalidation_keeps_active_subscription_running() -> io::Result<()> {
  let body: TestResult = async {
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
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p13_drop_removes_pending_recovery_row_family() -> io::Result<()> {
  let body: TestResult = async {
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
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p23_confirmed_commit_recovery_applies_after_restart() -> io::Result<()> {
  let body: TestResult = async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed(
        "r36p23_rec",
        "r36p23_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let auth = auth_lookup(org, database, role).identity.clone();
    let baseline = engine.committed_usage(org_id, db_id);

    let refresh_key = b"r36p23_refresh_sync".to_vec();
    let refresh_usage = RawUsageDelta {
      read_row_cnt: 3,
      write_row_cnt: 4,
      storage_byte_delta: 128,
      read_byte: 11,
      write_byte: 22,
    };
    seed_confirmed_recovery(&engine, &refresh_key, 0x20, refresh_usage, true, true).await?;
    let mut refreshed = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      org_id,
      db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth.clone())
    .with_subscription_sync(refresh_key.clone(), SubscriptionSyncState::default());
    assert_eq!(refreshed.refresh_subscription_sync().await?, Some(0x20));
    let after_refresh = engine.committed_usage(org_id, db_id);
    assert_eq!(
      after_refresh.read_row_cnt - baseline.read_row_cnt,
      refresh_usage.read_row_cnt
    );
    assert_eq!(
      after_refresh.write_row_cnt - baseline.write_row_cnt,
      refresh_usage.write_row_cnt
    );
    assert_eq!(
      after_refresh.storage_byte_delta - baseline.storage_byte_delta,
      refresh_usage.storage_byte_delta
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&refresh_key), TimeoutBudget::empty())
        .await?
        .is_none(),
      "settled recovery row must be removed"
    );

    let begin_key = b"r36p23_begin_sync".to_vec();
    let begin_usage = RawUsageDelta {
      read_row_cnt: 1,
      write_row_cnt: 2,
      storage_byte_delta: 64,
      read_byte: 3,
      write_byte: 4,
    };
    seed_confirmed_recovery(&engine, &begin_key, 0x30, begin_usage, false, false)
      .await?;
    let mut restarted = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      org_id,
      db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth)
    .with_subscription_sync(begin_key.clone(), SubscriptionSyncState::default());
    restarted.begin(1).await?;
    restarted.abort().await?;
    let after_begin = engine.committed_usage(org_id, db_id);
    assert_eq!(
      after_begin.read_row_cnt - after_refresh.read_row_cnt,
      begin_usage.read_row_cnt
    );
    assert_eq!(
      after_begin.write_row_cnt - after_refresh.write_row_cnt,
      begin_usage.write_row_cnt
    );
    assert_eq!(
      after_begin.storage_byte_delta - after_refresh.storage_byte_delta,
      begin_usage.storage_byte_delta
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&begin_key), TimeoutBudget::empty())
        .await?
        .is_none(),
      "begin recovery row must be removed"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

fn pending_commit_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = sync_key.to_vec();
  key.extend_from_slice(b"pend");
  key
}

async fn vector_engine_setup(
  label: &str,
) -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    EmbedSqlSession<MockTiKvClient>,
    OrgId,
    DatabaseId,
    SessionIdentity,
    MockCluster,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed(label, &format!("{label}_db"), "alice", TimeoutCeiling::default())
    .await?;
  let org_id = org.org_id;
  let db_id = database.db_id;
  let auth = auth_lookup(org, database, role).identity.clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
  run_sql(
    &mut session,
    "CREATE TABLE r36p13_vec (id int8 PRIMARY KEY, emb vector(3))",
  )
  .await?;
  let cluster = engine.sim_cluster().ok_or("missing mock cluster")?;
  cluster.set_one_pc(false);
  Ok((engine, session, org_id, db_id, auth, cluster))
}

fn vector_sink(
  engine: &Rc<EngineCtx<MockTiKvClient>>,
  org_id: OrgId,
  db_id: DatabaseId,
  auth: SessionIdentity,
  key: Vec<u8>,
) -> EmbedInboundSink<MockTiKvClient> {
  EmbedInboundSink::new(
    InboundSinkStorage {
      backend: engine.backend.clone(),
    },
    Rc::clone(engine.probe().dir),
    org_id,
    db_id,
    Rc::clone(engine.probe().auto_id),
  )
  .with_tier2(engine.tier2.clone_repl_handle())
  .with_trigger_host(Rc::clone(engine), auth)
  .with_subscription_sync(key, SubscriptionSyncState::default())
}

#[hio::test]
async fn r36p28_reply_loss_recovery_survives_restart() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, org_id, db_id, auth, cluster) =
      vector_engine_setup("r36p28_rec").await?;
    let key = b"r36p28_reply_loss_sync".to_vec();
    let rel = hnsw_relation();
    let mut sink = vector_sink(&engine, org_id, db_id, auth.clone(), key.clone());
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &vec_row(1, "[1,0,0]")).await?;
    sink.commit(0x20).await?;
    let baseline = engine.committed_usage(org_id, db_id);
    sink.begin(1).await?;
    sink.insert(&rel, &vec_row(2, "[0,1,0]")).await?;
    cluster.inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
    cluster.inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
    cluster.inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
    assert!(
      sink.commit(0x20).await.is_err(),
      "the reply loss must remain undetermined after two failed probes"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_commit_key(&key), TimeoutBudget::empty())
        .await?
        .is_some(),
      "pending commit row must be durable before restart"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&key), TimeoutBudget::empty())
        .await?
        .is_some(),
      "pending recovery row must be durable before restart"
    );
    sink.abort().await?;
    drop(sink);

    let mut restarted = vector_sink(&engine, org_id, db_id, auth, key.clone());
    assert_eq!(restarted.refresh_subscription_sync().await?, Some(0x20));
    let after = engine.committed_usage(org_id, db_id);
    assert!(after.write_row_cnt > baseline.write_row_cnt);
    assert_ne!(after.storage_byte_delta, baseline.storage_byte_delta);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&key), TimeoutBudget::empty())
        .await?
        .is_none(),
      "restart recovery must remove the recovery row"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_commit_key(&key), TimeoutBudget::empty())
        .await?
        .is_none(),
      "restart recovery must remove the pending row"
    );
    let rows = run_sql(
      &mut session,
      "SELECT count(*) FROM r36p13_vec",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p28_recovery_without_sync_key_applies_side_effects() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, org_id, db_id, auth, cluster) =
      vector_engine_setup("r36p28_nosync").await?;
    let rel = hnsw_relation();
    let baseline = engine.committed_usage(org_id, db_id);
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      org_id,
      db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth);
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &vec_row(1, "[1,0,0]")).await?;
    cluster.inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
    cluster.inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
    sink.commit(0x20).await?;
    let after = engine.committed_usage(org_id, db_id);
    assert!(
      after.write_row_cnt > baseline.write_row_cnt,
      "side effects must not be skipped without a sync key"
    );
    assert_ne!(after.storage_byte_delta, baseline.storage_byte_delta);
    sink.abort().await?;
    let rows = run_sql(
      &mut session,
      "SELECT id::text FROM r36p13_vec ORDER BY id LIMIT 1",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p28_failed_recovery_delete_can_be_retried_once() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, _session, org_id, db_id, auth, cluster) =
      vector_engine_setup("r36p28_del").await?;
    let key = b"r36p28_delete_sync".to_vec();
    let usage = RawUsageDelta {
      read_row_cnt: 2,
      write_row_cnt: 3,
      storage_byte_delta: 512,
      read_byte: 5,
      write_byte: 7,
    };
    seed_confirmed_recovery(&engine, &key, 0x20, usage, false, true).await?;
    let baseline = engine.committed_usage(org_id, db_id);
    let mut sink = vector_sink(&engine, org_id, db_id, auth, key.clone());
    cluster.inject_prewrite_error(KvError::Conflict);
    assert!(
      sink.refresh_subscription_sync().await.is_err(),
      "the failed recovery delete must surface to the caller"
    );
    let failed = engine.committed_usage(org_id, db_id);
    assert_eq!(failed.write_row_cnt, baseline.write_row_cnt);
    assert_eq!(failed.storage_byte_delta, baseline.storage_byte_delta);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&key), TimeoutBudget::empty())
        .await?
        .is_some(),
      "the recovery row must remain durable after a failed delete"
    );
    assert_eq!(sink.refresh_subscription_sync().await?, Some(0x20));
    let after = engine.committed_usage(org_id, db_id);
    assert_eq!(
      after.read_row_cnt - baseline.read_row_cnt,
      usage.read_row_cnt
    );
    assert_eq!(
      after.write_row_cnt - baseline.write_row_cnt,
      usage.write_row_cnt
    );
    assert_eq!(
      after.storage_byte_delta - baseline.storage_byte_delta,
      usage.storage_byte_delta
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r36p28_probe_confirmed_recovery_applies_when_sync_unchanged() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, _session, org_id, db_id, auth, _cluster) =
      vector_engine_setup("r36p28_unchanged").await?;
    let key = b"r36p28_unchanged_sync".to_vec();
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let start_ts = txn.start_ts();
    txn
      .put(b"r36p28_probe_marker", b"1")
      .map_err(|err| err.to_string())?;
    txn.commit().await.map_err(|err| err.to_string())?;
    let state = SubscriptionSyncState {
      applied_lsn: 0x20,
      ..SubscriptionSyncState::default()
    };
    let sync_raw = state.encode();
    engine
      .probe()
      .kv
      .put_raw(&key, &sync_raw, TimeoutBudget::empty())
      .await?;
    let pending = encode_pending_commit_full(
      start_ts,
      0x20,
      0x20,
      Some(&sync_raw),
      &sync_raw,
    );
    let usage = RawUsageDelta {
      read_row_cnt: 4,
      write_row_cnt: 5,
      storage_byte_delta: 256,
      read_byte: 8,
      write_byte: 9,
    };
    let recovery = encode_pending_recovery(&pending, usage, false);
    engine
      .probe()
      .kv
      .put_raw(
        &pending_commit_key(&key),
        &pending,
        TimeoutBudget::empty(),
      )
      .await?;
    engine
      .probe()
      .kv
      .put_raw(
        &pending_recovery_key(&key),
        &recovery,
        TimeoutBudget::empty(),
      )
      .await?;
    let baseline = engine.committed_usage(org_id, db_id);
    let mut sink = vector_sink(&engine, org_id, db_id, auth, key.clone());
    assert_eq!(sink.refresh_subscription_sync().await?, Some(0x20));
    let after = engine.committed_usage(org_id, db_id);
    assert_eq!(
      after.read_row_cnt - baseline.read_row_cnt,
      usage.read_row_cnt,
      "a probe-confirmed recovery must apply even if the sync row is unchanged"
    );
    assert_eq!(
      after.write_row_cnt - baseline.write_row_cnt,
      usage.write_row_cnt
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_recovery_key(&key), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
