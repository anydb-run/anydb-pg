use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::engine::{SubTablePhase, SubscriptionSyncState};
use anydb_pg_repl::Error as ReplError;
use anydb_spi_kv::KvErr;

use super::{
  probe_store::{ProbeFault, ProbeMetric, ProbeStore},
  *,
};
use crate::support;

fn sub_relation() -> InboundRelation {
  InboundRelation {
    rel_id: 812,
    nspname: String::from("public"),
    relname: String::from("r11p12_tbl"),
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
        name: String::from("v"),
        flag: 0,
        remote_oid: 20,
        type_modifier: -1,
        sql_type: Some(SqlType::Int8),
        elem_type: None,
      },
    ],
  }
}

fn sub_row(id: i64, v: i64) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(v.to_string().into_bytes()),
    ],
    binary_li: vec![false, false],
  }
}

type TestResult2<T> = Result<T, Box<dyn error::Error>>;

async fn load_sync_state(
  engine: &EngineCtx<ProbeStore>,
  key: &[u8],
) -> TestResult2<Option<SubscriptionSyncState>> {
  let raw = engine
    .probe()
    .kv
    .get_raw(key, TimeoutBudget::empty())
    .await?;
  raw
    .map(|raw| SubscriptionSyncState::decode(&raw).map_err(|err| err.to_string().into()))
    .transpose()
}

fn copy_cursor_key(sync_key: &[u8], schema: &str, table: &str) -> Vec<u8> {
  let mut key = Vec::new();
  key.extend_from_slice(sync_key);
  key.extend_from_slice(b"copy");
  key.extend_from_slice(&(schema.len() as u32).to_be_bytes());
  key.extend_from_slice(schema.as_bytes());
  key.extend_from_slice(&(table.len() as u32).to_be_bytes());
  key.extend_from_slice(table.as_bytes());
  key
}

fn pending_commit_key(sync_key: &[u8]) -> Vec<u8> {
  let mut key = sync_key.to_vec();
  key.extend_from_slice(b"pend");
  key
}

fn new_sink(
  engine: &EngineCtx<ProbeStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  key: Vec<u8>,
  state: SubscriptionSyncState,
) -> EmbedInboundSink<ProbeStore> {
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
  .with_subscription_sync(key, state)
}

async fn setup() -> TestResult2<(
  Rc<EngineCtx<ProbeStore>>,
  EmbedSqlSession<ProbeStore>,
  OrgId,
  DatabaseId,
  Rc<ProbeMetric>,
)> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  run_sql(
    &mut session,
    "CREATE TABLE r11p12_tbl (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  Ok((
    engine,
    session,
    OrgId::new(org.tenant_id),
    database.db_id,
    metric,
  ))
}

#[test]
fn r11p12_committed_reply_loss_resumes_from_durable_position() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id, metric) = setup().await?;
    let key = b"r11p12_committed_sync".to_vec();
    let rel = sub_relation();
    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    metric.push_fault(ProbeFault::CommitReplyLoss(KvErr::Unavailable(
      "lost commit reply".into(),
    )));
    sink.commit(0x20).await?;
    sink.abort().await?;

    let persisted = load_sync_state(&engine, &key)
      .await?
      .ok_or("sync row missing after confirmed commit")?;
    assert_eq!(persisted.applied_lsn, 0x20);
    assert_eq!(sink.refresh_subscription_sync().await?, Some(0x20));
    let rows = run_sql(&mut session, "SELECT count(*) FROM r11p12_tbl").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r11p12_deterministic_failure_replays_once_and_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id, metric) = setup().await?;
    let key = b"r11p12_failed_sync".to_vec();
    let rel = sub_relation();
    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    let err = sink
      .commit(0x20)
      .await
      .expect_err("conflict must fail commit");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("transaction commit conflict")),
      "unexpected commit conflict error: {err:?}"
    );
    sink.abort().await?;
    assert!(load_sync_state(&engine, &key).await?.is_none());

    let persisted = sink
      .refresh_subscription_sync()
      .await?
      .ok_or("failed commit did not resume")?;
    assert_eq!(persisted, 0);
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    sink.commit(0x20).await?;
    let after = load_sync_state(&engine, &key)
      .await?
      .ok_or("sync row missing after replay commit")?;
    assert_eq!(after.applied_lsn, 0x20);
    let rows = run_sql(&mut session, "SELECT count(*) FROM r11p12_tbl").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r11p12_undetermined_commit_stops_replay_across_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, _session, org_id, db_id, metric) = setup().await?;
    let key = b"r11p12_pending_sync".to_vec();
    let rel = sub_relation();
    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "undetermined commit".into(),
    )));
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    let err = sink
      .commit(0x20)
      .await
      .expect_err("undetermined commit must fail when lock probe is unavailable");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("undetermined commit")),
      "unexpected undetermined commit error: {err:?}"
    );
    sink.abort().await?;
    assert!(load_sync_state(&engine, &key).await?.is_none());
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    assert_eq!(sink.refresh_subscription_sync().await?, None);
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    let err = sink
      .begin(1)
      .await
      .expect_err("unresolved pending commit must block begin");
    assert!(
      matches!(err, ReplError::Protocol(ref msg) if msg.contains("undetermined")),
      "unexpected begin error: {err:?}"
    );

    drop(sink);
    let mut restarted = new_sink(
      &engine,
      org_id,
      db_id,
      key,
      SubscriptionSyncState::default(),
    );
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    assert_eq!(restarted.refresh_subscription_sync().await?, None);
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    let err = restarted
      .begin(1)
      .await
      .expect_err("unresolved pending commit must block begin after restart");
    assert!(
      matches!(err, ReplError::Protocol(ref msg) if msg.contains("undetermined")),
      "unexpected restarted begin error: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r11p12_undetermined_copy_batch_confirms_from_durable_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id, metric) = setup().await?;
    let key = b"r11p12_copy_pending_sync".to_vec();
    let rel = sub_relation();
    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.relation(&rel).await?;
    sink.begin_table_copy("public", "r11p12_tbl");
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    sink.commit(0).await?;

    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(2, 20)).await?;
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "undetermined commit".into(),
    )));
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    let err = sink
      .commit(0)
      .await
      .expect_err("undetermined table-copy commit must fail");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("undetermined commit")),
      "unexpected copy commit error: {err:?}"
    );
    sink.abort().await?;
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    assert_eq!(sink.refresh_subscription_sync().await?, None);

    let loaded = load_sync_state(&engine, &key)
      .await?
      .ok_or("sync row missing after first copy batch")?;
    drop(sink);
    let mut restarted = new_sink(&engine, org_id, db_id, key.clone(), loaded);
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    assert_eq!(restarted.refresh_subscription_sync().await?, None);

    let cursor_key = copy_cursor_key(&key, "public", "r11p12_tbl");
    engine
      .probe()
      .kv
      .put_raw(&cursor_key, &2_u64.to_be_bytes(), TimeoutBudget::empty())
      .await?;
    assert_eq!(restarted.refresh_subscription_sync().await?, Some(0));
    let pending_key = pending_commit_key(&key);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_key, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    restarted.begin(1).await?;
    restarted.abort().await?;
    let rows = run_sql(&mut session, "SELECT count(*) FROM r11p12_tbl").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

struct PendingCopyCommit<'a> {
  start_ts: u64,
  before_lsn: u64,
  expected_lsn: u64,
  before_raw: Option<&'a [u8]>,
  expected_raw: &'a [u8],
  schema: &'a str,
  table: &'a str,
  next: u64,
}

fn encode_pending_copy_commit(req: PendingCopyCommit<'_>) -> Vec<u8> {
  let PendingCopyCommit {
    start_ts,
    before_lsn,
    expected_lsn,
    before_raw,
    expected_raw,
    schema,
    table,
    next,
  } = req;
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
  out.push(1);
  for text in [schema, table] {
    out.extend_from_slice(&(text.len() as u32).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
  }
  out.extend_from_slice(&next.to_be_bytes());
  out
}

#[test]
fn r31p16_undetermined_commit_rolls_back_and_replays_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id, metric) = setup().await?;
    let key = b"r31p16_rollback_sync".to_vec();
    let rel = sub_relation();
    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    // The transaction fails before writing any lock. Keep the first probe
    // unavailable so recovery has to resolve it through the durable pending
    // record, then prove the rollback and replay the row exactly once.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable(
      "undetermined commit".into(),
    )));
    metric.push_fault(ProbeFault::LockErr(KvErr::Unavailable(
      "probe unavailable".into(),
    )));
    let err = sink
      .commit(0x20)
      .await
      .expect_err("undetermined commit without row lock must fail");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("undetermined commit")),
      "unexpected commit error: {err:?}"
    );
    sink.abort().await?;
    assert!(load_sync_state(&engine, &key).await?.is_none());
    assert_eq!(sink.refresh_subscription_sync().await?, Some(0));
    let pending_key = pending_commit_key(&key);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "rolled-back pending commit must be cleared"
    );

    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(1, 10)).await?;
    sink.commit(0x20).await?;
    let after = load_sync_state(&engine, &key)
      .await?
      .ok_or("sync row missing after replay commit")?;
    assert_eq!(after.applied_lsn, 0x20);
    let rows = run_sql(&mut session, "SELECT count(*) FROM r11p12_tbl").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r31p16_copy_probe_advances_in_memory_cursor_before_next_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, _session, org_id, db_id, _metric) = setup().await?;
    let key = b"r31p16_copy_probe_sync".to_vec();
    let rel = sub_relation();
    let committed_state = {
      let mut state = SubscriptionSyncState::default();
      state.set_table_phase("public", "r11p12_tbl", SubTablePhase::DataCopy);
      state
    };
    let committed_raw = committed_state.encode();
    let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let start_ts = txn.start_ts();
    let mut ack_key = key.clone();
    ack_key.extend_from_slice(b"pack");
    txn
      .put(&key, &committed_raw)
      .and_then(|()| txn.put(&ack_key, &start_ts.to_be_bytes()))
      .map_err(|err| err.to_string())?;
    txn.commit().await.map_err(|err| err.to_string())?;

    let pending_key = pending_commit_key(&key);
    let pending = encode_pending_copy_commit(PendingCopyCommit {
      start_ts,
      before_lsn: 0,
      expected_lsn: 0,
      before_raw: Some(&committed_raw),
      expected_raw: &committed_raw,
      schema: "public",
      table: "r11p12_tbl",
      next: 5,
    });
    engine
      .probe()
      .kv
      .put_raw(&pending_key, &pending, TimeoutBudget::empty())
      .await?;
    let cursor_key = copy_cursor_key(&key, "public", "r11p12_tbl");
    engine
      .probe()
      .kv
      .put_raw(&cursor_key, &2_u64.to_be_bytes(), TimeoutBudget::empty())
      .await?;

    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.begin_table_copy("public", "r11p12_tbl");
    assert_eq!(sink.refresh_subscription_sync().await?, Some(0));
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&pending_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "probe-confirmed pending commit must be cleared"
    );

    sink.begin(1).await?;
    sink.insert(&rel, &sub_row(3, 30)).await?;
    sink.commit(0).await?;
    let raw = engine
      .probe()
      .kv
      .get_raw(&cursor_key, TimeoutBudget::empty())
      .await?
      .ok_or("copy cursor missing after next batch")?;
    assert_eq!(
      u64::from_be_bytes(raw.try_into().map_err(|_| "bad cursor width")?),
      6,
      "next COPY batch must advance from the probe-confirmed cursor"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
