//! r13p2: an inbound update or delete whose relation carries no replica
//! identity must be rejected before any target scan, preserving rows and
//! progress, while a valid reconnect and full-old-row update apply only the
//! matching handle.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState};
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  auth: SessionIdentity,
  org_id: OrgId,
  db_id: DatabaseId,
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

async fn setup() -> Result<Fixture, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  Ok(Fixture {
    engine,
    session,
    auth,
    org_id: OrgId::new(org.tenant_id),
    db_id: database.db_id,
  })
}

fn new_sink(
  fx: &Fixture,
  rel_id: u32,
  state: SubscriptionSyncState,
) -> EmbedInboundSink<ScopedMemKvStore> {
  EmbedInboundSink::new(
    InboundSinkStorage {
      backend: fx.engine.backend.clone(),
    },
    Rc::clone(fx.engine.probe().dir),
    fx.org_id,
    fx.db_id,
    Rc::clone(fx.engine.probe().auto_id),
  )
  .with_tier2(fx.engine.tier2.clone_repl_handle())
  .with_trigger_host(Rc::clone(&fx.engine), fx.auth.clone())
  .with_subscription_sync(subscription_state_key(fx.org_id, fx.db_id, rel_id), state)
}

async fn load_sync(
  fx: &Fixture,
  rel_id: u32,
) -> Result<Option<SubscriptionSyncState>, Box<dyn error::Error>> {
  let key = subscription_state_key(fx.org_id, fx.db_id, rel_id);
  let raw = fx
    .engine
    .probe()
    .kv
    .get_raw(&key, TimeoutBudget::empty())
    .await?;
  raw
    .map(|raw| SubscriptionSyncState::decode(&raw).map_err(|err| err.to_string().into()))
    .transpose()
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row
    .get(idx)
    .and_then(|cell| cell.as_deref())
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

fn col<'a>(name: &'a str, key: bool) -> PgOutputColumn<'a> {
  PgOutputColumn {
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    name,
    data_type: 20,
    type_modifier: -1,
  }
}

fn push_frame(msg: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  msg
    .encode(PgOutputVersion::V4, &mut out)
    .expect("encode frame");
  out
}

fn relation_frame(rel_id: u32, table: &str, identity: u8, key: bool) -> Vec<u8> {
  push_frame(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id,
    nspname: "public",
    relname: table,
    replica_identity: identity,
    col_li: vec![col("a", key), col("b", key)],
  })
}

fn row_txt<'a>(value_li: &[&'a str]) -> TupleData<'a> {
  TupleData {
    col_li: value_li
      .iter()
      .map(|value| TupleValue::Text(value.as_bytes()))
      .collect(),
  }
}

fn begin_frame(final_lsn: u64, xid: u32) -> Vec<u8> {
  push_frame(&PgOutputMsg::Begin {
    final_lsn,
    commit_time: 1,
    xid,
  })
}

fn commit_frame(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
  push_frame(&PgOutputMsg::Commit {
    flag: 0,
    commit_lsn,
    end_lsn,
    commit_time: 2,
  })
}

fn inbound_relation(identity: u8, key: bool) -> InboundRelation {
  let col = |name: &str| InboundColumn {
    name: String::from(name),
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    remote_oid: 20,
    type_modifier: -1,
    sql_type: Some(SqlType::Int8),
    elem_type: None,
  };
  InboundRelation {
    rel_id: 1322,
    nspname: String::from("public"),
    relname: String::from("t"),
    replica_identity: identity,
    col_li: vec![col("a"), col("b")],
  }
}

fn inbound_row(a: &str, b: &str) -> InboundRow {
  InboundRow {
    value_li: vec![Some(a.as_bytes().to_vec()), Some(b.as_bytes().to_vec())],
    binary_li: vec![false, false],
  }
}

async fn assert_two_rows(fx: &mut Fixture) -> TestResult {
  let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY b").await?;
  assert_eq!(rows.len(), 2);
  assert_eq!(cell_txt(&rows[0], 0), "1");
  assert_eq!(cell_txt(&rows[0], 1), "10");
  assert_eq!(cell_txt(&rows[1], 0), "2");
  assert_eq!(cell_txt(&rows[1], 1), "20");
  Ok(())
}

#[test]
fn zero_identity_frames_are_rejected_before_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(&mut fx.session, "CREATE TABLE t (a int8, b int8)").await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;

    let rel_id = 1320;
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    let mut state = InboundState::new(PgOutputVersion::V4);

    state.apply(&begin_frame(100, 1), &mut sink).await?;
    state
      .apply(&relation_frame(rel_id, "t", b'd', false), &mut sink)
      .await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: None,
          tuple: row_txt(&["2", "21"]),
        }),
        &mut sink,
      )
      .await
      .expect_err("an update without replica identity must be rejected");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    assert_eq!(state.applied_lsn(), 0);
    sink.abort().await?;
    assert_two_rows(&mut fx).await?;
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      None
    );

    state.apply(&begin_frame(101, 2), &mut sink).await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id,
          old: OldTuple::Key(TupleData { col_li: Vec::new() }),
        }),
        &mut sink,
      )
      .await
      .expect_err("a delete without replica identity must be rejected");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    assert_eq!(state.applied_lsn(), 0);
    sink.abort().await?;
    assert_two_rows(&mut fx).await?;
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      None
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn engine_rejects_zero_identity_update_delete_and_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(&mut fx.session, "CREATE TABLE t (a int8, b int8)").await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;

    let rel_id = 1321;
    let rel = inbound_relation(b'd', false);
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;

    sink.begin(1).await?;
    let err = sink
      .update(&rel, None, &inbound_row("2", "21"))
      .await
      .expect_err("the sink must reject an update without replica identity");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    sink.abort().await?;

    sink.begin(2).await?;
    let err = sink
      .delete(&rel, &InboundRow::default())
      .await
      .expect_err("the sink must reject a delete without replica identity");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    sink.abort().await?;

    let err = sink
      .read_row(&rel, &inbound_row("2", "20"))
      .await
      .expect_err("the sink must reject a TOAST read without replica identity");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    assert_two_rows(&mut fx).await?;
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      None
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reconnect_with_full_identity_updates_only_matching_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(&mut fx.session, "CREATE TABLE t (a int8, b int8)").await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;

    let rel_id = 1322;
    let mut broken_sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    broken_sink.set_session_replication_role(true).await?;
    let mut broken_state = InboundState::new(PgOutputVersion::V4);
    broken_state
      .apply(&begin_frame(100, 1), &mut broken_sink)
      .await?;
    broken_state
      .apply(&relation_frame(rel_id, "t", b'd', false), &mut broken_sink)
      .await?;
    assert!(
      broken_state
        .apply(
          &push_frame(&PgOutputMsg::Update {
            stream_xid: None,
            rel_id,
            old: None,
            tuple: row_txt(&["2", "21"]),
          }),
          &mut broken_sink,
        )
        .await
        .is_err()
    );
    broken_sink.abort().await?;
    drop(broken_sink);
    assert_two_rows(&mut fx).await?;

    // Simulated reconnect: a fresh decoder and sink replay the relation and
    // one transaction with a valid full-row identity.
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    let mut state = InboundState::new(PgOutputVersion::V4);
    state.apply(&begin_frame(110, 2), &mut sink).await?;
    state
      .apply(&relation_frame(rel_id, "t", b'f', false), &mut sink)
      .await?;
    state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: Some(OldTuple::Full(row_txt(&["2", "20"]))),
          tuple: row_txt(&["2", "30"]),
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id,
          tuple: row_txt(&["3", "30"]),
        }),
        &mut sink,
      )
      .await?;
    state.apply(&commit_frame(120, 120), &mut sink).await?;

    let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY b, a").await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "30");
    assert_eq!(cell_txt(&rows[2], 0), "3");
    assert_eq!(cell_txt(&rows[2], 1), "30");
    assert_eq!(state.applied_lsn(), 120);
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      Some(120)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
