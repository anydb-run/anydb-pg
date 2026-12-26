//! r13p1: an inbound update, delete or TOAST read must prove that the source
//! replica identity covers every local key column of the target table before
//! addressing the old row, so a new tuple column can never be used as an
//! unrelated local primary key.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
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
use anydb_pg_repl::{InboundSink, InboundState};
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

fn col<'a>(name: &'a str, key: bool, oid: u32) -> PgOutputColumn<'a> {
  PgOutputColumn {
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    name,
    data_type: oid,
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

fn row_txt<'a>(value_li: &[&'a str]) -> TupleData<'a> {
  TupleData {
    col_li: value_li
      .iter()
      .map(|value| TupleValue::Text(value.as_bytes()))
      .collect(),
  }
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

fn relation_frame<'a>(rel_id: u32, table: &'a str, col_li: Vec<PgOutputColumn<'a>>) -> Vec<u8> {
  push_frame(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id,
    nspname: "public",
    relname: table,
    replica_identity: b'd',
    col_li,
  })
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

#[test]
fn update_delete_and_toast_read_reject_uncovered_local_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE t (a int8, b int8, CONSTRAINT t_pk_b PRIMARY KEY (b))",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;

    let rel_id = 1301;
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    let mut state = InboundState::new(PgOutputVersion::V4);

    state.apply(&begin_frame(100, 1), &mut sink).await?;
    state
      .apply(
        &relation_frame(rel_id, "t", vec![col("a", true, 20), col("b", false, 20)]),
        &mut sink,
      )
      .await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: None,
          tuple: row_txt(&["1", "20"]),
        }),
        &mut sink,
      )
      .await
      .expect_err("an uncovered local key column must reject the update");
    assert!(
      err.to_string().contains("identity mismatch"),
      "unexpected rejection reason: {err}"
    );
    sink.abort().await?;

    let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY a").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "20");
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      None
    );

    state.apply(&begin_frame(200, 2), &mut sink).await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await
      .expect_err("an uncovered local key column must reject the delete");
    assert!(
      err.to_string().contains("identity mismatch"),
      "unexpected rejection reason: {err}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY a").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 1), "20");

    run_sql(
      &mut fx.session,
      "CREATE TABLE tt (a int8, b int8, note text, CONSTRAINT tt_pk_b PRIMARY KEY (b))",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO tt VALUES (1, 10, 'old'), (2, 20, 'keep')",
    )
    .await?;
    let toast_rel_id = 1302;
    let mut toast_sink = new_sink(&fx, toast_rel_id, SubscriptionSyncState::default());
    toast_sink.set_session_replication_role(true).await?;
    state.apply(&begin_frame(300, 3), &mut toast_sink).await?;
    state
      .apply(
        &relation_frame(
          toast_rel_id,
          "tt",
          vec![
            col("a", true, 20),
            col("b", false, 20),
            col("note", false, 25),
          ],
        ),
        &mut toast_sink,
      )
      .await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: toast_rel_id,
          old: None,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"20"),
              TupleValue::Toast,
            ],
          },
        }),
        &mut toast_sink,
      )
      .await
      .expect_err("an uncovered local key column must reject the TOAST lookup");
    assert!(
      err.to_string().contains("identity mismatch"),
      "unexpected rejection reason: {err}"
    );
    toast_sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, note FROM tt ORDER BY a").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[0], 2), "old");
    assert_eq!(cell_txt(&rows[1], 1), "20");
    assert_eq!(cell_txt(&rows[1], 2), "keep");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn matching_key_updates_without_old_tuple_and_redefinition_replay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE same_pk (a int8 PRIMARY KEY, b int8)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO same_pk VALUES (1, 10), (2, 20)",
    )
    .await?;

    let rel_id = 1310;
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    let mut state = InboundState::new(PgOutputVersion::V4);
    state.apply(&begin_frame(100, 1), &mut sink).await?;
    state
      .apply(
        &relation_frame(
          rel_id,
          "same_pk",
          vec![col("a", true, 20), col("b", false, 20)],
        ),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: None,
          tuple: row_txt(&["1", "30"]),
        }),
        &mut sink,
      )
      .await?;
    state.apply(&commit_frame(110, 120), &mut sink).await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b FROM same_pk ORDER BY a").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "30");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "20");
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      Some(120)
    );

    run_sql(
      &mut fx.session,
      "CREATE TABLE t (a int8, b int8, CONSTRAINT t_pk_b PRIMARY KEY (b))",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;
    let rel_id = 1311;
    let mut sink = new_sink(&fx, rel_id, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    let mut state = InboundState::new(PgOutputVersion::V4);
    let rel_li = vec![col("a", true, 20), col("b", false, 20)];
    state.apply(&begin_frame(200, 2), &mut sink).await?;
    state
      .apply(&relation_frame(rel_id, "t", rel_li.clone()), &mut sink)
      .await?;
    assert!(
      state
        .apply(
          &push_frame(&PgOutputMsg::Update {
            stream_xid: None,
            rel_id,
            old: None,
            tuple: row_txt(&["1", "20"]),
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
    sink.abort().await?;

    run_sql(&mut fx.session, "ALTER TABLE t DROP CONSTRAINT t_pk_b").await?;
    run_sql(
      &mut fx.session,
      "ALTER TABLE t ADD CONSTRAINT t_pk_a PRIMARY KEY (a)",
    )
    .await?;
    state
      .apply(&relation_frame(rel_id, "t", rel_li.clone()), &mut sink)
      .await?;
    state.apply(&begin_frame(210, 3), &mut sink).await?;
    state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: None,
          tuple: row_txt(&["1", "20"]),
        }),
        &mut sink,
      )
      .await?;
    state.apply(&commit_frame(220, 230), &mut sink).await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY a").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "20");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "20");

    run_sql(&mut fx.session, "UPDATE t SET b = 30 WHERE a = 2").await?;
    run_sql(&mut fx.session, "ALTER TABLE t DROP CONSTRAINT t_pk_a").await?;
    run_sql(
      &mut fx.session,
      "ALTER TABLE t ADD CONSTRAINT t_pk_b PRIMARY KEY (b)",
    )
    .await?;
    state
      .apply(&relation_frame(rel_id, "t", rel_li), &mut sink)
      .await?;
    state.apply(&begin_frame(240, 4), &mut sink).await?;
    let err = state
      .apply(
        &push_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id,
          old: None,
          tuple: row_txt(&["1", "25"]),
        }),
        &mut sink,
      )
      .await
      .expect_err("a cached proof must not survive a target key redefinition");
    assert!(
      err.to_string().contains("identity mismatch"),
      "unexpected rejection reason: {err}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b FROM t ORDER BY a").await?;
    assert_eq!(cell_txt(&rows[0], 1), "20");
    assert_eq!(cell_txt(&rows[1], 1), "30");
    assert_eq!(
      load_sync(&fx, rel_id).await?.map(|sync| sync.applied_lsn),
      Some(230)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
