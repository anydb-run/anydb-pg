use std::io;

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_engine::engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key};

use super::{
  copy_publisher::{CopyColumn, CopyPublisher, copy_initial_table, text_copy_frames},
  *,
};
use crate::support;

fn sub_relation() -> InboundRelation {
  InboundRelation {
    rel_id: 801,
    nspname: String::from("public"),
    relname: String::from("r9p7_sub_tbl"),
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
  engine: &EngineCtx<ScopedMemKvStore>,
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

fn new_sink(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  key: Vec<u8>,
  state: SubscriptionSyncState,
) -> EmbedInboundSink<ScopedMemKvStore> {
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

#[hio::test]
async fn r9p7_subscription_sync_state_persists_and_skips_ready_copy_after_restart() -> io::Result<()>
{
  let body: TestResult = async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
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
      "CREATE TABLE r9p7_sub_tbl (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION r9p7_sub CONNECTION 'host=127.0.0.1 port=59999 dbname=postgres' \
       PUBLICATION pub_r9p7 WITH (enabled = false, create_slot = false, copy_data = true)",
    )
    .await?;
    let entry = {
      let dir = engine.probe().dir.borrow();
      dir
        .subscription_li(OrgId::new(org.tenant_id), database.db_id)
        .find(|entry| entry.name == "r9p7_sub")
        .cloned()
        .ok_or("missing r9p7 subscription entry")?
    };
    let state_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, entry.pg_oid);
    let rel = sub_relation();

    // First run: snapshot copy marks DATA_COPY in the same transaction as the
    // copied rows, then READY once the table copy finishes.
    let mut sink = new_sink(
      &engine,
      OrgId::new(org.tenant_id),
      database.db_id,
      state_key.clone(),
      SubscriptionSyncState::default(),
    );
    sink.begin_table_copy("public", "r9p7_sub_tbl");
    let applied = copy_initial_table(
      &mut sink,
      CopyPublisher {
        rel_id: rel.rel_id,
        schema: String::from("public"),
        table: String::from("r9p7_sub_tbl"),
        replica_identity: b'd',
        col_li: vec![
          CopyColumn::new(1, "id", 20, true),
          CopyColumn::new(2, "v", 20, false),
        ],
        dynamic_li: Vec::new(),
        binary: false,
        frames: text_copy_frames(&[b"1\t10\n2\t20\n"]),
      },
    )
    .await?;
    assert_eq!(applied, 2);
    let in_copy = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("sync state row was not persisted with the copy transaction")?;
    assert_eq!(
      in_copy.table_phase("public", "r9p7_sub_tbl"),
      Some(SubTablePhase::DataCopy)
    );
    sink.finish_table_copy("public", "r9p7_sub_tbl").await?;
    let ready = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("sync state row missing after finish_table_copy")?;
    assert_eq!(
      ready.table_phase("public", "r9p7_sub_tbl"),
      Some(SubTablePhase::Ready)
    );

    // Incremental commit advances the applied LSN in the same transaction.
    sink.begin(2).await?;
    sink.insert(&rel, &sub_row(3, 30)).await?;
    sink.commit(0x21).await?;
    let after_inc = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("sync state row missing after incremental commit")?;
    assert_eq!(after_inc.applied_lsn, 0x21);
    assert_eq!(
      after_inc.table_phase("public", "r9p7_sub_tbl"),
      Some(SubTablePhase::Ready)
    );

    // A rolled-back transaction leaves the persisted cursor untouched.
    sink.set_applied_lsn(0x41);
    sink.begin(3).await?;
    sink.insert(&rel, &sub_row(9, 90)).await?;
    sink.abort().await?;
    let after_abort = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("sync state row missing after abort")?;
    assert_eq!(after_abort.applied_lsn, 0x21);

    // Simulated restart: a fresh sink loads the durable row, skips the READY
    // table and resumes incremental apply from the persisted LSN.
    drop(sink);
    let loaded = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("persisted sync state missing after simulated restart")?;
    assert_eq!(loaded.applied_lsn, 0x21);
    assert!(loaded.is_table_ready("public", "r9p7_sub_tbl"));
    let published = vec![(String::from("public"), String::from("r9p7_sub_tbl"))];
    assert!(
      loaded.pending_table_li(&published).is_empty(),
      "READY table must be skipped after restart"
    );

    let mut resumed = new_sink(
      &engine,
      OrgId::new(org.tenant_id),
      database.db_id,
      state_key.clone(),
      loaded,
    );
    assert!(resumed.is_table_copy_ready("public", "r9p7_sub_tbl"));
    assert_eq!(
      resumed.subscription_sync().map(|state| state.applied_lsn),
      Some(0x21)
    );
    resumed.relation(&rel).await?;
    resumed.begin(4).await?;
    resumed.insert(&rel, &sub_row(4, 40)).await?;
    resumed.commit(0x22).await?;

    let rows = run_sql(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM r9p7_sub_tbl",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "1,2,3,4");
    let final_state = load_sync_state(&engine, &state_key)
      .await?
      .ok_or("sync state row missing after resume")?;
    assert_eq!(final_state.applied_lsn, 0x22);

    // Wire codec round-trips every phase and rejects trailing bytes.
    let mut state = SubscriptionSyncState {
      applied_lsn: 0x1234_5678,
      table_li: Vec::new(),
    };
    state.set_table_phase("public", "a", SubTablePhase::Init);
    state.set_table_phase("public", "b", SubTablePhase::DataCopy);
    state.set_table_phase("public", "c", SubTablePhase::Ready);
    let mut raw = state.encode();
    assert_eq!(SubscriptionSyncState::decode(&raw)?, state);
    raw.push(0);
    assert!(SubscriptionSyncState::decode(&raw).is_err());
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[test]
fn r10p16_incremental_commit_persists_applied_lsn_without_manual_set() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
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
      "CREATE TABLE r10p16_sub_tbl (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    let key = b"r10p16_sub_sync".to_vec();
    let mut sink = new_sink(
      &engine,
      OrgId::new(org.tenant_id),
      database.db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 801,
          nspname: "public",
          relname: "r10p16_sub_tbl",
          replica_identity: b'd',
          col_li: vec![
            PgOutputColumn {
              flag: COLUMN_FLAG_PART_OF_KEY,
              name: "id",
              data_type: 20,
              type_modifier: -1,
            },
            PgOutputColumn {
              flag: 0,
              name: "v",
              data_type: 20,
              type_modifier: -1,
            },
          ],
        }),
        &mut sink,
      )
      .await?;

    for (xid, id, commit_lsn, end_lsn) in [(10_u32, 1_i64, 100_u64, 110_u64), (11, 2, 200, 210)] {
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Begin {
            final_lsn: commit_lsn,
            commit_time: 1,
            xid,
          }),
          &mut sink,
        )
        .await?;
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Insert {
            stream_xid: None,
            rel_id: 801,
            tuple: TupleData {
              col_li: vec![
                TupleValue::Text(id.to_string().as_bytes()),
                TupleValue::Text(b"7"),
              ],
            },
          }),
          &mut sink,
        )
        .await?;
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Commit {
            flag: 0,
            commit_lsn,
            end_lsn,
            commit_time: 1,
          }),
          &mut sink,
        )
        .await?;
    }

    assert_eq!(state.applied_lsn(), 210);
    let persisted = load_sync_state(&engine, &key)
      .await?
      .ok_or("sync state row missing after incremental commits")?;
    assert_eq!(persisted.applied_lsn, 210);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p16_interleaved_begin_inside_open_stream_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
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
      "CREATE TABLE r10p16_stream_tbl (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    let key = b"r10p16_stream_sync".to_vec();
    let mut sink = new_sink(
      &engine,
      OrgId::new(org.tenant_id),
      database.db_id,
      key.clone(),
      SubscriptionSyncState::default(),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 802,
          nspname: "public",
          relname: "r10p16_stream_tbl",
          replica_identity: b'd',
          col_li: vec![
            PgOutputColumn {
              flag: COLUMN_FLAG_PART_OF_KEY,
              name: "id",
              data_type: 20,
              type_modifier: -1,
            },
            PgOutputColumn {
              flag: 0,
              name: "v",
              data_type: 20,
              type_modifier: -1,
            },
          ],
        }),
        &mut sink,
      )
      .await?;

    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::StreamStart {
          xid: 10,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: Some(10),
          rel_id: 802,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"1")],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(&push_pgoutput_frame(&PgOutputMsg::StreamStop), &mut sink)
      .await?;

    let err = state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 11,
        }),
        &mut sink,
      )
      .await
      .expect_err("interleaved Begin inside an open stream must fail");
    assert!(
      err.to_string().contains("stream"),
      "unexpected error: {err}"
    );
    assert_eq!(state.applied_lsn(), 0);

    // The open stream transaction survived the reject and still commits.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::StreamCommit {
          xid: 10,
          flag: 0,
          commit_lsn: 100,
          end_lsn: 110,
          commit_time: 1,
        }),
        &mut sink,
      )
      .await?;
    assert_eq!(state.applied_lsn(), 110);
    let rows = run_sql(&mut session, "SELECT id FROM r10p16_stream_tbl").await?;
    assert_eq!(rows.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[hio::test]
async fn pg4_03_reset_initial_copy_batches_across_600_rows() -> io::Result<()> {
  let body: TestResult = async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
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
      "CREATE TABLE r9p7_batch_tbl (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let sync_key = subscription_state_key(org_id, db_id, 9_403);

    let mut sink = new_sink(
      &engine,
      org_id,
      db_id,
      sync_key.clone(),
      SubscriptionSyncState::default(),
    );
    let rel = InboundRelation {
      rel_id: 9_403,
      nspname: String::from("public"),
      relname: String::from("r9p7_batch_tbl"),
      replica_identity: b'd',
      col_li: sub_relation().col_li,
    };
    sink.begin_table_copy("public", "r9p7_batch_tbl");
    sink.begin(1).await?;
    sink.relation(&rel).await?;
    for id in 1..=600_i64 {
      sink.insert(&rel, &sub_row(id, id * 10)).await?;
    }
    sink.commit(42).await?;

    assert!(sink.initial_copy_needs_reset());
    let before = run_sql(&mut session, "SELECT count(*) FROM r9p7_batch_tbl").await?;
    assert_eq!(cell_txt(&before[0], 0), "600");

    // Exceeds `RESET_COPY_BATCH_ROWS = 512`, forcing multi-transaction bounded reset.
    sink.reset_initial_copy().await?;

    let after = run_sql(&mut session, "SELECT count(*) FROM r9p7_batch_tbl").await?;
    assert_eq!(cell_txt(&after[0], 0), "0");
    assert!(!sink.initial_copy_needs_reset());
    let persisted = load_sync_state(&engine, &sync_key)
      .await?
      .ok_or("missing persisted reset state")?;
    assert_eq!(persisted.applied_lsn, 0);
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
