use anydb_base::{DatabaseId, OrgId};
use anydb_pg_engine::engine::SubscriptionSyncState;

use super::*;
use crate::support;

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
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  auth: &anydb_spi_tenant::SessionIdentity,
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
  .with_trigger_host(Rc::clone(engine), auth.clone())
  .with_subscription_sync(key, state)
}

async fn apply_relation(
  state: &mut InboundState,
  sink: &mut EmbedInboundSink<ScopedMemKvStore>,
) -> TestResult2<()> {
  state
    .apply(
      &push_pgoutput_frame(&PgOutputMsg::Relation {
        stream_xid: None,
        rel_id: 803,
        nspname: "public",
        relname: "r11p3_sub_tbl",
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
      sink,
    )
    .await?;
  Ok(())
}

async fn apply_insert(
  state: &mut InboundState,
  sink: &mut EmbedInboundSink<ScopedMemKvStore>,
  id: i64,
) -> TestResult2<()> {
  state
    .apply(
      &push_pgoutput_frame(&PgOutputMsg::Insert {
        stream_xid: None,
        rel_id: 803,
        tuple: TupleData {
          col_li: vec![
            TupleValue::Text(id.to_string().as_bytes()),
            TupleValue::Text(id.to_string().as_bytes()),
          ],
        },
      }),
      sink,
    )
    .await?;
  Ok(())
}

#[test]
fn r11p3_disconnect_at_any_apply_point_replays_exactly_once_on_the_same_worker() -> TestResult {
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
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(
      &mut session,
      "CREATE TABLE r11p3_sub_tbl (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    // Disconnect points: after Begin, after the first Insert, and after the
    // second Insert before Commit.
    let stage_li: [(&str, &[i64]); 3] = [
      ("after_begin", &[]),
      ("after_insert", &[2]),
      ("before_commit", &[3, 4]),
    ];
    let commit_lsn = 0x200_u64;
    for (stage_idx, (stage_name, row_li)) in stage_li.into_iter().enumerate() {
      let key = format!("r11p3_sync_{stage_name}").into_bytes();
      let mut sink = new_sink(
        &engine,
        &auth,
        OrgId::new(org.tenant_id),
        database.db_id,
        key.clone(),
        SubscriptionSyncState::default(),
      );
      sink.set_session_replication_role(true).await?;
      sink.set_applied_lsn(0x100);
      sink.persist_subscription_sync().await?;

      // First connection: apply the prefix received before the publisher
      // dropped the stream.
      let mut state = InboundState::with_applied_lsn(PgOutputVersion::V4, 0x100);
      apply_relation(&mut state, &mut sink).await?;
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Begin {
            final_lsn: commit_lsn - 1,
            commit_time: 1,
            xid: 20 + stage_idx as u32,
          }),
          &mut sink,
        )
        .await?;
      for id in row_li {
        apply_insert(&mut state, &mut sink, *id).await?;
      }
      assert_eq!(state.applied_lsn(), 0x100);
      let before = load_sync_state(&engine, &key)
        .await?
        .ok_or("sync state row missing before disconnect")?;
      assert_eq!(before.applied_lsn, 0x100);
      // The open transaction is not visible through another snapshot.
      for id in row_li {
        let rows = run_sql(
          &mut session,
          &format!("SELECT count(*) FROM r11p3_sub_tbl WHERE id = {id}"),
        )
        .await?;
        assert_eq!(cell_txt(&rows[0], 0), "0");
      }

      // Stream end rolls back the uncommitted transaction on this sink.
      sink.abort().await?;
      let after_abort = load_sync_state(&engine, &key)
        .await?
        .ok_or("sync state row missing after disconnect cleanup")?;
      assert_eq!(after_abort.applied_lsn, 0x100);
      for id in row_li {
        let rows = run_sql(
          &mut session,
          &format!("SELECT count(*) FROM r11p3_sub_tbl WHERE id = {id}"),
        )
        .await?;
        assert_eq!(cell_txt(&rows[0], 0), "0");
      }

      // Next connection replays the same transaction on the same sink.
      let mut replay = InboundState::with_applied_lsn(PgOutputVersion::V4, 0x100);
      apply_relation(&mut replay, &mut sink).await?;
      replay
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Begin {
            final_lsn: commit_lsn - 1,
            commit_time: 1,
            xid: 20 + stage_idx as u32,
          }),
          &mut sink,
        )
        .await?;
      for id in row_li {
        apply_insert(&mut replay, &mut sink, *id).await?;
      }
      replay
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Commit {
            flag: 0,
            commit_lsn: commit_lsn - 1,
            end_lsn: commit_lsn,
            commit_time: 2,
          }),
          &mut sink,
        )
        .await?;
      assert_eq!(replay.applied_lsn(), commit_lsn);
      let committed = load_sync_state(&engine, &key)
        .await?
        .ok_or("sync state row missing after replay commit")?;
      assert_eq!(committed.applied_lsn, commit_lsn);
      for id in row_li {
        let rows = run_sql(
          &mut session,
          &format!("SELECT count(*) FROM r11p3_sub_tbl WHERE id = {id}"),
        )
        .await?;
        assert_eq!(cell_txt(&rows[0], 0), "1");
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
