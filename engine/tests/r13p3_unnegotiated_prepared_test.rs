//! r13p3: unnegotiated two-phase prepared messages must fail without
//! advancing memory, persisted, or feedback LSNs, both when idle and inside an
//! open ordinary transaction. Ordinary commits still advance progress, and a
//! live reconnect from the persisted LSN applies the interrupted transaction
//! exactly once.

use core::{fmt, time::Duration};
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg,
  SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{
  Error as ReplError, InboundSink, InboundState, PgReplSubscriber, SslMode, SubscriberCfg,
  standby_status,
};
use anydb_pg_server::{Incoming, Listener};
use anydb_spi_tenant::SessionIdentity;
use hio::{MockRuntime, Runtime, current_net_core};
use hio_exec::{cold_pin, timeout};
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type NamedFrame = (&'static str, Vec<u8>);

const USER: &str = "replicator";
const DATABASE: &str = "app";
const PASSWORD: &str = "s3cret";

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

fn encode_frame(msg: &PgOutputMsg<'_>) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  msg
    .encode(PgOutputVersion::V4, &mut out)
    .map_err(|err| err.to_string())?;
  Ok(out)
}

fn relation_frame(rel_id: u32) -> Result<Vec<u8>, Box<dyn error::Error>> {
  encode_frame(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id,
    nspname: "public",
    relname: "t",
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
  })
}

fn begin_frame(final_lsn: u64, xid: u32) -> Result<Vec<u8>, Box<dyn error::Error>> {
  encode_frame(&PgOutputMsg::Begin {
    final_lsn,
    commit_time: 1,
    xid,
  })
}

fn insert_frame(rel_id: u32, id: &str, v: &str) -> Result<Vec<u8>, Box<dyn error::Error>> {
  encode_frame(&PgOutputMsg::Insert {
    stream_xid: None,
    rel_id,
    tuple: TupleData {
      col_li: vec![
        TupleValue::Text(id.as_bytes()),
        TupleValue::Text(v.as_bytes()),
      ],
    },
  })
}

fn commit_frame(commit_lsn: u64, end_lsn: u64) -> Result<Vec<u8>, Box<dyn error::Error>> {
  encode_frame(&PgOutputMsg::Commit {
    flag: 0,
    commit_lsn,
    end_lsn,
    commit_time: 2,
  })
}

fn prepared_frame_li() -> Result<Vec<NamedFrame>, Box<dyn error::Error>> {
  Ok(vec![
    (
      "BeginPrepare",
      encode_frame(&PgOutputMsg::BeginPrepare {
        final_lsn: 100,
        end_lsn: 101,
        prepare_time: 1,
        xid: 90,
        gid: "gid_bp",
      })?,
    ),
    (
      "Prepare",
      encode_frame(&PgOutputMsg::Prepare {
        flag: 0,
        prepare_lsn: 102,
        end_lsn: 103,
        prepare_time: 2,
        xid: 90,
        gid: "gid_p",
      })?,
    ),
    (
      "StreamPrepare",
      encode_frame(&PgOutputMsg::StreamPrepare {
        flag: 0,
        prepare_lsn: 104,
        end_lsn: 105,
        prepare_time: 3,
        xid: 91,
        gid: "gid_sp",
      })?,
    ),
    (
      "CommitPrepared",
      encode_frame(&PgOutputMsg::CommitPrepared {
        flag: 0,
        commit_lsn: 106,
        end_lsn: 107,
        commit_time: 4,
        xid: 92,
        gid: "gid_cp",
      })?,
    ),
    (
      "RollbackPrepared",
      encode_frame(&PgOutputMsg::RollbackPrepared {
        flag: 0,
        prepare_end_lsn: 108,
        rollback_end_lsn: 109,
        prepare_time: 5,
        rollback_time: 6,
        xid: 93,
        gid: "gid_rp",
      })?,
    ),
  ])
}

fn assert_feedback_lsn(lsn: u64, expected: u64) {
  let msg = standby_status(lsn, 0);
  match msg {
    ReplMsg::StandbyStatusUpdate {
      write_lsn,
      flush_lsn,
      apply_lsn,
      ..
    } => {
      assert_eq!(write_lsn, expected);
      assert_eq!(flush_lsn, expected);
      assert_eq!(apply_lsn, expected);
    }
    other => assert!(
      matches!(other, ReplMsg::StandbyStatusUpdate { .. }),
      "expected StandbyStatusUpdate"
    ),
  }
}

async fn assert_all_lsn(
  fx: &Fixture,
  rel_id: u32,
  state: &InboundState,
  expected: u64,
) -> TestResult {
  assert_eq!(state.applied_lsn(), expected);
  assert_feedback_lsn(state.applied_lsn(), expected);
  assert_eq!(
    load_sync(fx, rel_id).await?.map(|sync| sync.applied_lsn),
    Some(expected)
  );
  Ok(())
}

async fn seed_baseline(
  fx: &Fixture,
  rel_id: u32,
) -> Result<(EmbedInboundSink<ScopedMemKvStore>, InboundState), Box<dyn error::Error>> {
  let mut sink = new_sink(fx, rel_id, SubscriptionSyncState::default());
  sink.set_session_replication_role(true).await?;
  let mut state = InboundState::new(PgOutputVersion::V4);
  state.apply(&begin_frame(50, 1)?, &mut sink).await?;
  state.apply(&relation_frame(rel_id)?, &mut sink).await?;
  state
    .apply(&insert_frame(rel_id, "1", "10")?, &mut sink)
    .await?;
  state.apply(&commit_frame(50, 50)?, &mut sink).await?;
  assert_all_lsn(fx, rel_id, &state, 50).await?;
  Ok((sink, state))
}

fn assert_rejected(res: Result<(), ReplError>, kind: &str) {
  match res {
    Err(ReplError::Protocol(msg)) => {
      assert!(
        msg.contains(kind),
        "expected protocol error naming {kind}, got {msg}"
      );
    }
    other => assert!(
      matches!(other, Err(ReplError::Protocol(_))),
      "expected protocol error for {kind}, got {other:?}"
    ),
  }
}

#[test]
fn idle_connection_rejects_all_prepared_frames_without_advancing_lsn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE t (id bigint PRIMARY KEY, v bigint)",
    )
    .await?;
    let rel_id = 1330;
    let (mut sink, mut state) = seed_baseline(&fx, rel_id).await?;

    for (kind, frame) in prepared_frame_li()? {
      assert_rejected(state.apply(&frame, &mut sink).await, kind);
      assert_all_lsn(&fx, rel_id, &state, 50).await?;
    }

    // Ordinary transaction after the rejections still applies and advances.
    state.apply(&begin_frame(60, 2)?, &mut sink).await?;
    state
      .apply(&insert_frame(rel_id, "2", "20")?, &mut sink)
      .await?;
    state.apply(&commit_frame(60, 60)?, &mut sink).await?;
    assert_all_lsn(&fx, rel_id, &state, 60).await?;

    let row_li = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(cell_txt(&row_li[0], 0), "1");
    assert_eq!(cell_txt(&row_li[1], 0), "2");
    assert_eq!(cell_txt(&row_li[1], 1), "20");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn open_transaction_rejects_all_prepared_frames_without_advancing_lsn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE t (id bigint PRIMARY KEY, v bigint)",
    )
    .await?;
    let rel_id = 1331;
    let (mut sink, mut state) = seed_baseline(&fx, rel_id).await?;

    state.apply(&begin_frame(80, 10)?, &mut sink).await?;
    state
      .apply(&insert_frame(rel_id, "3", "30")?, &mut sink)
      .await?;
    for (kind, frame) in prepared_frame_li()? {
      assert_rejected(state.apply(&frame, &mut sink).await, kind);
      assert_all_lsn(&fx, rel_id, &state, 50).await?;
    }

    // Committing the open ordinary transaction still succeeds and advances.
    state.apply(&commit_frame(80, 80)?, &mut sink).await?;
    assert_all_lsn(&fx, rel_id, &state, 80).await?;

    let row_li = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(cell_txt(&row_li[0], 0), "1");
    assert_eq!(cell_txt(&row_li[1], 0), "3");
    assert_eq!(cell_txt(&row_li[1], 1), "30");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn io_err(err: impl fmt::Display) -> io::Error {
  io::Error::other(err.to_string())
}

#[derive(Default)]
struct ReplLog {
  start_query_li: Vec<String>,
  status_lsn_li: Vec<(u64, u64, u64)>,
}

async fn connect_sub(port: u16) -> io::Result<PgReplSubscriber> {
  let mut cfg = SubscriberCfg::new("127.0.0.1", port, USER, DATABASE, PASSWORD, "slot_r13p3");
  cfg.ssl_mode = SslMode::Disable;
  PgReplSubscriber::connect(cfg)
    .await
    .map_err(|err| io::Error::other(err.to_string()))
}

fn xlog_body(payload: &[u8], wal_end: u64) -> io::Result<Vec<u8>> {
  let message = ReplMsg::XLogData {
    wal_start: 0,
    wal_end,
    send_time: 1,
    data: payload,
  };
  let mut body = Vec::new();
  message.encode(&mut body).map_err(io_err)?;
  Ok(body)
}

fn keepalive_body(wal_end: u64) -> io::Result<Vec<u8>> {
  let message = ReplMsg::PrimaryKeepalive {
    wal_end,
    send_time: 1,
    reply_requested: true,
  };
  let mut body = Vec::new();
  message.encode(&mut body).map_err(io_err)?;
  Ok(body)
}

#[test]
fn live_disconnect_cleanup_and_reconnect_applies_once() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(cold_pin(|| async {
    let body: TestResult = cold_pin(|| async {
      let mut fx = cold_pin(setup).await?;
      cold_pin(|| {
        run_sql(
          &mut fx.session,
          "CREATE TABLE t (id bigint PRIMARY KEY, v bigint)",
        )
      })
      .await?;
      let rel_id = 1332;
      let (baseline_sink, _) = cold_pin(|| seed_baseline(&fx, rel_id)).await?;
      drop(baseline_sink);

      let listener = Listener::bind_tcp(
        current_net_core(),
        (Ipv4Addr::LOCALHOST, 0),
        Default::default(),
      )
      .map_err(io_err)?;
      let port = listener.tcp_addr().map_err(io_err)?.port();
      let log = Rc::new(RefCell::new(ReplLog::default()));
      let server_log = Rc::clone(&log);

      let rel_payload = relation_frame(rel_id)?;
      let begin_payload = begin_frame(90, 20)?;
      let ins_payload = insert_frame(rel_id, "2", "20")?;
      let commit_payload = commit_frame(90, 90)?;
      let bad_prepared = encode_frame(&PgOutputMsg::CommitPrepared {
        flag: 0,
        commit_lsn: 120,
        end_lsn: 120,
        commit_time: 9,
        xid: 99,
        gid: "gid_bad",
      })?;

      let server = cold_pin(|| async move {
        for attempt in 0..2_u8 {
          let mut conn = match listener.accept().await.map_err(io_err)? {
            Incoming::Conn(conn) => conn,
            _ => return Err(io::Error::other("expected a replication connection")),
          };
          conn.read_startup().await?;
          conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
          conn.write_frame(b'Z', b"I").await?;
          conn.flush().await?;

          let query = conn
            .read_frame()
            .await?
            .ok_or_else(|| io::Error::other("missing START_REPLICATION"))?;
          assert_eq!(query.tag, b'Q');
          let query_text = String::from_utf8_lossy(query.body)
            .trim_end_matches('\0')
            .to_owned();
          server_log.borrow_mut().start_query_li.push(query_text);
          conn.write_frame(b'W', &[0, 0, 0]).await?;
          conn.flush().await?;

          conn
            .write_frame(b'd', &xlog_body(&rel_payload, 50)?)
            .await?;
          conn
            .write_frame(b'd', &xlog_body(&begin_payload, 90)?)
            .await?;
          conn
            .write_frame(b'd', &xlog_body(&ins_payload, 90)?)
            .await?;
          if attempt == 0 {
            // Request feedback before injecting the unnegotiated prepared frame.
            conn.write_frame(b'd', &keepalive_body(120)?).await?;
            conn.flush().await?;
            if let Some(reply) = conn.read_frame().await?
              && reply.tag == b'd'
              && let ReplMsg::StandbyStatusUpdate {
                write_lsn,
                flush_lsn,
                apply_lsn,
                ..
              } = ReplMsg::parse(reply.body).map_err(io_err)?
            {
              server_log
                .borrow_mut()
                .status_lsn_li
                .push((write_lsn, flush_lsn, apply_lsn));
            }
            conn
              .write_frame(b'd', &xlog_body(&bad_prepared, 120)?)
              .await?;
            conn.flush().await?;
            continue;
          }
          conn
            .write_frame(b'd', &xlog_body(&commit_payload, 90)?)
            .await?;
          conn.write_frame(b'd', &keepalive_body(90)?).await?;
          conn.flush().await?;
          if let Some(reply) = conn.read_frame().await?
            && reply.tag == b'd'
            && let ReplMsg::StandbyStatusUpdate {
              write_lsn,
              flush_lsn,
              apply_lsn,
              ..
            } = ReplMsg::parse(reply.body).map_err(io_err)?
          {
            server_log
              .borrow_mut()
              .status_lsn_li
              .push((write_lsn, flush_lsn, apply_lsn));
          }
          conn.write_frame(b'c', &[]).await?;
          conn.flush().await?;
        }
        Ok(())
      });

      let client = cold_pin(|| async {
        let persisted = load_sync(&fx, rel_id)
          .await?
          .ok_or("missing persisted sync state")?;
        assert_eq!(persisted.applied_lsn, 50);

        // Attempt 1: interrupted by unnegotiated CommitPrepared mid-transaction.
        let mut sub1 = connect_sub(port).await?;
        sub1.resume_from(persisted.applied_lsn);
        sub1
          .start_replication(persisted.applied_lsn)
          .await
          .map_err(io_err)?;
        let mut sink1 = new_sink(&fx, rel_id, persisted.clone());
        sink1.set_session_replication_role(true).await?;
        let abort = AbortSource::new().token();
        let res1 = cold_pin(|| sub1.run(&mut sink1, &abort)).await;
        match res1 {
          Err(err) => assert!(
            err.to_string().contains("protocol"),
            "expected protocol failure from CommitPrepared, got {err}"
          ),
          Ok(()) => assert!(
            res1.is_err(),
            "unnegotiated CommitPrepared must fail live stream"
          ),
        }
        assert_eq!(sub1.applied_lsn(), 50);
        assert_feedback_lsn(sub1.applied_lsn(), 50);
        drop(sink1);

        // Persisted state and table rows must remain at baseline.
        let after_err = load_sync(&fx, rel_id)
          .await?
          .ok_or("missing persisted sync state after disconnect")?;
        assert_eq!(after_err.applied_lsn, 50);
        let row_li =
          cold_pin(|| run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id")).await?;
        assert_eq!(row_li.len(), 1);
        assert_eq!(cell_txt(&row_li[0], 0), "1");

        // Attempt 2: reconnect from persisted LSN 50 and apply once.
        let mut sub2 = connect_sub(port).await?;
        sub2.resume_from(after_err.applied_lsn);
        sub2
          .start_replication(after_err.applied_lsn)
          .await
          .map_err(io_err)?;
        let mut sink2 = new_sink(&fx, rel_id, after_err);
        sink2.set_session_replication_role(true).await?;
        cold_pin(|| sub2.run(&mut sink2, &abort))
          .await
          .map_err(io_err)?;
        assert_eq!(sub2.applied_lsn(), 90);
        assert_feedback_lsn(sub2.applied_lsn(), 90);
        drop(sink2);

        let final_sync = load_sync(&fx, rel_id)
          .await?
          .ok_or("missing final persisted sync state")?;
        assert_eq!(final_sync.applied_lsn, 90);
        let row_li =
          cold_pin(|| run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id")).await?;
        assert_eq!(row_li.len(), 2);
        assert_eq!(cell_txt(&row_li[0], 0), "1");
        assert_eq!(cell_txt(&row_li[1], 0), "2");
        assert_eq!(cell_txt(&row_li[1], 1), "20");
        Ok::<(), Box<dyn error::Error>>(())
      });

      let (_, ()) = timeout(Duration::from_secs(15), async {
        hio::try_join(server, async { client.await.map_err(io_err) }).await
      })
      .await
      .map_err(|_| io::Error::other("r13p3 live test timed out"))??;

      let logged = log.borrow();
      assert_eq!(logged.start_query_li.len(), 2);
      assert!(
        logged.start_query_li[0].contains("0/00000032"),
        "first START_REPLICATION should start at 0/00000032, got {}",
        logged.start_query_li[0]
      );
      assert!(
        logged.start_query_li[1].contains("0/00000032"),
        "reconnect START_REPLICATION should restart at 0/00000032, got {}",
        logged.start_query_li[1]
      );
      assert_eq!(logged.status_lsn_li, vec![(50, 50, 50), (90, 90, 90)]);
      Ok(())
    })
    .await;
    body.map_err(io_err)
  }))
}
