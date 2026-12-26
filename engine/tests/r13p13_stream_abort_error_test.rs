//! r13p13: dual error reporting and cleanup-before-reconnect on stream + abort failure.
//!
//! Two paths are exercised against a `KvStore` wrapper that fails
//! `KvTxn::rollback` on demand:
//! 1. Direct `PgReplSubscriber::run` + `EmbedInboundSink`: when the stream fails
//!    while rollback fails, `StreamAndAbort` preserves both errors, the sink
//!    retains its active transaction handle, and retrying `abort()` succeeds
//!    once rollback recovers.
//! 2. End-to-end subscription loop: the worker keeps retrying `sink.abort()`
//!    with backoff without opening a second connection while rollback fails,
//!    then reconnects from the original LSN and replays the transaction once.

use core::time::Duration;
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplMsg, SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{Error as ReplError, InboundSink, PgReplSubscriber, SslMode, SubscriberCfg};
use anydb_pg_server::{Incoming, Listener};
use hio_exec::sleep;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestOutcome<T> = Result<T, Box<dyn error::Error>>;
type FrameMsg = (u8, Vec<u8>);

const REL_ID: u32 = 50_001;
const BEGIN_LSN: u64 = 0x20;
const END_LSN: u64 = 0x21;

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

fn encode_output(msg: &PgOutputMsg<'_>) -> io::Result<Vec<u8>> {
  let mut out = Vec::new();
  msg
    .encode(PgOutputVersion::V4, &mut out)
    .map_err(|err| io::Error::other(err.to_string()))?;
  Ok(out)
}

fn xlog_frame(payload: &[u8], wal_start: u64, wal_end: u64) -> io::Result<FrameMsg> {
  let msg = ReplMsg::XLogData {
    wal_start,
    wal_end,
    send_time: 1,
    data: payload,
  };
  let mut body = Vec::new();
  msg
    .encode(&mut body)
    .map_err(|err| io::Error::other(err.to_string()))?;
  Ok((b'd', body))
}

fn build_change_frames(table: &str, commit: bool) -> io::Result<Vec<FrameMsg>> {
  let relation = encode_output(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: REL_ID,
    nspname: "public",
    relname: table,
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
  })?;
  let begin = encode_output(&PgOutputMsg::Begin {
    final_lsn: BEGIN_LSN,
    commit_time: 1,
    xid: 11,
  })?;
  let update = encode_output(&PgOutputMsg::Update {
    stream_xid: None,
    rel_id: REL_ID,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"20")],
    },
  })?;
  let insert = encode_output(&PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: REL_ID,
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"2"), TupleValue::Text(b"200")],
    },
  })?;
  let mut frame_li = vec![
    (b'W', vec![0, 0, 0]),
    xlog_frame(&relation, 0, 1)?,
    xlog_frame(&begin, 1, 2)?,
    xlog_frame(&update, 2, 3)?,
    xlog_frame(&insert, 3, 4)?,
  ];
  if commit {
    let commit_msg = encode_output(&PgOutputMsg::Commit {
      flag: 0,
      commit_lsn: BEGIN_LSN,
      end_lsn: END_LSN,
      commit_time: 2,
    })?;
    frame_li.push(xlog_frame(&commit_msg, 4, END_LSN)?);
  } else {
    frame_li.push((b'E', Vec::new()));
  }
  Ok(frame_li)
}

fn parse_start_lsn(query: &str) -> u64 {
  let Some(pos) = query.find("LOGICAL ") else {
    return 0;
  };
  let rest = &query[pos + "LOGICAL ".len()..];
  let lsn = rest.split_whitespace().next().unwrap_or("0/0");
  let Some((hi, lo)) = lsn.split_once('/') else {
    return 0;
  };
  let hi = u64::from_str_radix(hi, 16).unwrap_or(0);
  let lo = u64::from_str_radix(lo, 16).unwrap_or(0);
  (hi << 32) | lo
}

async fn run_sql(
  session: &mut EmbedSqlSession<ProbeStore>,
  sql: &str,
) -> TestOutcome<Vec<Vec<Option<Vec<u8>>>>> {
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
        row_li.push(
          row
            .iter()
            .map(|cell| cell.map(|bytes| bytes.to_vec()))
            .collect(),
        );
      }
    }
  }
  Ok(row_li)
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row[idx]
    .as_deref()
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .unwrap_or_default()
}

type BuiltEngine = (Rc<EngineCtx<ProbeStore>>, ProbeStore, Rc<ProbeMetric>);

fn build_engine(event_li: Rc<RefCell<Vec<&'static str>>>) -> TestOutcome<BuiltEngine> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  *metric.rollback_event_li.borrow_mut() = Some(event_li);
  let engine = EngineCtx::from_backend_with_keyspace(client.clone(), keyspace, &cfg)?;
  Ok((Rc::new(engine), client, metric))
}

async fn load_sync_state(
  engine: &EngineCtx<ProbeStore>,
  key: &[u8],
) -> TestOutcome<Option<SubscriptionSyncState>> {
  let raw = engine
    .probe()
    .kv
    .get_raw(key, TimeoutBudget::empty())
    .await?;
  raw
    .map(|raw| SubscriptionSyncState::decode(&raw).map_err(|err| err.to_string().into()))
    .transpose()
}

struct ServerState {
  conn_cnt: u32,
  start_lsn_li: Vec<u64>,
  event_li: Rc<RefCell<Vec<&'static str>>>,
  metric: Rc<ProbeMetric>,
}

async fn serve_reconnect(listener: Listener, state: Rc<RefCell<ServerState>>) -> io::Result<()> {
  loop {
    let mut conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => *conn,
      _ => return Ok(()),
    };
    let conn_idx = {
      let mut st = state.borrow_mut();
      st.conn_cnt += 1;
      st.conn_cnt
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    loop {
      let Some(frame) = conn.read_frame().await? else {
        break;
      };
      if frame.tag != b'Q' {
        continue;
      }
      let query = String::from_utf8_lossy(frame.body)
        .trim_end_matches('\0')
        .to_owned();
      if query.starts_with("IDENTIFY_SYSTEM") {
        let row = data_row(&[Some(b"42"), Some(b"1"), Some(b"0/10"), Some(b"app")]);
        conn.write_frame(b'D', &row).await?;
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
      } else if query.starts_with("SELECT t.oid, t.typname") {
        conn.write_frame(b'Z', b"I").await?;
        conn.flush().await?;
      } else if query.starts_with("START_REPLICATION") {
        let lsn = parse_start_lsn(&query);
        {
          let mut st = state.borrow_mut();
          st.start_lsn_li.push(lsn);
          st.event_li
            .borrow_mut()
            .push(if conn_idx == 1 { "start_1" } else { "start_2" });
        }
        let commit = conn_idx >= 2;
        if conn_idx == 1 {
          let st = state.borrow();
          st.metric.rollback_cnt.set(0);
          st.metric.fail_rollback.set(true);
        }
        for (tag, body) in build_change_frames("r13p13_sub", commit)? {
          conn.write_frame(tag, &body).await?;
        }
        conn.flush().await?;
        if commit {
          // Keep the connection open briefly so the subscriber commits and
          // persists its cursor before the server closes.
          sleep(Duration::from_millis(200)).await;
          return Ok(());
        }
        break;
      }
    }
  }
}

#[hio::test]
async fn direct_stream_and_abort_retains_handle_until_retry_succeeds() -> TestResult {
  let event_li = Rc::new(RefCell::new(Vec::new()));
  let (engine, client, metric) = build_engine(Rc::clone(&event_li))?;
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  run_sql(
    &mut session,
    "CREATE TABLE public.r13p13_direct (id BIGINT PRIMARY KEY, v BIGINT)",
  )
  .await?;
  run_sql(
    &mut session,
    "INSERT INTO public.r13p13_direct (id, v) VALUES (1, 10)",
  )
  .await?;

  let listener = Listener::bind_tcp(
    hio::current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )?;
  let port = listener.tcp_addr()?.port();
  let server = async move {
    let Incoming::Conn(mut conn) = listener.accept().await? else {
      return Err(io::Error::other("expected a replication session"));
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    let _ = conn.read_frame().await?;
    for (tag, body) in build_change_frames("r13p13_direct", false)? {
      conn.write_frame(tag, &body).await?;
    }
    conn.flush().await?;
    Ok(())
  };

  let mut sink = EmbedInboundSink::new(
    InboundSinkStorage {
      backend: client.clone(),
    },
    Rc::clone(engine.probe().dir),
    OrgId::new(org.tenant_id),
    database.db_id,
    Rc::clone(engine.probe().auto_id),
  );
  metric.rollback_cnt.set(0);
  metric.fail_rollback.set(true);

  let client_fut = async {
    let mut cfg = SubscriberCfg::new("127.0.0.1", port, "rep", "app", "pw", "slot");
    cfg.ssl_mode = SslMode::Disable;
    let mut sub = PgReplSubscriber::connect(cfg).await?;
    sub.start_replication(0).await?;
    let abort = AbortSource::new().token();
    let res = sub.run(&mut sink, &abort).await;
    Ok::<_, Box<dyn error::Error>>((sub, res))
  };
  let (_, (sub, res)) = hio::try_join(
    async {
      server
        .await
        .map_err(|err| Box::new(err) as Box<dyn error::Error>)
    },
    client_fut,
  )
  .await?;

  assert_eq!(sub.applied_lsn(), 0);
  let err = res.err().ok_or("expected StreamAndAbort")?;
  let display = err.to_string();
  match err {
    ReplError::StreamAndAbort { stream, abort } => {
      assert!(display.contains(&stream.to_string()));
      assert!(display.contains("injected rollback failure"));
      assert!(
        matches!(abort.as_ref(), ReplError::Backend(msg) if msg.contains("injected rollback failure"))
      );
    }
    other => return Err(format!("expected StreamAndAbort, got {other:?}").into()),
  }
  assert!(
    sink.has_active_txn(),
    "failed abort must retain the active transaction handle"
  );
  assert_eq!(metric.rollback_cnt.get(), 1);
  assert!(
    sink.begin(1).await.is_err(),
    "starting a new transaction must fail while rollback is unconfirmed"
  );

  // Retrying abort clears the handle and leaves locks released.
  metric.fail_rollback.set(false);
  sink.abort().await?;
  assert!(!sink.has_active_txn());

  let row_li = run_sql(
    &mut session,
    "SELECT id, v FROM public.r13p13_direct ORDER BY id",
  )
  .await?;
  assert_eq!(row_li.len(), 1);
  assert_eq!(cell_txt(&row_li[0], 0), "1");
  assert_eq!(cell_txt(&row_li[0], 1), "10");

  // Confirm the row lock is gone by updating from an independent SQL session.
  run_sql(
    &mut session,
    "UPDATE public.r13p13_direct SET v = 11 WHERE id = 1",
  )
  .await?;
  Ok(())
}

#[hio::test]
async fn reconnect_waits_for_confirmed_cleanup_and_replays_once() -> TestResult {
  let event_li = Rc::new(RefCell::new(Vec::new()));
  let (engine, _client, metric) = build_engine(Rc::clone(&event_li))?;
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  run_sql(
    &mut session,
    "CREATE TABLE public.r13p13_sub (id BIGINT PRIMARY KEY, v BIGINT)",
  )
  .await?;
  run_sql(
    &mut session,
    "INSERT INTO public.r13p13_sub (id, v) VALUES (1, 10)",
  )
  .await?;

  let listener = Listener::bind_tcp(
    hio::current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )?;
  let port = listener.tcp_addr()?.port();
  let state = Rc::new(RefCell::new(ServerState {
    conn_cnt: 0,
    start_lsn_li: Vec::new(),
    event_li: Rc::clone(&event_li),
    metric: Rc::clone(&metric),
  }));
  let server_state = Rc::clone(&state);
  hio::spawn_local(async move {
    let _ = serve_reconnect(listener, server_state).await;
  });

  let create_sql = format!(
    "CREATE SUBSCRIPTION sub_r13p13 \
     CONNECTION 'host=127.0.0.1 port={port} user=alice password=pw dbname=app sslmode=disable' \
     PUBLICATION pub_r13p13 \
     WITH (copy_data = false, create_slot = false, slot_name = 'r13p13_slot')"
  );
  run_sql(&mut session, &create_sql).await?;

  let sub_oid = engine
    .probe()
    .dir
    .borrow()
    .subscription_li(OrgId::new(org.tenant_id), database.db_id)
    .find(|entry| entry.name == "sub_r13p13")
    .ok_or("subscription catalog entry missing")?
    .pg_oid;
  let sync_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, sub_oid);

  let mut saw_rollback_err = false;
  for _ in 0..80 {
    if event_li.borrow().contains(&"rollback_err") {
      saw_rollback_err = true;
      break;
    }
    sleep(Duration::from_millis(50)).await;
  }
  assert!(
    saw_rollback_err,
    "worker must attempt rollback cleanup on stream error"
  );
  metric.fail_rollback.set(false);
  let mut replayed = false;
  for _ in 0..80 {
    if load_sync_state(&engine, &sync_key)
      .await?
      .is_some_and(|s| s.applied_lsn == END_LSN)
    {
      replayed = true;
      break;
    }
    sleep(Duration::from_millis(50)).await;
  }
  assert!(replayed, "subscription must replay after rollback recovers");

  let _ = run_sql(&mut session, "DROP SUBSCRIPTION sub_r13p13").await;

  let after_li = run_sql(
    &mut session,
    "SELECT id, v FROM public.r13p13_sub ORDER BY id",
  )
  .await?;
  assert_eq!(after_li.len(), 2);
  assert_eq!(cell_txt(&after_li[0], 0), "1");
  assert_eq!(cell_txt(&after_li[0], 1), "20");
  assert_eq!(cell_txt(&after_li[1], 0), "2");
  assert_eq!(cell_txt(&after_li[1], 1), "200");

  assert_eq!(state.borrow().conn_cnt, 2);
  assert_eq!(state.borrow().start_lsn_li, vec![0, 0]);

  let events = event_li.borrow();
  let err_pos = events
    .iter()
    .position(|ev| *ev == "rollback_err")
    .ok_or("missing rollback_err event")?;
  let start2_pos = events
    .iter()
    .position(|ev| *ev == "start_2")
    .ok_or("missing start_2 event")?;
  assert!(
    err_pos < start2_pos,
    "rollback cleanup must run before second START_REPLICATION: {events:?}"
  );
  Ok(())
}
