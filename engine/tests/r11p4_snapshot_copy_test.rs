//! r11p4: initial copy must reuse the slot-creation transaction snapshot.
//!
//! A loopback publisher mimics PostgreSQL's exported-snapshot lifetime: the
//! snapshot returned by `CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` is
//! cleared by the next command on the same connection. The subscription worker
//! must instead open one read-only repeatable-read transaction, create the slot
//! with `SNAPSHOT 'use'`, copy every table and commit inside that transaction.

use core::time::Duration;
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx,
  auth::auth_lookup,
  engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplMsg, SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_server::{Incoming, Listener};
use anydb_runtime::AnyDbConfig;
use hio::time::sleep;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestOutcome<T> = Result<T, Box<dyn error::Error>>;
type EngineHandle = Rc<EngineCtx<MockTiKvClient>>;
type FrameMsg = (u8, Vec<u8>);

const SLOT: &str = "r11p4_slot";
const REL_ID: u32 = 40_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
  /// Normal copy followed by an incremental transaction.
  Incremental,
  /// Drop the connection immediately after creating the slot once.
  DisconnectAfterSlot,
  /// Reject the snapshot transaction `COMMIT` on the first attempt.
  FailCommit,
}

struct ServerState {
  scenario: Scenario,
  conn_cnt: u32,
  commit_failed: bool,
  finished: bool,
  log: Vec<String>,
}

impl ServerState {
  fn new(scenario: Scenario) -> Self {
    Self {
      scenario,
      conn_cnt: 0,
      commit_failed: false,
      finished: false,
      log: Vec::new(),
    }
  }

  fn saw(&self, needle: &str) -> bool {
    self.log.iter().any(|query| query.contains(needle))
  }
}

struct Reply {
  frames: Vec<FrameMsg>,
  close: bool,
}

impl Reply {
  fn frames(frames: Vec<FrameMsg>) -> Self {
    Self {
      frames,
      close: false,
    }
  }

  fn close(mut self) -> Self {
    self.close = true;
    self
  }
}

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

fn error_frame(code: &str, message: &str) -> Vec<u8> {
  let mut out = Vec::new();
  for (tag, value) in [
    (b'S', "ERROR"),
    (b'V', "ERROR"),
    (b'C', code),
    (b'M', message),
  ] {
    out.push(tag);
    out.extend_from_slice(value.as_bytes());
    out.push(0);
  }
  out.push(0);
  out
}

fn error_reply(code: &str, message: &str) -> Reply {
  Reply::frames(vec![
    (b'E', error_frame(code, message)),
    (b'Z', b"I".to_vec()),
  ])
}

fn ready_reply(status: u8) -> Reply {
  Reply::frames(vec![(b'Z', vec![status])])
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

fn stream_frames() -> io::Result<Vec<FrameMsg>> {
  let relation = encode_output(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: REL_ID,
    nspname: "public",
    relname: "r11p4_t",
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
    final_lsn: 0x2f,
    commit_time: 1,
    xid: 9,
  })?;
  let insert = encode_output(&PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: REL_ID,
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"3"), TupleValue::Text(b"30")],
    },
  })?;
  let update = encode_output(&PgOutputMsg::Update {
    stream_xid: None,
    rel_id: REL_ID,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"2")],
    })),
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"2"), TupleValue::Text(b"22")],
    },
  })?;
  let delete = encode_output(&PgOutputMsg::Delete {
    stream_xid: None,
    rel_id: REL_ID,
    old: OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    }),
  })?;
  let commit = encode_output(&PgOutputMsg::Commit {
    flag: 0,
    commit_lsn: 0x2f,
    end_lsn: 0x30,
    commit_time: 2,
  })?;
  let mut frames = vec![(b'W', vec![0, 0, 0])];
  for (idx, payload) in [&relation, &begin, &insert, &update, &delete, &commit]
    .into_iter()
    .enumerate()
  {
    frames.push(xlog_frame(payload, idx as u64, idx as u64 + 1)?);
  }
  Ok(frames)
}

struct ConnState {
  in_txn: bool,
  exported_snapshot: Option<String>,
}

fn build_reply(state: &mut ServerState, conn: &mut ConnState, query: &str) -> io::Result<Reply> {
  let trimmed = query.trim_start();
  if conn.exported_snapshot.is_some() && !trimmed.starts_with("SET TRANSACTION SNAPSHOT") {
    // PostgreSQL drops an exported snapshot at the next command on the
    // connection, including `BEGIN`.
    conn.exported_snapshot = None;
  }
  if trimmed.starts_with("IDENTIFY_SYSTEM") {
    return Ok(Reply::frames(vec![
      (
        b'D',
        data_row(&[Some(b"42"), Some(b"1"), Some(b"0/10"), Some(b"app")]),
      ),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("SELECT t.oid, t.typname") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("SELECT DISTINCT schemaname, tablename") {
    return Ok(Reply::frames(vec![
      (b'D', data_row(&[Some(b"public"), Some(b"r11p4_t"), None])),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("BEGIN") {
    conn.in_txn = true;
    return Ok(ready_reply(b'T'));
  }
  if trimmed.starts_with("ROLLBACK") {
    conn.in_txn = false;
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("COMMIT") {
    conn.in_txn = false;
    if state.scenario == Scenario::FailCommit && !state.commit_failed {
      state.commit_failed = true;
      state.finished = true;
      return Ok(error_reply("08006", "simulated remote commit failure").close());
    }
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("DROP_REPLICATION_SLOT") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("CREATE_REPLICATION_SLOT") {
    let use_snapshot = trimmed.contains("SNAPSHOT 'use'");
    let export_snapshot = trimmed.contains("SNAPSHOT 'export'");
    if use_snapshot {
      if !conn.in_txn {
        return Ok(error_reply(
          "25001",
          "CREATE_REPLICATION_SLOT SNAPSHOT 'use' must be called inside a transaction block",
        ));
      }
      let reply = Reply::frames(vec![
        (
          b'D',
          data_row(&[Some(SLOT.as_bytes()), Some(b"0/10"), None]),
        ),
        (b'Z', b"I".to_vec()),
      ]);
      if state.scenario == Scenario::DisconnectAfterSlot && state.conn_cnt == 1 {
        return Ok(reply.close());
      }
      return Ok(reply);
    }
    if export_snapshot {
      conn.exported_snapshot = Some(SLOT.to_owned());
      let reply = Reply::frames(vec![
        (
          b'D',
          data_row(&[Some(SLOT.as_bytes()), Some(b"0/10"), Some(SLOT.as_bytes())]),
        ),
        (b'Z', b"I".to_vec()),
      ]);
      if state.scenario == Scenario::DisconnectAfterSlot && state.conn_cnt == 1 {
        return Ok(reply.close());
      }
      return Ok(reply);
    }
    return Ok(error_reply("42601", "missing SNAPSHOT option"));
  }
  if trimmed.starts_with("SET TRANSACTION SNAPSHOT") {
    let found = conn
      .exported_snapshot
      .as_deref()
      .is_some_and(|name| trimmed.contains(&format!("'{name}'")));
    if conn.in_txn && found {
      return Ok(ready_reply(b'I'));
    }
    return Ok(error_reply(
      "22023",
      &format!("snapshot \"{}\" does not exist", SLOT),
    ));
  }
  if trimmed.contains("pg_get_publication_tables") && trimmed.contains("gpt.attrs") {
    return Ok(Reply::frames(vec![
      (b'D', data_row(&[None])),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    return Ok(Reply::frames(vec![
      (
        b'D',
        data_row(&[
          Some(b"40000"),
          Some(b"d"),
          Some(b"1"),
          Some(b"id"),
          Some(b"20"),
          Some(b"-1"),
          Some(b"t"),
        ]),
      ),
      (
        b'D',
        data_row(&[
          Some(b"40000"),
          Some(b"d"),
          Some(b"2"),
          Some(b"v"),
          Some(b"20"),
          Some(b"-1"),
          Some(b"f"),
        ]),
      ),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("COPY ") {
    return Ok(Reply::frames(vec![
      (b'H', vec![0, 0, 0]),
      (b'd', b"1\t10\n2\t20\n".to_vec()),
      (b'c', Vec::new()),
      (b'C', b"COPY 2\0".to_vec()),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("START_REPLICATION") {
    if state.scenario == Scenario::DisconnectAfterSlot {
      return Ok(Reply::frames(vec![(b'W', vec![0, 0, 0])]));
    }
    return Ok(Reply::frames(stream_frames()?));
  }
  Ok(error_reply(
    "0A000",
    &format!("unexpected query: {trimmed}"),
  ))
}

async fn serve(listener: Listener, state: Rc<RefCell<ServerState>>) -> io::Result<()> {
  loop {
    let mut conn = match listener
      .accept()
      .await
      .map_err(|err| io::Error::other(err.to_string()))?
    {
      Incoming::Conn(conn) => conn,
      _ => return Err(io::Error::other("expected a replication session")),
    };
    state.borrow_mut().conn_cnt += 1;
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    let mut conn_state = ConnState {
      in_txn: false,
      exported_snapshot: None,
    };
    loop {
      let frame = match conn.read_frame().await? {
        Some(frame) => frame,
        None => break,
      };
      if frame.tag != b'Q' {
        continue;
      }
      let query = String::from_utf8_lossy(frame.body)
        .trim_end_matches('\0')
        .to_owned();
      let reply = {
        let mut state = state.borrow_mut();
        state.log.push(query.clone());
        let reply = build_reply(&mut state, &mut conn_state, &query)?;
        if state.finished { reply.close() } else { reply }
      };
      for (tag, body) in &reply.frames {
        conn.write_frame(*tag, body).await?;
      }
      conn.flush().await?;
      if reply.close {
        break;
      }
    }
    if state.borrow().finished {
      return Ok(());
    }
  }
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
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

fn build_engine() -> TestOutcome<EngineHandle> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let keyspace = match cluster.codec(&cfg.keyspace) {
    Ok(codec) => codec,
    Err(_) => {
      let meta = cluster.add_keyspace(&cfg.keyspace);
      let raw = meta.id.ok_or("simulator keyspace has no id")?;
      let id = KeyspaceId::new(raw.min(0x00FF_FFFF)).map_err(|err| err.to_string())?;
      KeyspaceCodec::new(id, &meta.name)
    }
  };
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), &cfg)?;
  Ok(Rc::new(engine))
}

async fn load_sync_state(
  engine: &EngineCtx<MockTiKvClient>,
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

async fn prepare_subscription(
  scenario: Scenario,
) -> TestOutcome<(
  EngineHandle,
  EmbedSqlSession<MockTiKvClient>,
  Rc<RefCell<ServerState>>,
  Vec<u8>,
)> {
  let listener = Listener::bind_tcp(
    hio::current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )
  .map_err(|err| io::Error::other(err.to_string()))?;
  let port = listener
    .tcp_addr()
    .map_err(|err| io::Error::other(err.to_string()))?
    .port();
  let state = Rc::new(RefCell::new(ServerState::new(scenario)));
  let server_state = Rc::clone(&state);
  hio::spawn_local(async move {
    let _ = serve(listener, server_state).await;
  });

  let engine = build_engine()?;
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org.clone(), database.clone(), role)
    .identity
    .clone();
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  run_sql(
    &mut session,
    "CREATE TABLE r11p4_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  let conninfo = format!(
    "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
  );
  let ddl = format!(
    "CREATE SUBSCRIPTION r11p4_sub CONNECTION '{conninfo}' PUBLICATION pub_r11p4 \
     WITH (enabled = true, create_slot = true, copy_data = true)"
  );
  run_sql(&mut session, &ddl).await?;
  let pg_oid = {
    let dir = engine.probe().dir.borrow();
    dir
      .subscription_li(org.org_id, database.db_id)
      .find(|entry| entry.name == "r11p4_sub")
      .map(|entry| entry.pg_oid)
      .ok_or("missing r11p4 subscription entry")?
  };
  let sync_key = subscription_state_key(org.org_id, database.db_id, pg_oid);
  Ok((engine, session, state, sync_key))
}

#[hio::test]
async fn r11p4_initial_copy_reuses_slot_transaction_snapshot() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      prepare_subscription(Scenario::Incremental).await?;
    let mut reached = false;
    for _ in 0..200 {
      if state.borrow().saw("START_REPLICATION")
        && load_sync_state(&engine, &sync_key)
          .await?
          .is_some_and(|row| row.is_table_ready("public", "r11p4_t") && row.applied_lsn >= 0x30)
      {
        reached = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      reached,
      "initial copy and incremental stream did not complete; log: {:?}",
      state.borrow().log
    );
    let rows = run_sql(&mut session, "SELECT id, v FROM r11p4_t ORDER BY id").await?;
    assert_eq!(
      rows.len(),
      2,
      "initial copy plus incremental changes must not duplicate rows"
    );
    assert_eq!(cell_txt(&rows[0], 0), "2");
    assert_eq!(cell_txt(&rows[0], 1), "22");
    assert_eq!(cell_txt(&rows[1], 0), "3");
    assert_eq!(cell_txt(&rows[1], 1), "30");

    let log = state.borrow().log.clone();
    let begin_idx = log
      .iter()
      .position(|query| query.starts_with("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ"))
      .ok_or_else(|| io::Error::other("initial copy must open a repeatable-read transaction"))?;
    let create_idx = log
      .iter()
      .position(|query| query.starts_with("CREATE_REPLICATION_SLOT"))
      .ok_or_else(|| io::Error::other("missing slot creation"))?;
    let copy_idx = log
      .iter()
      .position(|query| query.starts_with("COPY "))
      .ok_or_else(|| io::Error::other("missing initial COPY"))?;
    let commit_idx = log
      .iter()
      .position(|query| query.starts_with("COMMIT"))
      .ok_or_else(|| io::Error::other("missing snapshot transaction COMMIT"))?;
    assert!(
      begin_idx < create_idx,
      "slot creation must run inside the snapshot transaction"
    );
    assert!(
      create_idx < copy_idx,
      "initial copy must run inside the slot transaction"
    );
    assert!(
      copy_idx < commit_idx,
      "copy must complete before the snapshot transaction commits"
    );
    assert!(
      log[create_idx].contains("SNAPSHOT 'export'"),
      "slot creation must export the snapshot for the copy transaction: {}",
      log[create_idx]
    );
    let snapshot_idx = log
      .iter()
      .position(|query| query.starts_with("SET TRANSACTION SNAPSHOT"))
      .ok_or_else(|| io::Error::other("missing snapshot import"))?;
    assert!(
      create_idx < snapshot_idx && snapshot_idx < copy_idx,
      "the copy transaction must import the slot snapshot before COPY"
    );
    assert!(
      !log.iter().any(|query| query.contains("SNAPSHOT 'use'")),
      "SNAPSHOT 'use' cannot read the publisher session snapshot"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p4_disconnect_after_slot_creation_retries_with_snapshot_transaction() -> io::Result<()>
{
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      prepare_subscription(Scenario::DisconnectAfterSlot).await?;
    let mut reached = false;
    for _ in 0..200 {
      let retried = {
        let state = state.borrow();
        state.conn_cnt >= 2 && state.saw("START_REPLICATION")
      };
      if retried
        && load_sync_state(&engine, &sync_key)
          .await?
          .is_some_and(|row| row.is_table_ready("public", "r11p4_t"))
      {
        reached = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      reached,
      "disconnect retry did not finish the initial copy; log: {:?}",
      state.borrow().log
    );
    let rows = run_sql(&mut session, "SELECT id, v FROM r11p4_t ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "20");
    let state = state.borrow();
    assert!(state.conn_cnt >= 2, "a dropped connection must be retried");
    assert!(
      state.saw("DROP_REPLICATION_SLOT"),
      "retry must drop the slot owned by this subscription before recreating it"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p4_remote_commit_failure_does_not_mark_copy_ready() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, _session, state, sync_key) = prepare_subscription(Scenario::FailCommit).await?;
    let mut failed = false;
    for _ in 0..200 {
      if state.borrow().commit_failed {
        failed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      failed,
      "the simulated remote commit failure was not reached"
    );
    // Let the worker observe the remote commit error and reset its durable
    // synchronization state before checking that nothing stayed complete.
    for _ in 0..20 {
      sleep(Duration::from_millis(10)).await;
    }
    let sync = load_sync_state(&engine, &sync_key).await?;
    if let Some(sync) = sync {
      assert_ne!(
        sync.table_phase("public", "r11p4_t"),
        Some(SubTablePhase::Ready),
        "a failed remote COMMIT must not leave the table marked Ready"
      );
      assert_eq!(
        sync.applied_lsn, 0,
        "recovery must clear the consistent point before recreating the slot"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
