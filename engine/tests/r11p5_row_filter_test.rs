//! r11p5: initial copy must apply publication row filters.
//!
//! A loopback publisher exposes publication table filters and evaluates the
//! `WHERE` clause of the emitted `COPY` query. Every scenario checks both the
//! rows actually transferred and the rows stored by the engine.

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
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_server::{Incoming, Listener};
use anydb_runtime::AnyDbConfig;
use hio::time::sleep;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestOutcome<T> = Result<T, Box<dyn error::Error>>;
type EngineHandle = Rc<EngineCtx<MockTiKvClient>>;
type FrameMsg = (u8, Vec<u8>);

const SLOT: &str = "r11p5_slot";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
  /// One publication restricts rows to `id = 1`.
  SingleFilter,
  /// Two publications publish the same table with overlapping filters.
  MultiFilterUnion,
  /// One restricted publication plus one unrestricted publication.
  UnrestrictedUnion,
  /// The published filter selects no row.
  NoMatch,
  /// The publisher omits the row filter field from the metadata row.
  MissingMetadata,
  /// The first copy stream is interrupted and the retry must finish cleanly.
  InterruptThenRecover,
}

struct ServerState {
  scenario: Scenario,
  conn_cnt: u32,
  copy_cnt: u32,
  allow_success: bool,
  finished: bool,
  log: Vec<String>,
}

impl ServerState {
  fn new(scenario: Scenario) -> Self {
    Self {
      scenario,
      conn_cnt: 0,
      copy_cnt: 0,
      allow_success: false,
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

fn metadata_rows() -> Reply {
  Reply::frames(vec![
    (
      b'D',
      data_row(&[
        Some(b"40001"),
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
        Some(b"40001"),
        Some(b"d"),
        Some(b"2"),
        Some(b"v"),
        Some(b"20"),
        Some(b"-1"),
        Some(b"f"),
      ]),
    ),
    (b'Z', b"I".to_vec()),
  ])
}

fn discovery_reply(state: &ServerState, query: &str) -> Reply {
  if !query.contains("rowfilter") {
    // The legacy query shape would let the unfixed subscriber copy whole tables.
    return Reply::frames(vec![
      (b'D', data_row(&[Some(b"public"), Some(b"r11p5_t")])),
      (b'Z', b"I".to_vec()),
    ]);
  }
  let rows: Vec<Vec<Option<&[u8]>>> = match state.scenario {
    Scenario::SingleFilter | Scenario::InterruptThenRecover => vec![vec![
      Some(b"public"),
      Some(b"r11p5_t"),
      Some(b"id = 1"),
    ]],
    Scenario::MultiFilterUnion => vec![
      vec![Some(b"public"), Some(b"r11p5_t"), Some(b"id = 1")],
      vec![Some(b"public"), Some(b"r11p5_t"), Some(b"id = 2")],
    ],
    Scenario::UnrestrictedUnion => vec![
      vec![Some(b"public"), Some(b"r11p5_t"), Some(b"id = 1")],
      vec![Some(b"public"), Some(b"r11p5_t"), None],
    ],
    Scenario::NoMatch => vec![vec![
      Some(b"public"),
      Some(b"r11p5_t"),
      Some(b"id = 999"),
    ]],
    Scenario::MissingMetadata => vec![vec![Some(b"public"), Some(b"r11p5_t")]],
  };
  let mut frames: Vec<FrameMsg> = rows.into_iter().map(|row| (b'D', data_row(&row))).collect();
  frames.push((b'Z', b"I".to_vec()));
  Reply::frames(frames)
}

fn copy_reply(state: &mut ServerState, query: &str) -> io::Result<Reply> {
  state.copy_cnt += 1;
  if state.scenario == Scenario::InterruptThenRecover && !state.allow_success {
    if state.copy_cnt == 1 {
      // Send one row of the filtered stream and drop the connection before
      // the COPY completes; the partial transaction must be rolled back.
      return Ok(
        Reply::frames(vec![
          (b'H', vec![0, 0, 0]),
          (b'd', b"1\t10\n".to_vec()),
        ])
        .close(),
      );
    }
    return Ok(error_reply("08006", "simulated copy failure"));
  }
  let body: Vec<u8> = if query.contains("WHERE") {
    if query.contains("id = 1") && query.contains("id = 2") && query.contains(" OR ") {
      b"1\t10\n2\t20\n".to_vec()
    } else if query.contains("id = 1") {
      b"1\t10\n".to_vec()
    } else if query.contains("id = 999") {
      Vec::new()
    } else {
      return Ok(error_reply(
        "42601",
        &format!("unexpected COPY filter: {query}"),
      ));
    }
  } else {
    b"1\t10\n2\t20\n".to_vec()
  };
  let row_cnt = body.iter().filter(|byte| **byte == b'\n').count();
  let command = format!("COPY {row_cnt}\0");
  Ok(Reply::frames(vec![
    (b'H', vec![0, 0, 0]),
    (b'd', body),
    (b'c', Vec::new()),
    (b'C', command.into_bytes()),
    (b'Z', b"I".to_vec()),
  ]))
}

fn build_reply(state: &mut ServerState, query: &str) -> io::Result<Reply> {
  let trimmed = query.trim_start();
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
  if trimmed.starts_with("BEGIN") {
    return Ok(ready_reply(b'T'));
  }
  if trimmed.starts_with("ROLLBACK") || trimmed.starts_with("COMMIT") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.contains("pg_catalog.pg_publication_tables") {
    return Ok(discovery_reply(state, trimmed));
  }
  if trimmed.contains("pg_get_publication_tables") && trimmed.contains("gpt.attrs") {
    return Ok(Reply::frames(vec![
      (b'D', data_row(&[None])),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    return Ok(metadata_rows());
  }
  if trimmed.starts_with("COPY ") {
    return copy_reply(state, trimmed);
  }
  if trimmed.starts_with("START_REPLICATION") {
    state.finished = true;
    return Ok(Reply::frames(vec![(b'W', vec![0, 0, 0])]));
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
        let reply = build_reply(&mut state, &query)?;
        if state.finished {
          reply.close()
        } else {
          reply
        }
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
    "CREATE TABLE r11p5_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  let conninfo = format!(
    "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
  );
  let ddl = format!(
    "CREATE SUBSCRIPTION r11p5_sub CONNECTION '{conninfo}' PUBLICATION pub_r11p5 \
     WITH (enabled = true, create_slot = false, copy_data = true, slot_name = '{SLOT}')"
  );
  run_sql(&mut session, &ddl).await?;
  let pg_oid = {
    let dir = engine.probe().dir.borrow();
    dir
      .subscription_li(org.org_id, database.db_id)
      .find(|entry| entry.name == "r11p5_sub")
      .map(|entry| entry.pg_oid)
      .ok_or("missing r11p5 subscription entry")?
  };
  let sync_key = subscription_state_key(org.org_id, database.db_id, pg_oid);
  Ok((engine, session, state, sync_key))
}

async fn wait_ready(
  engine: &EngineCtx<MockTiKvClient>,
  state: &Rc<RefCell<ServerState>>,
  sync_key: &[u8],
) -> TestOutcome<()> {
  for _ in 0..500 {
    if load_sync_state(engine, sync_key)
      .await?
      .is_some_and(|sync| sync.is_table_ready("public", "r11p5_t"))
    {
      return Ok(());
    }
    sleep(Duration::from_millis(10)).await;
  }
  Err(format!("subscription did not finish; log: {:?}", state.borrow().log).into())
}

async fn run_filter_case(scenario: Scenario) -> TestOutcome<Vec<(i64, i64)>> {
  let (engine, mut session, state, sync_key) = prepare_subscription(scenario).await?;
  wait_ready(&engine, &state, &sync_key).await?;
  let rows = run_sql(&mut session, "SELECT id, v FROM r11p5_t ORDER BY id").await?;
  let copy_li: Vec<String> = state
    .borrow()
    .log
    .iter()
    .filter(|query| query.starts_with("COPY "))
    .cloned()
    .collect();
  assert_eq!(copy_li.len(), 1, "expected one initial COPY: {copy_li:?}");
  let copy = &copy_li[0];
  match scenario {
    Scenario::SingleFilter => {
      assert!(
        copy.contains("COPY (SELECT") && copy.contains("WHERE (id = 1)"),
        "single filter must reach the source query: {copy}"
      );
    }
    Scenario::MultiFilterUnion => {
      assert!(
        copy.contains("WHERE (id = 1) OR (id = 2)"),
        "multiple publication filters must union: {copy}"
      );
    }
    Scenario::UnrestrictedUnion => {
      assert!(
        !copy.contains("WHERE"),
        "an unrestricted publication must copy the whole table: {copy}"
      );
    }
    Scenario::NoMatch => {
      assert!(
        copy.contains("WHERE (id = 999)"),
        "non-matching filter must reach the source query: {copy}"
      );
    }
    _ => {}
  }
  Ok(
    rows
      .iter()
      .map(|row| {
        (
          cell_txt(row, 0).parse::<i64>().unwrap_or_default(),
          cell_txt(row, 1).parse::<i64>().unwrap_or_default(),
        )
      })
      .collect(),
  )
}

#[hio::test]
async fn r11p5_initial_copy_applies_single_filter() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filter_case(Scenario::SingleFilter).await?;
    assert_eq!(rows, vec![(1, 10)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_initial_copy_unions_overlapping_filters() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filter_case(Scenario::MultiFilterUnion).await?;
    assert_eq!(rows, vec![(1, 10), (2, 20)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_unrestricted_publication_copies_whole_table() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filter_case(Scenario::UnrestrictedUnion).await?;
    assert_eq!(rows, vec![(1, 10), (2, 20)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_filter_without_match_copies_zero_rows() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filter_case(Scenario::NoMatch).await?;
    assert!(rows.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_missing_filter_metadata_stops_sync() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, _session, state, sync_key) =
      prepare_subscription(Scenario::MissingMetadata).await?;
    let mut discovered = false;
    for _ in 0..200 {
      if state.borrow().saw("rowfilter") {
        discovered = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(discovered, "discovery query was never issued");
    sleep(Duration::from_millis(50)).await;
    assert!(
      !state.borrow().saw("COPY "),
      "missing metadata must stop before COPY"
    );
    let ready = load_sync_state(&engine, &sync_key)
      .await?
      .is_some_and(|sync| sync.is_table_ready("public", "r11p5_t"));
    assert!(!ready, "metadata failure must not mark the table ready");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_interrupted_copy_recovers_without_early_ready_or_duplicates() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      prepare_subscription(Scenario::InterruptThenRecover).await?;
    let mut interrupted = false;
    for _ in 0..300 {
      if state.borrow().copy_cnt >= 2 {
        interrupted = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(interrupted, "copy retries were not reached");
    sleep(Duration::from_millis(20)).await;
    let sync = load_sync_state(&engine, &sync_key).await?;
    assert_ne!(
      sync.as_ref().and_then(|row| row.table_phase("public", "r11p5_t")),
      Some(SubTablePhase::Ready),
      "an interrupted copy must not mark the table ready"
    );
    let mid_rows = run_sql(&mut session, "SELECT id, v FROM r11p5_t ORDER BY id").await?;
    assert!(mid_rows.is_empty(), "partial COPY rows must be rolled back");

    state.borrow_mut().allow_success = true;
    wait_ready(&engine, &state, &sync_key).await?;
    let rows = run_sql(&mut session, "SELECT id, v FROM r11p5_t ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p5_local_publisher_metadata_describes_requested_fields() -> io::Result<()> {
  let body: TestResult = async {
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
      "CREATE TABLE t_pub (id int8 PRIMARY KEY, v text)",
    )
    .await?;
    run_sql(&mut session, "CREATE PUBLICATION pub_a FOR TABLE t_pub").await?;

    let pub_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT schemaname, tablename, rowfilter \
       FROM pg_catalog.pg_publication_tables \
       WHERE pubname IN ('pub_a') \
       ORDER BY schemaname, tablename, rowfilter",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(pub_row_li[0].len(), 3, "rowfilter column must be present");
    assert_eq!(cell_txt(&pub_row_li[0], 0), "public");
    assert_eq!(cell_txt(&pub_row_li[0], 1), "t_pub");
    assert!(pub_row_li[0][2].is_none(), "local publications have no filter");

    let meta_row_li = run_sql(
      &mut session,
      "SELECT c.oid, c.relreplident, a.attname, a.atttypid, a.atttypmod, \
              COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = 'public' AND c.relname = 't_pub' \
         AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
       ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(meta_row_li.len(), 2);
    assert_eq!(meta_row_li[0].len(), 6, "atttypmod column must be present");
    assert_eq!(cell_txt(&meta_row_li[0], 2), "id");
    assert_eq!(cell_txt(&meta_row_li[0], 4), "-1");
    assert_eq!(cell_txt(&meta_row_li[0], 5), "t");
    assert_eq!(cell_txt(&meta_row_li[1], 5), "f");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
