//! r11p6: initial copy must project only columns published by every subscribed publication.
//!
//! A loopback publisher returns per-publication attribute sets as `int2vector`
//! and serves `COPY` rows for the projected columns. Every scenario checks the
//! COPY projection on the wire and the rows stored by the engine.

use core::time::Duration;
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx,
  auth::auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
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

const SLOT: &str = "r11p6_slot";
const REL_ID: u32 = 50_000;
const TABLE: &str = "r11p6_t";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
  /// Text copy of a table with dropped-column gaps and a reordered column list.
  TextFiltered,
  /// Binary copy of the same filtered relation.
  BinaryFiltered,
  /// Two publications agree on the column list.
  MultiPublicationAgree,
  /// Unrestricted publication copies every ordinary column.
  AllColumns,
  /// Two publications disagree on the column list.
  ColumnListConflict,
  /// The stream reconnects after the table is ready; the default must stay.
  TextReconnect,
}

struct ServerState {
  scenario: Scenario,
  conn_cnt: u32,
  copy_cnt: u32,
  finished: bool,
  log: Vec<String>,
}

impl ServerState {
  fn new(scenario: Scenario) -> Self {
    Self {
      scenario,
      conn_cnt: 0,
      copy_cnt: 0,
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

fn select_expr_li(flat: &str) -> Vec<String> {
  let lower = flat.to_ascii_lowercase();
  let Some(select_at) = lower.find("select") else {
    return Vec::new();
  };
  let mut start = select_at + 6;
  let rest = flat[start..].trim_start();
  if rest.len() >= 8 && rest[..8].eq_ignore_ascii_case("distinct") {
    start += flat[start..].len() - rest.len() + 8;
  }
  let Some(from_rel) = flat[start..].to_ascii_lowercase().find(" from ") else {
    return Vec::new();
  };
  let body = &flat[start..start + from_rel];
  let mut out = Vec::new();
  let mut depth = 0_i32;
  let mut begin = 0_usize;
  for (idx, ch) in body.char_indices() {
    match ch {
      '(' => depth += 1,
      ')' => depth -= 1,
      ',' if depth == 0 => {
        out.push(body[begin..idx].trim().to_owned());
        begin = idx + 1;
      }
      _ => {}
    }
  }
  let last = body[begin..].trim();
  if !last.is_empty() {
    out.push(last.to_owned());
  }
  out
}

type MetaColumn = (i16, &'static str, bool, i64);

fn metadata_col_li() -> Vec<MetaColumn> {
  // attnums 2 and 4 are dropped slots, leaving gaps; v (attnum 3) is unpublished.
  vec![(1, "id", true, 5), (3, "v", false, 9), (5, "w", false, 7)]
}

fn metadata_rows(query: &str) -> Reply {
  let expr_li = select_expr_li(query);
  let mut frames = Vec::new();
  for (attnum, name, is_key, _) in metadata_col_li() {
    let attnum_buf = attnum.to_string();
    let mut field_li: Vec<Option<Vec<u8>>> = Vec::with_capacity(expr_li.len());
    for expr in &expr_li {
      let low = expr.to_ascii_lowercase();
      let value: Option<Vec<u8>> = if low.ends_with("c.oid") || low == "oid" {
        Some(REL_ID.to_string().into_bytes())
      } else if low.ends_with("c.relreplident") || low == "relreplident" {
        Some(vec![b'd'])
      } else if low == "a.attnum" {
        Some(attnum_buf.as_bytes().to_vec())
      } else if low == "a.attname" {
        Some(name.as_bytes().to_vec())
      } else if low == "a.atttypid" {
        Some(b"20".to_vec())
      } else if low == "a.atttypmod" {
        Some(b"-1".to_vec())
      } else if low.contains("indkey") {
        Some(if is_key { b"t".to_vec() } else { b"f".to_vec() })
      } else {
        return error_reply("0A000", &format!("unexpected metadata expr: {expr}"));
      };
      field_li.push(value);
    }
    let field_ref_li: Vec<Option<&[u8]>> = field_li.iter().map(Option::as_deref).collect();
    frames.push((b'D', data_row(&field_ref_li)));
  }
  frames.push((b'Z', b"I".to_vec()));
  Reply::frames(frames)
}

fn attrs_reply(state: &ServerState, query: &str) -> Reply {
  let rows: Vec<Option<&[u8]>> = match state.scenario {
    Scenario::AllColumns => vec![None],
    Scenario::ColumnListConflict => vec![Some(b"1"), Some(b"5 1")],
    _ => vec![Some(b"5 1")],
  };
  if !query.contains("'pub_a'") || !query.contains("'pub_b'") {
    return error_reply("0A000", "attrs query must name every publication");
  }
  let mut frames: Vec<FrameMsg> = rows.iter().map(|row| (b'D', data_row(&[*row]))).collect();
  frames.push((b'Z', b"I".to_vec()));
  Reply::frames(frames)
}

fn copy_projection_li(query: &str) -> Vec<String> {
  let body = if let Some(pos) = query.find("COPY (SELECT ") {
    let rest = &query[pos + "COPY (SELECT ".len()..];
    let end = rest.find(" FROM ").unwrap_or(rest.len());
    &rest[..end]
  } else if let Some(open) = query.find('(') {
    let rest = &query[open + 1..];
    let end = rest.find(')').unwrap_or(rest.len());
    &rest[..end]
  } else {
    ""
  };
  body
    .split(',')
    .filter_map(|raw| {
      let name = raw.trim().trim_matches('"').trim();
      (!name.is_empty()).then(|| name.to_owned())
    })
    .collect()
}

fn source_value_query(name: &str) -> Option<(Vec<u8>, i64)> {
  let value = match name {
    "id" => 5,
    "v" => 9,
    "w" => 7,
    _ => return None,
  };
  Some((value.to_string().into_bytes(), value))
}

fn copy_reply(state: &mut ServerState, query: &str) -> io::Result<Reply> {
  state.copy_cnt += 1;
  let projection = copy_projection_li(query);
  if projection.is_empty() {
    return Ok(error_reply("42601", "COPY query has no projection"));
  }
  let binary = query.contains("FORMAT binary");
  let mut body = Vec::new();
  if binary {
    body.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    body.extend_from_slice(&0_u32.to_be_bytes());
    body.extend_from_slice(&0_u32.to_be_bytes());
    body.extend_from_slice(&(projection.len() as i16).to_be_bytes());
    for name in &projection {
      let Some((_, value)) = source_value_query(name) else {
        return Ok(error_reply("42703", &format!("unknown column {name}")));
      };
      body.extend_from_slice(&8_i32.to_be_bytes());
      body.extend_from_slice(&value.to_be_bytes());
    }
    body.extend_from_slice(&(-1_i16).to_be_bytes());
  } else {
    for (idx, name) in projection.iter().enumerate() {
      let Some((text, _)) = source_value_query(name) else {
        return Ok(error_reply("42703", &format!("unknown column {name}")));
      };
      if idx > 0 {
        body.push(b'\t');
      }
      body.extend_from_slice(&text);
    }
    body.push(b'\n');
  }
  Ok(Reply::frames(vec![
    (b'H', vec![u8::from(binary), 0, 0]),
    (b'd', body),
    (b'c', Vec::new()),
    (b'C', b"COPY 1\0".to_vec()),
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
  if trimmed.starts_with("ROLLBACK") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("COMMIT") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.contains("pg_catalog.pg_publication_tables") {
    return Ok(Reply::frames(vec![
      (
        b'D',
        data_row(&[Some(b"public"), Some(TABLE.as_bytes()), None]),
      ),
      (b'Z', b"I".to_vec()),
    ]));
  }
  if trimmed.contains("pg_get_publication_tables") && trimmed.contains("gpt.attrs") {
    return Ok(attrs_reply(state, trimmed));
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    return Ok(metadata_rows(trimmed));
  }
  if trimmed.starts_with("COPY ") {
    return copy_reply(state, trimmed);
  }
  if trimmed.starts_with("START_REPLICATION") {
    let reply = Reply::frames(vec![(b'W', vec![0, 0, 0])]);
    if state.scenario == Scenario::TextReconnect && state.conn_cnt == 1 {
      return Ok(reply.close());
    }
    state.finished = true;
    return Ok(reply.close());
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
        build_reply(&mut state, &query)?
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
    "CREATE TABLE r11p6_t (id int8 PRIMARY KEY, v int8 DEFAULT 0, w int8)",
  )
  .await?;
  let conninfo = format!(
    "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
  );
  let binary_opt = if scenario == Scenario::BinaryFiltered {
    ", binary = true"
  } else {
    ""
  };
  let ddl = format!(
    "CREATE SUBSCRIPTION r11p6_sub CONNECTION '{conninfo}' PUBLICATION pub_a, pub_b \
     WITH (enabled = true, create_slot = false, copy_data = true, slot_name = '{SLOT}'{binary_opt})"
  );
  run_sql(&mut session, &ddl).await?;
  let pg_oid = {
    let dir = engine.probe().dir.borrow();
    dir
      .subscription_li(org.org_id, database.db_id)
      .find(|entry| entry.name == "r11p6_sub")
      .map(|entry| entry.pg_oid)
      .ok_or("missing r11p6 subscription entry")?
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
      .is_some_and(|sync| sync.is_table_ready("public", TABLE))
    {
      return Ok(());
    }
    sleep(Duration::from_millis(10)).await;
  }
  Err(format!("subscription did not finish; log: {:?}", state.borrow().log).into())
}

async fn run_filtered_case(scenario: Scenario) -> TestOutcome<Vec<(i64, i64, i64)>> {
  let (engine, mut session, state, sync_key) = prepare_subscription(scenario).await?;
  wait_ready(&engine, &state, &sync_key).await?;
  let rows = run_sql(&mut session, "SELECT id, v, w FROM r11p6_t ORDER BY id").await?;
  let copy_li: Vec<String> = state
    .borrow()
    .log
    .iter()
    .filter(|query| query.starts_with("COPY "))
    .cloned()
    .collect();
  assert_eq!(copy_li.len(), 1, "expected one initial COPY: {copy_li:?}");
  let copy = &copy_li[0];
  if scenario == Scenario::AllColumns {
    assert!(copy.contains("\"id\"") && copy.contains("\"v\"") && copy.contains("\"w\""));
  } else {
    assert!(
      copy.contains("\"id\"") && copy.contains("\"w\"") && !copy.contains("\"v\""),
      "unpublished column must not reach the wire: {copy}"
    );
  }
  if scenario == Scenario::BinaryFiltered {
    assert!(
      copy.contains("FORMAT binary"),
      "binary mode must reach COPY: {copy}"
    );
  }
  let log = state.borrow().log.clone();
  let attrs_idx = log
    .iter()
    .position(|query| query.contains("gpt.attrs"))
    .ok_or("missing publication attribute metadata query")?;
  let copy_idx = log
    .iter()
    .position(|query| query.starts_with("COPY "))
    .ok_or("missing COPY")?;
  assert!(
    attrs_idx < copy_idx,
    "attribute metadata must be fetched before COPY"
  );
  Ok(
    rows
      .iter()
      .map(|row| {
        (
          cell_txt(row, 0).parse::<i64>().unwrap_or_default(),
          cell_txt(row, 1).parse::<i64>().unwrap_or_default(),
          cell_txt(row, 2).parse::<i64>().unwrap_or_default(),
        )
      })
      .collect(),
  )
}

#[hio::test]
async fn r11p6_text_copy_skips_unpublished_column_with_gaps_and_reordered_attrs() -> io::Result<()>
{
  let body: TestResult = async {
    let rows = run_filtered_case(Scenario::TextFiltered).await?;
    assert_eq!(rows, vec![(5, 0, 7)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_binary_copy_skips_unpublished_column() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filtered_case(Scenario::BinaryFiltered).await?;
    assert_eq!(rows, vec![(5, 0, 7)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_multiple_publications_agree_on_column_list() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filtered_case(Scenario::MultiPublicationAgree).await?;
    assert_eq!(rows, vec![(5, 0, 7)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_unrestricted_publication_copies_all_columns() -> io::Result<()> {
  let body: TestResult = async {
    let rows = run_filtered_case(Scenario::AllColumns).await?;
    assert_eq!(rows, vec![(5, 9, 7)]);
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_conflicting_column_lists_stop_before_copy() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, _session, state, sync_key) =
      prepare_subscription(Scenario::ColumnListConflict).await?;
    let mut queried = false;
    for _ in 0..300 {
      if state.borrow().saw("gpt.attrs") {
        queried = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(queried, "attribute metadata query was never issued");
    sleep(Duration::from_millis(50)).await;
    assert!(
      !state.borrow().saw("COPY "),
      "column list conflict must stop before COPY"
    );
    let ready = load_sync_state(&engine, &sync_key)
      .await?
      .is_some_and(|sync| sync.is_table_ready("public", TABLE));
    assert!(!ready, "column list conflict must not mark the table ready");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_reconnect_keeps_default_of_unpublished_column() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      prepare_subscription(Scenario::TextReconnect).await?;
    wait_ready(&engine, &state, &sync_key).await?;
    let mut reconnected = false;
    for _ in 0..300 {
      if state.borrow().conn_cnt >= 2 {
        reconnected = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      reconnected,
      "worker did not reconnect; log: {:?}",
      state.borrow().log
    );
    assert_eq!(
      state.borrow().copy_cnt,
      1,
      "reconnect must not recopy a ready table"
    );
    let rows = run_sql(&mut session, "SELECT id, v, w FROM r11p6_t ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "5");
    assert_eq!(cell_txt(&rows[0], 1), "0");
    assert_eq!(cell_txt(&rows[0], 2), "7");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r11p6_local_publisher_metadata_returns_requested_fields() -> io::Result<()> {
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
      "CREATE TABLE t_pub_col (id int8 PRIMARY KEY, v text)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION pub_col FOR TABLE t_pub_col",
    )
    .await?;

    let pub_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT schemaname, tablename, attnames, rowfilter \
       FROM pg_catalog.pg_publication_tables \
       WHERE pubname IN ('pub_col') \
       ORDER BY schemaname, tablename, attnames, rowfilter",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(
      pub_row_li[0].len(),
      4,
      "attnames and rowfilter must be present"
    );
    assert_eq!(cell_txt(&pub_row_li[0], 0), "public");
    assert_eq!(cell_txt(&pub_row_li[0], 1), "t_pub_col");
    assert!(
      pub_row_li[0][2].is_none(),
      "local publications have no column list"
    );
    assert!(
      pub_row_li[0][3].is_none(),
      "local publications have no filter"
    );

    let meta_row_li = run_sql(
      &mut session,
      "SELECT c.oid, c.relreplident, a.attnum, a.attname, a.atttypid, a.atttypmod, \
              COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = 'public' AND c.relname = 't_pub_col' \
         AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
       ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(meta_row_li.len(), 2);
    assert_eq!(meta_row_li[0].len(), 7, "attnum column must be present");
    assert_eq!(cell_txt(&meta_row_li[0], 2), "1");
    assert_eq!(cell_txt(&meta_row_li[0], 3), "id");
    assert_eq!(cell_txt(&meta_row_li[0], 6), "t");
    assert_eq!(cell_txt(&meta_row_li[1], 2), "2");
    assert_eq!(cell_txt(&meta_row_li[1], 3), "v");
    assert_eq!(cell_txt(&meta_row_li[1], 6), "f");

    let rel_id = cell_txt(&meta_row_li[0], 0);
    let attrs_row_li = run_sql(
      &mut session,
      &format!(
        "SELECT DISTINCT (CASE WHEN (array_length(gpt.attrs, 1) = c.relnatts) \
         THEN NULL ELSE gpt.attrs END) \
         FROM pg_get_publication_tables(ARRAY['pub_col'], {rel_id}) gpt, pg_class c \
         WHERE c.oid = gpt.relid"
      ),
    )
    .await?;
    assert_eq!(
      attrs_row_li.len(),
      1,
      "local publication must report all columns"
    );
    assert!(
      attrs_row_li[0][0].is_none(),
      "all-column description is NULL"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
