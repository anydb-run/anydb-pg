//! r15p2: corrupt persisted subscription sync state must fail closed without
//! overwriting the corrupt row or entering the replication loop, while missing
//! rows initialize the default INIT state and valid rows resume from their
//! persisted `applied_lsn`.

use core::time::Duration;
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx,
  auth::try_auth_lookup,
  engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_repl::lsn_text;
use anydb_pg_server::{Incoming, Listener};
use hio_exec::sleep;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestOutcome<T> = Result<T, Box<dyn error::Error>>;
type EngineHandle = Rc<EngineCtx<ScopedMemKvStore>>;
type FrameMsg = (u8, Vec<u8>);

#[derive(Default)]
struct ServerState {
  conn_cnt: usize,
  query_li: Vec<String>,
}

impl ServerState {
  fn start_repl_query(&self) -> Option<&str> {
    self
      .query_li
      .iter()
      .map(String::as_str)
      .find(|query| query.starts_with("START_REPLICATION"))
  }

  fn saw_prefix(&self, prefix: &str) -> bool {
    self
      .query_li
      .iter()
      .any(|query| query.trim_start().starts_with(prefix))
  }
}

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(byte_li) => {
        out.extend_from_slice(&(byte_li.len() as i32).to_be_bytes());
        out.extend_from_slice(byte_li);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

fn ready_reply(status: u8) -> Vec<FrameMsg> {
  vec![(b'Z', vec![status])]
}

fn error_reply(code: &str, message: &str) -> Vec<FrameMsg> {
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
  vec![(b'E', out), (b'Z', b"I".to_vec())]
}

fn handle_query(query: &str) -> Vec<FrameMsg> {
  let trimmed = query.trim();
  if trimmed.starts_with("IDENTIFY_SYSTEM") {
    return vec![
      (
        b'D',
        data_row(&[Some(b"42"), Some(b"1"), Some(b"0/10"), Some(b"app")]),
      ),
      (b'Z', b"I".to_vec()),
    ];
  }
  if trimmed.starts_with("SELECT t.oid, t.typname") {
    return ready_reply(b'I');
  }
  if trimmed.starts_with("BEGIN") {
    return ready_reply(b'T');
  }
  if trimmed.starts_with("COMMIT") || trimmed.starts_with("ROLLBACK") {
    return ready_reply(b'I');
  }
  if trimmed.starts_with("SELECT DISTINCT schemaname, tablename") {
    return ready_reply(b'I');
  }
  if trimmed.starts_with("START_REPLICATION") {
    return vec![(b'W', vec![0, 0, 0])];
  }
  error_reply("0A000", &format!("unexpected query: {trimmed}"))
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
      state.borrow_mut().query_li.push(query.clone());
      for (tag, body) in handle_query(&query) {
        conn.write_frame(tag, &body).await?;
      }
      conn.flush().await?;
    }
  }
}

async fn run_sql(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestOutcome<()> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let _ = session
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

async fn setup_subscription(
  sub_name: &str,
  table_name: &str,
  copy_data: bool,
) -> TestOutcome<(
  EngineHandle,
  EmbedSqlSession<ScopedMemKvStore>,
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
  let state = Rc::new(RefCell::new(ServerState::default()));
  let server_state = Rc::clone(&state);
  hio::spawn_local(async move {
    let _ = serve(listener, server_state).await;
  });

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
    &format!("CREATE TABLE {table_name} (id int8 PRIMARY KEY, v int8)"),
  )
  .await?;
  let conninfo = format!(
    "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
  );
  let ddl = format!(
    "CREATE SUBSCRIPTION {sub_name} CONNECTION '{conninfo}' PUBLICATION pub_{sub_name} \
     WITH (enabled = false, create_slot = false, copy_data = {copy_data})"
  );
  run_sql(&mut session, &ddl).await?;

  let pg_oid = {
    let dir = engine.probe().dir.borrow();
    dir
      .subscription_li(OrgId::new(org.tenant_id), database.db_id)
      .find(|entry| entry.name == sub_name)
      .map(|entry| entry.pg_oid)
      .ok_or("missing subscription entry")?
  };
  let sync_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, pg_oid);
  Ok((engine, session, state, sync_key))
}

async fn wait_for_start_repl(state: &Rc<RefCell<ServerState>>) -> Option<String> {
  for _ in 0..200 {
    if let Some(query) = state.borrow().start_repl_query() {
      return Some(query.to_owned());
    }
    sleep(Duration::from_millis(10)).await;
  }
  None
}

#[hio::test]
async fn r15p2_corrupt_sync_row_fails_closed_without_overwrite() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      setup_subscription("r15p2_corrupt", "r15p2_corrupt_t", false).await?;
    let corrupt_raw = b"\xffcorrupt-sync-state".to_vec();
    assert!(SubscriptionSyncState::decode(&corrupt_raw).is_err());

    engine
      .probe()
      .kv
      .put_raw(&sync_key, &corrupt_raw, TimeoutBudget::empty())
      .await?;

    run_sql(&mut session, "ALTER SUBSCRIPTION r15p2_corrupt ENABLE").await?;
    // Wait longer than both the initial reconnect backoff (100 ms) and the
    // sync-row read retry interval (200 ms) to prove no loop starts.
    sleep(Duration::from_millis(300)).await;

    assert_eq!(
      state.borrow().conn_cnt,
      0,
      "corrupt sync row must fail closed without entering the replication loop"
    );
    let stored = engine
      .probe()
      .kv
      .get_raw(&sync_key, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      stored.as_deref(),
      Some(corrupt_raw.as_slice()),
      "corrupt sync row must be preserved untouched"
    );
    // Note: `ClusterPlane::sub_abort` is `pub(crate)` and cannot be asserted
    // directly from an integration test without expanding crate visibility.
    engine.stop_all_subscription();
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r15p2_missing_sync_row_initializes_default_init_state() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      setup_subscription("r15p2_init", "r15p2_init_t", true).await?;
    let initial = engine
      .probe()
      .kv
      .get_raw(&sync_key, TimeoutBudget::empty())
      .await?;
    assert!(
      initial.is_none(),
      "new subscription must start with no sync row"
    );

    run_sql(&mut session, "ALTER SUBSCRIPTION r15p2_init ENABLE").await?;
    let start_query = wait_for_start_repl(&state)
      .await
      .ok_or("missing sync row did not reach START_REPLICATION")?;
    assert!(
      state
        .borrow()
        .saw_prefix("SELECT DISTINCT schemaname, tablename"),
      "missing sync row must start in INIT phase and run publication discovery; log: {:?}",
      state.borrow().query_li
    );
    let expected = format!("LOGICAL {}", lsn_text(0));
    assert!(
      start_query.contains(&expected),
      "expected START_REPLICATION from {expected}, got: {start_query}"
    );
    run_sql(&mut session, "ALTER SUBSCRIPTION r15p2_init DISABLE").await?;
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r15p2_valid_sync_row_resumes_from_persisted_lsn() -> io::Result<()> {
  let body: TestResult = async {
    let (engine, mut session, state, sync_key) =
      setup_subscription("r15p2_resume", "r15p2_resume_t", false).await?;
    let persisted_lsn = 0x1234_5678_u64;
    let mut sync_state = SubscriptionSyncState {
      applied_lsn: persisted_lsn,
      table_li: Vec::new(),
    };
    sync_state.set_table_phase("public", "r15p2_resume_t", SubTablePhase::Ready);
    engine
      .probe()
      .kv
      .put_raw(&sync_key, &sync_state.encode(), TimeoutBudget::empty())
      .await?;

    run_sql(&mut session, "ALTER SUBSCRIPTION r15p2_resume ENABLE").await?;
    let start_query = wait_for_start_repl(&state)
      .await
      .ok_or("valid sync row did not reach START_REPLICATION")?;
    let expected = format!("LOGICAL {}", lsn_text(persisted_lsn));
    assert!(
      start_query.contains(&expected),
      "expected START_REPLICATION from {expected}, got: {start_query}"
    );
    run_sql(&mut session, "ALTER SUBSCRIPTION r15p2_resume DISABLE").await?;
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
