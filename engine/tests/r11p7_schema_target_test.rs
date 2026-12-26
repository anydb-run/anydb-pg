//! r11p7: subscription apply must resolve the target table by schema name and
//! table name so same-named tables in other schemas are never modified.

use core::time::Duration;
use std::{cell::RefCell, error, io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink};
use anydb_pg_server::{Incoming, Listener};
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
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
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|c| c.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row
    .get(idx)
    .and_then(|cell| cell.as_deref())
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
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
    org_id: OrgId::new(org.tenant_id),
    db_id: database.db_id,
  })
}

fn relation(rel_id: u32, schema: &str, table: &str) -> InboundRelation {
  InboundRelation {
    rel_id,
    nspname: String::from(schema),
    relname: String::from(table),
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

fn row(id: i64, v: i64) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(v.to_string().into_bytes()),
    ],
    binary_li: vec![false, false],
  }
}

fn key(id: i64) -> InboundRow {
  InboundRow {
    value_li: vec![Some(id.to_string().into_bytes())],
    binary_li: vec![false],
  }
}

fn new_sink(
  fx: &Fixture,
  sync_key: Vec<u8>,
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
  .with_subscription_sync(sync_key, state)
}

async fn load_sync(
  fx: &Fixture,
  sync_key: &[u8],
) -> Result<Option<SubscriptionSyncState>, Box<dyn error::Error>> {
  let raw = fx
    .engine
    .probe()
    .kv
    .get_raw(sync_key, TimeoutBudget::empty())
    .await?;
  raw
    .map(|raw| SubscriptionSyncState::decode(&raw).map_err(|err| err.to_string().into()))
    .transpose()
}

async fn table_rows(
  fx: &mut Fixture,
  qualified: &str,
) -> Result<Vec<(String, String)>, Box<dyn error::Error>> {
  let rows = run_sql(
    &mut fx.session,
    &format!("SELECT id, v FROM {qualified} ORDER BY id"),
  )
  .await?;
  Ok(
    rows
      .iter()
      .map(|row| (cell_txt(row, 0), cell_txt(row, 1)))
      .collect(),
  )
}

async fn create_tables(fx: &mut Fixture, public_first: bool) -> Result<(), Box<dyn error::Error>> {
  let public_sql = "CREATE TABLE public.t (id int8 PRIMARY KEY, v int8)";
  let sales_sql = "CREATE TABLE sales.t (id int8 PRIMARY KEY, v int8)";
  if public_first {
    run_sql(&mut fx.session, public_sql).await?;
    run_sql(&mut fx.session, sales_sql).await?;
  } else {
    run_sql(&mut fx.session, sales_sql).await?;
    run_sql(&mut fx.session, public_sql).await?;
  }
  run_sql(&mut fx.session, "CREATE INDEX public_t_v ON public.t (v)").await?;
  run_sql(&mut fx.session, "CREATE INDEX sales_t_v ON sales.t (v)").await?;
  run_sql(&mut fx.session, "INSERT INTO public.t VALUES (99, 990)").await?;
  Ok(())
}

async fn run_schema_case(public_first: bool) -> TestResult {
  let mut fx = setup().await?;
  run_sql(&mut fx.session, "CREATE SCHEMA sales").await?;
  create_tables(&mut fx, public_first).await?;

  let rel = relation(701, "sales", "t");
  let sync_key = subscription_state_key(fx.org_id, fx.db_id, 701);
  let mut sink = new_sink(&fx, sync_key.clone(), SubscriptionSyncState::default());
  sink.set_session_replication_role(true).await?;
  sink.relation(&rel).await?;

  // Initial copy targets sales.t only.
  sink.begin_table_copy("sales", "t");
  sink.begin(0).await?;
  sink.insert(&rel, &row(1, 10)).await?;
  sink.insert(&rel, &row(2, 20)).await?;
  sink.commit(0).await?;
  sink.finish_table_copy("sales", "t").await?;
  assert_eq!(
    table_rows(&mut fx, "sales.t").await?,
    vec![
      (String::from("1"), String::from("10")),
      (String::from("2"), String::from("20")),
    ]
  );
  assert_eq!(
    table_rows(&mut fx, "public.t").await?,
    vec![(String::from("99"), String::from("990"))],
    "other schema must keep its own rows"
  );

  // Incremental insert, update and delete stay in sales.t.
  sink.begin(1).await?;
  sink.insert(&rel, &row(3, 30)).await?;
  sink.update(&rel, None, &row(1, 11)).await?;
  sink.delete(&rel, &key(2)).await?;
  sink.commit(0x21).await?;
  assert_eq!(
    table_rows(&mut fx, "sales.t").await?,
    vec![
      (String::from("1"), String::from("11")),
      (String::from("3"), String::from("30")),
    ]
  );
  assert_eq!(
    table_rows(&mut fx, "public.t").await?,
    vec![(String::from("99"), String::from("990"))]
  );

  // Secondary indexes follow the qualified tables: querying public.t must not
  // observe sales.t values and vice versa.
  let public_by_v = run_sql(
    &mut fx.session,
    "SELECT count(*) FROM public.t WHERE v = 11",
  )
  .await?;
  assert_eq!(cell_txt(&public_by_v[0], 0), "0");
  let sales_by_v = run_sql(&mut fx.session, "SELECT count(*) FROM sales.t WHERE v = 11").await?;
  assert_eq!(cell_txt(&sales_by_v[0], 0), "1");

  // Reconnect from the persisted cursor and keep writing to sales.t.
  let state = load_sync(&fx, &sync_key)
    .await?
    .ok_or("missing persisted subscription state")?;
  let mut resumed = new_sink(&fx, sync_key.clone(), state);
  resumed.set_session_replication_role(true).await?;
  resumed.relation(&rel).await?;
  resumed.begin(2).await?;
  resumed.insert(&rel, &row(4, 40)).await?;
  resumed.commit(0x31).await?;
  assert_eq!(
    table_rows(&mut fx, "sales.t").await?,
    vec![
      (String::from("1"), String::from("11")),
      (String::from("3"), String::from("30")),
      (String::from("4"), String::from("40")),
    ]
  );
  assert_eq!(
    table_rows(&mut fx, "public.t").await?,
    vec![(String::from("99"), String::from("990"))]
  );

  // Missing schema or table reports a clear error and leaves the cursor at the
  // last committed position.
  let missing_schema = relation(702, "absent", "t");
  let missing_table = relation(703, "sales", "absent");
  for missing in [&missing_schema, &missing_table] {
    let state = load_sync(&fx, &sync_key)
      .await?
      .ok_or("missing persisted state before missing-target check")?;
    assert_eq!(state.applied_lsn, 0x31);
    resumed.begin(3).await?;
    let err = resumed
      .insert(missing, &row(5, 50))
      .await
      .expect_err("missing target table must fail apply");
    assert!(
      err.to_string().contains("not found in local database"),
      "unexpected error: {err}"
    );
    resumed.abort().await?;
    let state = load_sync(&fx, &sync_key)
      .await?
      .ok_or("missing persisted state after failed apply")?;
    assert_eq!(state.applied_lsn, 0x31, "failed apply must keep progress");
  }
  assert_eq!(
    table_rows(&mut fx, "sales.t").await?,
    vec![
      (String::from("1"), String::from("11")),
      (String::from("3"), String::from("30")),
      (String::from("4"), String::from("40")),
    ]
  );
  assert_eq!(
    table_rows(&mut fx, "public.t").await?,
    vec![(String::from("99"), String::from("990"))]
  );
  Ok(())
}

#[test]
fn schema_resolution_targets_same_named_table_across_creation_orders() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    run_schema_case(true).await?;
    run_schema_case(false).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

type FrameMsg = (u8, Vec<u8>);

struct PublisherState {
  conn_cnt: u32,
  discovery_cnt: u32,
  copy_cnt: u32,
  finished: bool,
  log: Vec<String>,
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

fn ready_reply(status: u8) -> Reply {
  Reply::frames(vec![(b'Z', vec![status])])
}

fn build_reply(state: &mut PublisherState, query: &str) -> Reply {
  let trimmed = query.trim_start();
  if trimmed.starts_with("IDENTIFY_SYSTEM") {
    return Reply::frames(vec![
      (
        b'D',
        data_row(&[Some(b"42"), Some(b"1"), Some(b"0/10"), Some(b"app")]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("SELECT t.oid, t.typname") {
    return ready_reply(b'I');
  }
  if trimmed.starts_with("BEGIN") {
    return ready_reply(b'T');
  }
  if trimmed.starts_with("ROLLBACK") || trimmed.starts_with("COMMIT") {
    return ready_reply(b'I');
  }
  if trimmed.contains("pg_catalog.pg_publication_tables") {
    state.discovery_cnt += 1;
    return Reply::frames(vec![
      (b'D', data_row(&[Some(b"sales"), Some(b"t"), None])),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.contains("pg_get_publication_tables") && trimmed.contains("gpt.attrs") {
    return Reply::frames(vec![(b'D', data_row(&[None])), (b'Z', b"I".to_vec())]);
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    return Reply::frames(vec![
      (
        b'D',
        data_row(&[
          Some(b"41000"),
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
          Some(b"41000"),
          Some(b"d"),
          Some(b"2"),
          Some(b"v"),
          Some(b"20"),
          Some(b"-1"),
          Some(b"f"),
        ]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("COPY ") {
    state.copy_cnt += 1;
    return Reply::frames(vec![
      (b'H', vec![0, 0, 0]),
      (b'd', b"1\t10\n2\t20\n".to_vec()),
      (b'c', Vec::new()),
      (b'C', b"COPY 2\0".to_vec()),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("START_REPLICATION") {
    state.finished = true;
    return Reply::frames(vec![(b'W', vec![0, 0, 0])]).close();
  }
  ready_reply(b'I')
}

async fn serve(listener: Listener, state: Rc<RefCell<PublisherState>>) -> io::Result<()> {
  loop {
    let mut conn = match listener
      .accept()
      .await
      .map_err(|err| io::Error::other(err.to_string()))?
    {
      Incoming::Conn(conn) => conn,
      _ => return Ok(()),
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
        let reply = build_reply(&mut state, &query);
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

#[hio::test]
async fn subscription_initial_copy_missing_schema_reports_and_resumes_after_create()
-> io::Result<()> {
  let body: TestResult = async {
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
    let state = Rc::new(RefCell::new(PublisherState {
      conn_cnt: 0,
      discovery_cnt: 0,
      copy_cnt: 0,
      finished: false,
      log: Vec::new(),
    }));
    let server_state = Rc::clone(&state);
    hio::spawn_local(async move {
      let _ = serve(listener, server_state).await;
    });

    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE public.t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO public.t VALUES (99, 990)").await?;
    let conninfo = format!(
      "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
    );
    let ddl = format!(
      "CREATE SUBSCRIPTION r11p7_sub CONNECTION '{conninfo}' PUBLICATION pub_r11p7 \
       WITH (enabled = true, create_slot = false, copy_data = true, slot_name = 'r11p7_slot')"
    );
    run_sql(&mut fx.session, &ddl).await?;
    let pg_oid = {
      let dir = fx.engine.probe().dir.borrow();
      dir
        .subscription_li(fx.org_id, fx.db_id)
        .find(|entry| entry.name == "r11p7_sub")
        .map(|entry| entry.pg_oid)
        .ok_or("missing r11p7 subscription entry")?
    };
    let sync_key = subscription_state_key(fx.org_id, fx.db_id, pg_oid);

    let mut discovered = false;
    for _ in 0..300 {
      if state.borrow().discovery_cnt >= 2 {
        discovered = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(discovered, "missing target did not retry discovery");
    assert_eq!(
      state.borrow().copy_cnt,
      0,
      "missing target must fail before issuing COPY"
    );
    assert!(
      !load_sync(&fx, &sync_key)
        .await?
        .is_some_and(|sync| sync.is_table_ready("sales", "t")),
      "missing target must not be marked ready"
    );
    assert_eq!(
      table_rows(&mut fx, "public.t").await?,
      vec![(String::from("99"), String::from("990"))]
    );

    // Creating the missing schema/table lets the preserved subscription retry
    // and copy only the schema-qualified target.
    run_sql(&mut fx.session, "CREATE SCHEMA sales").await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE sales.t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    let mut ready = false;
    for _ in 0..500 {
      if load_sync(&fx, &sync_key)
        .await?
        .is_some_and(|sync| sync.is_table_ready("sales", "t"))
      {
        ready = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      ready,
      "subscription did not finish after target creation; log: {:?}",
      state.borrow().log
    );
    assert_eq!(state.borrow().copy_cnt, 1);
    assert_eq!(
      table_rows(&mut fx, "sales.t").await?,
      vec![
        (String::from("1"), String::from("10")),
        (String::from("2"), String::from("20")),
      ]
    );
    assert_eq!(
      table_rows(&mut fx, "public.t").await?,
      vec![(String::from("99"), String::from("990"))]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
