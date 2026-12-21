//! r11p11: replicated UPDATE may only overwrite columns the source sent, so a
//! target-only column keeps its stored value and secondary index entry instead
//! of falling back to its catalog default.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SqlType, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{KeyspaceCodec, KvClient, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage, auth::auth_lookup,
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink};
use anydb_runtime::AnyDbConfig;
use anydb_store::index_range;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

const TABLE: &str = "r11p11_t";
const NOTE_INDEX: &str = "r11p11_note_idx";

struct Fixture {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  session: EmbedSqlSession<MockTiKvClient>,
  auth: SessionIdentity,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let engine = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), keyspace.clone()),
      &cfg,
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    Ok(Self {
      engine,
      cluster,
      keyspace,
      session,
      auth,
      org_id: org.org_id,
      db_id: database.db_id,
    })
  }
}

async fn run_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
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

fn col(name: &str, key: bool, oid: u32, sql_type: SqlType) -> InboundColumn {
  InboundColumn {
    name: String::from(name),
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    remote_oid: oid,
    type_modifier: -1,
    sql_type: Some(sql_type),
    elem_type: None,
  }
}

fn relation(relname: &str, with_note: bool) -> InboundRelation {
  let mut col_li = vec![
    col("id", true, 20, SqlType::Int8),
    col("v", false, 20, SqlType::Int8),
  ];
  if with_note {
    col_li.push(col("note", false, 20, SqlType::Int8));
  }
  InboundRelation {
    rel_id: 1111,
    nspname: String::from("public"),
    relname: String::from(relname),
    replica_identity: b'd',
    col_li,
  }
}

fn row_of(value_li: Vec<Option<Vec<u8>>>) -> InboundRow {
  let binary_li = vec![false; value_li.len()];
  InboundRow {
    value_li,
    binary_li,
  }
}

fn full_row(id: i64, v: i64) -> InboundRow {
  row_of(vec![
    Some(id.to_string().into_bytes()),
    Some(v.to_string().into_bytes()),
  ])
}

fn full_row_note(id: i64, v: i64, note: Option<i64>) -> InboundRow {
  row_of(vec![
    Some(id.to_string().into_bytes()),
    Some(v.to_string().into_bytes()),
    note.map(|value| value.to_string().into_bytes()),
  ])
}

fn key_row(id: i64) -> InboundRow {
  row_of(vec![Some(id.to_string().into_bytes())])
}

async fn index_key_li<B: KvClient>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table: &str,
  index: &str,
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table)
    .ok_or("table missing")?
    .meta
    .clone();
  let mut key_li = index_keys_of(engine, &meta, index).await?;
  let mut stack = engine
    .tier2
    .partition_child_li(org_id, db_id, meta.table_id);
  while let Some(route) = stack.pop() {
    let table_id = TableId::new(route.table_id);
    stack.extend(engine.tier2.partition_child_li(org_id, db_id, table_id));
    let child = {
      let dir = engine.probe().dir.borrow();
      dir
        .table_by_id(org_id, db_id, table_id)
        .map(|embed| embed.meta.clone())
    };
    if let Some(child) = child {
      key_li.extend(index_keys_of(engine, &child, index).await?);
    }
  }
  key_li.sort();
  Ok(key_li)
}

async fn index_keys_of<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &anydb_catalog::TableMeta,
  index: &str,
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let Some(idx) = meta.index_li.iter().find(|idx| idx.name.as_str() == index) else {
    return Ok(Vec::new());
  };
  let (begin, end) =
    index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
  Ok(
    engine
      .kv_backend()
      .scan(ScanReq {
        begin,
        end,
        limit: 1_000,
        ts: engine.kv_backend().tso().await?,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "r11p11_update_default".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?
      .into_iter()
      .map(|(key, _)| key)
      .collect(),
  )
}

fn new_sink(fx: &Fixture) -> EmbedInboundSink<MockTiKvClient> {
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
}

async fn table_row(
  fx: &mut Fixture,
  table: &str,
  id: i64,
) -> Result<(String, String), Box<dyn error::Error>> {
  let rows = run_sql(
    &mut fx.session,
    &format!("SELECT v, note FROM {table} WHERE id = {id}"),
  )
  .await?;
  assert_eq!(rows.len(), 1, "row {id} missing in {table}");
  Ok((cell_txt(&rows[0], 0), cell_txt(&rows[0], 1)))
}

async fn update_log(
  fx: &mut Fixture,
) -> Result<Vec<(String, String, String, String, String)>, Box<dyn error::Error>> {
  let rows = run_sql(
    &mut fx.session,
    "SELECT op, old_v, new_v, old_note, new_note FROM r11p11_log ORDER BY new_v",
  )
  .await?;
  Ok(
    rows
      .iter()
      .map(|row| {
        (
          cell_txt(row, 0),
          cell_txt(row, 1),
          cell_txt(row, 2),
          cell_txt(row, 3),
          cell_txt(row, 4),
        )
      })
      .collect(),
  )
}

async fn create_logged_table(fx: &mut Fixture) -> TestResult {
  run_sql(
    &mut fx.session,
    "CREATE TABLE r11p11_t (id int8 PRIMARY KEY, v int8, note int8 DEFAULT 0)",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "CREATE INDEX r11p11_note_idx ON r11p11_t (note)",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "CREATE TABLE r11p11_log (op text, old_v int8, new_v int8, old_note int8, new_note int8)",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "CREATE FUNCTION r11p11_log_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
     BEGIN \
       INSERT INTO r11p11_log VALUES (TG_OP, OLD.v, NEW.v, OLD.note, NEW.note); \
       RETURN NEW; \
     END $$",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "CREATE TRIGGER r11p11_trg BEFORE UPDATE ON r11p11_t \
     FOR EACH ROW EXECUTE FUNCTION r11p11_log_fn()",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "ALTER TABLE r11p11_t ENABLE ALWAYS TRIGGER r11p11_trg",
  )
  .await?;
  run_sql(&mut fx.session, "INSERT INTO r11p11_t VALUES (1, 10, 77)").await?;
  Ok(())
}

#[test]
fn update_overwrites_only_sent_columns_and_preserves_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = Fixture::new().await?;
    create_logged_table(&mut fx).await?;
    let key_before = index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?;
    assert_eq!(key_before.len(), 1);

    let rel = relation(TABLE, false);
    let rel_note = relation(TABLE, true);
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;
    sink.relation(&rel_note).await?;

    // 1) Update with an old tuple: target-only note stays 77 in row, trigger
    // images and the secondary index key.
    sink.begin(11).await?;
    sink
      .update(&rel, Some(&full_row(1, 10)), &full_row(1, 20))
      .await?;
    sink.commit(19).await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("20"), String::from("77"))
    );
    assert_eq!(
      index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?,
      key_before
    );

    // 2) Update without an old tuple keeps the same target-only value.
    sink.begin(20).await?;
    sink.update(&rel, None, &full_row(1, 30)).await?;
    sink.commit(29).await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("30"), String::from("77"))
    );
    assert_eq!(
      index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?,
      key_before
    );
    assert_eq!(
      update_log(&mut fx).await?,
      vec![
        (
          String::from("UPDATE"),
          String::from("10"),
          String::from("20"),
          String::from("77"),
          String::from("77")
        ),
        (
          String::from("UPDATE"),
          String::from("20"),
          String::from("30"),
          String::from("77"),
          String::from("77")
        ),
      ]
    );

    // 3) A rolled-back update leaves the row, log and index untouched.
    sink.begin(30).await?;
    sink
      .update(&rel, Some(&full_row(1, 30)), &full_row(1, 99))
      .await?;
    sink.abort().await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("30"), String::from("77"))
    );
    assert_eq!(
      index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?,
      key_before
    );
    assert_eq!(update_log(&mut fx).await?.len(), 2);

    // 4) A wrong-width tuple is rejected before mapping and leaves the row
    // untouched; a corrected retry still keeps the unpublished note value.
    let wrong_width_row = row_of(vec![Some(b"1".to_vec()), Some(b"35".to_vec())]);
    sink.begin(40).await?;
    assert!(
      sink
        .update(&rel_note, Some(&key_row(1)), &wrong_width_row)
        .await
        .is_err(),
      "wrong-width update tuple must fail"
    );
    sink.abort().await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("30"), String::from("77"))
    );
    assert_eq!(
      index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?,
      key_before
    );
    sink.begin(41).await?;
    sink
      .update(&rel, Some(&key_row(1)), &full_row(1, 35))
      .await?;
    sink.commit(49).await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("35"), String::from("77"))
    );
    assert_eq!(
      index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?,
      key_before
    );

    // 5) An explicit NULL for a sent column overwrites the stored value and
    // rewrites the index key to NULL.
    sink.begin(50).await?;
    sink
      .update(
        &rel_note,
        Some(&full_row_note(1, 35, Some(77))),
        &full_row_note(1, 45, None),
      )
      .await?;
    sink.commit(59).await?;
    assert_eq!(
      table_row(&mut fx, TABLE, 1).await?,
      (String::from("45"), String::new())
    );
    let key_after = index_key_li(&fx.engine, fx.org_id, fx.db_id, TABLE, NOTE_INDEX).await?;
    assert_eq!(key_after.len(), 1);
    assert_ne!(key_after, key_before);
    let hit_null = run_sql(
      &mut fx.session,
      "SELECT id FROM r11p11_t WHERE note IS NULL",
    )
    .await?;
    assert_eq!(hit_null.len(), 1);
    let hit_old = run_sql(&mut fx.session, "SELECT id FROM r11p11_t WHERE note = 77").await?;
    assert!(hit_old.is_empty());
    let log = update_log(&mut fx).await?;
    assert_eq!(
      log.last(),
      Some(&(
        String::from("UPDATE"),
        String::from("35"),
        String::from("45"),
        String::from("77"),
        String::new()
      ))
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_update_preserves_target_only_column_and_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = Fixture::new().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r11p11_p (id int8 PRIMARY KEY, v int8, note int8 DEFAULT 0) \
       PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r11p11_p_lo PARTITION OF r11p11_p FOR VALUES FROM (1) TO (100)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r11p11_p_hi PARTITION OF r11p11_p FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE INDEX r11p11_p_note_idx ON r11p11_p (note)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO r11p11_p VALUES (5, 10, 77)").await?;

    let key_before = index_key_li(
      &fx.engine,
      fx.org_id,
      fx.db_id,
      "r11p11_p",
      "r11p11_p_note_idx",
    )
    .await?;
    assert_eq!(key_before.len(), 1, "parent or leaf index key missing");

    let rel = relation("r11p11_p", false);
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    // Same-partition update without an old tuple keeps note and index key.
    sink.begin(10).await?;
    sink.update(&rel, None, &full_row(5, 12)).await?;
    sink.commit(19).await?;
    let rows = run_sql(
      &mut fx.session,
      "SELECT v, note FROM r11p11_p_lo WHERE id = 5",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "12");
    assert_eq!(cell_txt(&rows[0], 1), "77");
    assert_eq!(
      index_key_li(
        &fx.engine,
        fx.org_id,
        fx.db_id,
        "r11p11_p",
        "r11p11_p_note_idx"
      )
      .await?,
      key_before
    );

    // Cross-partition update with a key old tuple preserves note 77 and moves
    // the index entry with the primary key.
    sink.begin(20).await?;
    sink
      .update(&rel, Some(&key_row(5)), &full_row(155, 20))
      .await?;
    sink.commit(29).await?;
    let lo = run_sql(&mut fx.session, "SELECT count(*) FROM r11p11_p_lo").await?;
    assert_eq!(cell_txt(&lo[0], 0), "0");
    let hi = run_sql(&mut fx.session, "SELECT id, v, note FROM r11p11_p_hi").await?;
    assert_eq!(hi.len(), 1);
    assert_eq!(cell_txt(&hi[0], 0), "155");
    assert_eq!(cell_txt(&hi[0], 1), "20");
    assert_eq!(cell_txt(&hi[0], 2), "77");
    let key_after = index_key_li(
      &fx.engine,
      fx.org_id,
      fx.db_id,
      "r11p11_p",
      "r11p11_p_note_idx",
    )
    .await?;
    assert_eq!(key_after.len(), 1);
    assert_ne!(key_after, key_before);
    let hit_77 = run_sql(&mut fx.session, "SELECT id FROM r11p11_p WHERE note = 77").await?;
    assert_eq!(hit_77.len(), 1);
    assert_eq!(cell_txt(&hit_77[0], 0), "155");
    let hit_default = run_sql(&mut fx.session, "SELECT id FROM r11p11_p WHERE note = 0").await?;
    assert!(hit_default.is_empty());

    // Rolling back a cross-partition update restores the original partition
    // and index entry.
    sink.begin(30).await?;
    sink
      .update(&rel, Some(&key_row(155)), &full_row(50, 30))
      .await?;
    sink.abort().await?;
    let hi_after_abort = run_sql(&mut fx.session, "SELECT id, note FROM r11p11_p_hi").await?;
    assert_eq!(hi_after_abort.len(), 1);
    assert_eq!(cell_txt(&hi_after_abort[0], 0), "155");
    assert_eq!(cell_txt(&hi_after_abort[0], 1), "77");
    assert_eq!(
      index_key_li(
        &fx.engine,
        fx.org_id,
        fx.db_id,
        "r11p11_p",
        "r11p11_p_note_idx"
      )
      .await?,
      key_after
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn preserved_target_only_value_survives_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = Fixture::new().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r11p11_r (id int8 PRIMARY KEY, v int8, note int8 DEFAULT 0)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE INDEX r11p11_r_note_idx ON r11p11_r (note)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO r11p11_r VALUES (1, 10, 77)").await?;
    let key_before = index_key_li(
      &fx.engine,
      fx.org_id,
      fx.db_id,
      "r11p11_r",
      "r11p11_r_note_idx",
    )
    .await?;
    assert_eq!(key_before.len(), 1);

    let rel = relation("r11p11_r", false);
    {
      let mut sink = EmbedInboundSink::new(
        InboundSinkStorage {
          backend: fx.engine.backend.clone(),
        },
        Rc::clone(fx.engine.probe().dir),
        fx.org_id,
        fx.db_id,
        Rc::clone(fx.engine.probe().auto_id),
      )
      .with_tier2(fx.engine.tier2.clone_repl_handle());
      sink.set_session_replication_role(true).await?;
      sink.relation(&rel).await?;
      sink.begin(11).await?;
      sink
        .update(&rel, Some(&full_row(1, 10)), &full_row(1, 20))
        .await?;
      sink.commit(19).await?;
    }
    assert_eq!(
      table_row(&mut fx, "r11p11_r", 1).await?,
      (String::from("20"), String::from("77"))
    );

    // Cold engine over the same cluster: the preserved value and its index
    // entry must be durable, not just held in the hot engine cache.
    let auth = fx.auth.clone();
    let cluster = fx.cluster.clone();
    let keyspace = fx.keyspace.clone();
    let org_id = fx.org_id;
    let db_id = fx.db_id;
    drop(fx);
    let cold = Rc::new(EngineCtx::from_backend(
      MockTiKvClient::new(cluster, keyspace),
      &AnyDbConfig::default(),
    )?);
    let mut cold_session = EmbedSqlSession::new(Rc::clone(&cold), auth);
    let rows = run_sql(
      &mut cold_session,
      "SELECT v, note FROM r11p11_r WHERE id = 1",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "20");
    assert_eq!(cell_txt(&rows[0], 1), "77");
    let hit = run_sql(&mut cold_session, "SELECT id FROM r11p11_r WHERE note = 77").await?;
    assert_eq!(hit.len(), 1);
    assert_eq!(cell_txt(&hit[0], 0), "1");
    assert_eq!(
      index_key_li(&cold, org_id, db_id, "r11p11_r", "r11p11_r_note_idx").await?,
      key_before
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
