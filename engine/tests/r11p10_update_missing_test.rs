//! r11p10: replicated UPDATE must locate and lock the target row by its old
//! replica identity before firing triggers, and skip a missing target instead
//! of inserting a fabricated row.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{ColId, DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_fts::store::KvGinStore;
use anydb_index::Handle;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink};
use anydb_spi_tenant::SessionIdentity;
use fts_kernel::TsQuery;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

const TABLE: &str = "r11p10_t";

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  auth: SessionIdentity,
  org_id: OrgId,
  db_id: DatabaseId,
  rel: InboundRelation,
  parent_table_id: u64,
  body_col_id: ColId,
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

fn full_row(id: i64, v: i64, body: &str) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(v.to_string().into_bytes()),
      Some(body.as_bytes().to_vec()),
    ],
    binary_li: vec![false, false, false],
  }
}

async fn gin_hit_li(
  engine: &EngineCtx<ScopedMemKvStore>,
  parent_id: u64,
  col_id: ColId,
  query: &TsQuery,
) -> Result<Vec<Handle>, Box<dyn error::Error>> {
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  let budget = txn.budget();
  let mut store = KvGinStore::new(&mut txn);
  engine
    .tier2
    .gin_search(&mut store, parent_id, col_id, query, budget)
    .await?
    .ok_or("missing gin")
    .map_err(Into::into)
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
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  run_sql(
    &mut session,
    "CREATE TABLE r11p10_t (id int8 PRIMARY KEY, v int8, body text)",
  )
  .await?;
  run_sql(
    &mut session,
    "CREATE INDEX r11p10_gin ON r11p10_t USING gin (body)",
  )
  .await?;
  run_sql(&mut session, "CREATE TABLE r11p10_log (msg text, rid int8)").await?;
  run_sql(
    &mut session,
    "CREATE FUNCTION r11p10_log_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
     BEGIN \
       INSERT INTO r11p10_log VALUES (TG_OP, NEW.id); \
       RETURN NEW; \
     END $$",
  )
  .await?;
  run_sql(
    &mut session,
    "CREATE TRIGGER r11p10_trg AFTER INSERT OR UPDATE ON r11p10_t \
     FOR EACH ROW EXECUTE FUNCTION r11p10_log_fn()",
  )
  .await?;
  run_sql(
    &mut session,
    "ALTER TABLE r11p10_t ENABLE ALWAYS TRIGGER r11p10_trg",
  )
  .await?;
  let (parent_table_id, body_col_id) = {
    let dir = engine.probe().dir.borrow();
    let embed = dir
      .table(OrgId::new(org.tenant_id), database.db_id, TABLE)
      .ok_or("missing r11p10 table")?;
    let body_id = embed
      .meta
      .column_li
      .iter()
      .find(|c| c.name.as_str() == "body")
      .map(|c| c.col_id)
      .ok_or("missing body column")?;
    (embed.meta.table_id.get(), body_id)
  };
  let rel = InboundRelation {
    rel_id: 910,
    nspname: String::from("public"),
    relname: String::from(TABLE),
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
      InboundColumn {
        name: String::from("body"),
        flag: 0,
        remote_oid: 25,
        type_modifier: -1,
        sql_type: Some(SqlType::Text),
        elem_type: None,
      },
    ],
  };
  Ok(Fixture {
    engine,
    session,
    auth,
    org_id: OrgId::new(org.tenant_id),
    db_id: database.db_id,
    rel,
    parent_table_id,
    body_col_id,
  })
}

fn new_sink(fx: &Fixture) -> EmbedInboundSink<ScopedMemKvStore> {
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

async fn update_log(fx: &mut Fixture) -> Result<Vec<(String, String)>, Box<dyn error::Error>> {
  let rows = run_sql(
    &mut fx.session,
    "SELECT msg, rid FROM r11p10_log ORDER BY msg, rid",
  )
  .await?;
  Ok(
    rows
      .iter()
      .map(|row| (cell_txt(row, 0), cell_txt(row, 1)))
      .collect(),
  )
}

async fn count_rows(fx: &mut Fixture, id: i64) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(
    &mut fx.session,
    &format!("SELECT count(*) FROM {TABLE} WHERE id = {id}"),
  )
  .await?;
  Ok(cell_txt(&rows[0], 0))
}

#[test]
fn no_old_tuple_missing_target_skips_without_row_index_or_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&fx.rel).await?;

    // Missing target with no old tuple, plus one valid insert in the same
    // transaction that must still commit.
    sink.begin(11).await?;
    sink
      .update(&fx.rel, None, &full_row(1, 20, "miss_token"))
      .await?;
    sink.insert(&fx.rel, &full_row(2, 30, "ok_token")).await?;
    sink.commit(19).await?;

    assert_eq!(count_rows(&mut fx, 1).await?, "0");
    assert_eq!(count_rows(&mut fx, 2).await?, "1");
    let q_miss = TsQuery::parse("miss_token")?;
    assert!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_miss)
        .await?
        .is_empty()
    );
    let q_ok = TsQuery::parse("ok_token")?;
    assert_eq!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_ok)
        .await?
        .len(),
      1
    );
    assert_eq!(
      update_log(&mut fx).await?,
      vec![(String::from("INSERT"), String::from("2"))]
    );

    // Reconnecting and replaying the same skipped update must not create a
    // row on the fresh sink either.
    let mut reconnected = new_sink(&fx);
    reconnected.set_session_replication_role(true).await?;
    reconnected.relation(&fx.rel).await?;
    reconnected.begin(20).await?;
    reconnected
      .update(&fx.rel, None, &full_row(1, 20, "miss_token"))
      .await?;
    reconnected.commit(29).await?;
    assert_eq!(count_rows(&mut fx, 1).await?, "0");
    assert!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_miss)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn full_old_tuple_missing_target_skips_without_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&fx.rel).await?;

    let old = full_row(1, 10, "old_token");
    let new = full_row(1, 20, "new_token");
    sink.begin(31).await?;
    sink.update(&fx.rel, Some(&old), &new).await?;
    sink.commit(39).await?;

    assert_eq!(count_rows(&mut fx, 1).await?, "0");
    let q_new = TsQuery::parse("new_token")?;
    assert!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_new)
        .await?
        .is_empty()
    );
    assert!(update_log(&mut fx).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deleted_target_row_is_not_resurrected_by_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO r11p10_t VALUES (1, 10, 'old_token')",
    )
    .await?;
    run_sql(&mut fx.session, "DELETE FROM r11p10_t WHERE id = 1").await?;

    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&fx.rel).await?;
    let old = full_row(1, 10, "old_token");
    let new = full_row(1, 20, "new_token");
    sink.begin(41).await?;
    sink.update(&fx.rel, Some(&old), &new).await?;
    sink.commit(49).await?;

    assert_eq!(count_rows(&mut fx, 1).await?, "0");
    let q_new = TsQuery::parse("new_token")?;
    assert!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_new)
        .await?
        .is_empty()
    );
    assert!(
      update_log(&mut fx)
        .await?
        .iter()
        .all(|(msg, _)| msg != "UPDATE")
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn existing_target_row_updates_with_and_without_old_tuple() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO r11p10_t VALUES (1, 10, 'seed_token')",
    )
    .await?;

    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&fx.rel).await?;
    sink.begin(51).await?;
    sink
      .update(&fx.rel, None, &full_row(1, 20, "first_token"))
      .await?;
    sink.commit(59).await?;

    let rows = run_sql(&mut fx.session, "SELECT v, body FROM r11p10_t WHERE id = 1").await?;
    assert_eq!(cell_txt(&rows[0], 0), "20");
    assert_eq!(cell_txt(&rows[0], 1), "first_token");
    let q_first = TsQuery::parse("first_token")?;
    assert_eq!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_first)
        .await?
        .len(),
      1
    );

    let old = full_row(1, 20, "first_token");
    sink.begin(60).await?;
    sink
      .update(&fx.rel, Some(&old), &full_row(1, 30, "second_token"))
      .await?;
    sink.commit(69).await?;

    let rows = run_sql(&mut fx.session, "SELECT v, body FROM r11p10_t WHERE id = 1").await?;
    assert_eq!(cell_txt(&rows[0], 0), "30");
    assert_eq!(cell_txt(&rows[0], 1), "second_token");
    let q_second = TsQuery::parse("second_token")?;
    assert_eq!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_second)
        .await?
        .len(),
      1
    );
    assert!(
      gin_hit_li(&fx.engine, fx.parent_table_id, fx.body_col_id, &q_first)
        .await?
        .is_empty()
    );
    let log = update_log(&mut fx).await?;
    assert_eq!(
      log.iter().filter(|(msg, _)| msg == "UPDATE").count(),
      2,
      "both normal updates should fire the trigger: {log:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
