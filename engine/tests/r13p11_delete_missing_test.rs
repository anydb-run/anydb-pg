//! r13p11: replicated DELETE must locate and lock the local target row by its
//! replica identity before firing triggers, skip missing targets, and only
//! apply after-row triggers and index changes for an actual deletion.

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

type TestOutcome<T> = Result<T, Box<dyn error::Error>>;
type TestResult = TestOutcome<()>;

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

async fn scalar(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestOutcome<String> {
  let rows = run_sql(session, sql).await?;
  Ok(rows.first().map(|row| cell_txt(row, 0)).unwrap_or_default())
}

fn full_row(id: i64, body: &str) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(body.as_bytes().to_vec()),
    ],
    binary_li: vec![false, false],
  }
}

fn key_row(id: i64) -> InboundRow {
  InboundRow {
    value_li: vec![Some(id.to_string().into_bytes())],
    binary_li: vec![false],
  }
}

fn relation(rel_id: u32, relname: &str) -> InboundRelation {
  InboundRelation {
    rel_id,
    nspname: String::from("public"),
    relname: String::from(relname),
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
        name: String::from("body"),
        flag: 0,
        remote_oid: 25,
        type_modifier: -1,
        sql_type: Some(SqlType::Text),
        elem_type: None,
      },
    ],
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

fn table_and_col(fx: &Fixture, table: &str) -> TestOutcome<(u64, ColId)> {
  let dir = fx.engine.probe().dir.borrow();
  let embed = dir
    .table(fx.org_id, fx.db_id, table)
    .ok_or_else(|| format!("missing table {table}"))?;
  let col_id = embed
    .meta
    .column_li
    .iter()
    .find(|c| c.name.as_str() == "body")
    .map(|c| c.col_id)
    .ok_or("missing body column")?;
  Ok((embed.meta.table_id.get(), col_id))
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

async fn create_delete_trigger(fx: &mut Fixture, table: &str, log_table: &str) -> TestResult {
  run_sql(
    &mut fx.session,
    &format!(
      "CREATE FUNCTION {table}_log_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO {log_table} VALUES (TG_OP, OLD.id, OLD.body); \
         RETURN OLD; \
       END $$"
    ),
  )
  .await?;
  run_sql(
    &mut fx.session,
    &format!(
      "CREATE TRIGGER {table}_del AFTER DELETE ON {table} \
       FOR EACH ROW EXECUTE FUNCTION {table}_log_fn()"
    ),
  )
  .await?;
  run_sql(
    &mut fx.session,
    &format!("ALTER TABLE {table} ENABLE ALWAYS TRIGGER {table}_del"),
  )
  .await?;
  Ok(())
}

#[test]
fn missing_delete_skips_without_audit_index_or_reconnect_repair() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_miss (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE INDEX r13p11_miss_gin ON r13p11_miss USING gin (body)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_miss_log (op text, rid int8, body text)",
    )
    .await?;
    create_delete_trigger(&mut fx, "r13p11_miss", "r13p11_miss_log").await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO r13p11_miss VALUES (7, 'gone_token')",
    )
    .await?;
    run_sql(&mut fx.session, "DELETE FROM r13p11_miss WHERE id = 7").await?;
    run_sql(&mut fx.session, "DELETE FROM r13p11_miss_log").await?;

    let rel = relation(1301, "r13p11_miss");
    let (parent_id, body_col_id) = table_and_col(&fx, "r13p11_miss")?;
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(11).await?;
    sink.delete(&rel, &key_row(7)).await?;
    sink.delete(&rel, &full_row(7, "gone_token")).await?;
    sink.insert(&rel, &full_row(8, "live_token")).await?;
    sink.commit(19).await?;

    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_miss_log").await?,
      "0"
    );
    assert_eq!(
      scalar(
        &mut fx.session,
        "SELECT count(*) FROM r13p11_miss WHERE id = 8"
      )
      .await?,
      "1"
    );
    let gone = TsQuery::parse("gone_token")?;
    assert!(
      gin_hit_li(&fx.engine, parent_id, body_col_id, &gone)
        .await?
        .is_empty()
    );
    let live = TsQuery::parse("live_token")?;
    assert_eq!(
      gin_hit_li(&fx.engine, parent_id, body_col_id, &live)
        .await?
        .len(),
      1
    );

    let mut reconnected = new_sink(&fx);
    reconnected.set_session_replication_role(true).await?;
    reconnected.relation(&rel).await?;
    reconnected.begin(20).await?;
    reconnected.delete(&rel, &key_row(7)).await?;
    reconnected.commit(29).await?;
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_miss_log").await?,
      "0"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn existing_delete_fires_once_with_target_old_values_on_plain_and_partitioned_tables() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_plain (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE INDEX r13p11_plain_gin ON r13p11_plain USING gin (body)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_plain_log (op text, rid int8, body text)",
    )
    .await?;
    create_delete_trigger(&mut fx, "r13p11_plain", "r13p11_plain_log").await?;

    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_part (id int8 PRIMARY KEY, body text) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_part_lo PARTITION OF r13p11_part FOR VALUES FROM (1) TO (100)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_part_hi PARTITION OF r13p11_part FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE INDEX r13p11_part_gin ON r13p11_part USING gin (body)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_part_log (op text, rid int8, body text)",
    )
    .await?;
    create_delete_trigger(&mut fx, "r13p11_part", "r13p11_part_log").await?;

    run_sql(
      &mut fx.session,
      "INSERT INTO r13p11_plain VALUES (1, 'plain_target')",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO r13p11_part VALUES (150, 'part_target')",
    )
    .await?;
    run_sql(&mut fx.session, "DELETE FROM r13p11_plain_log").await?;
    run_sql(&mut fx.session, "DELETE FROM r13p11_part_log").await?;

    let plain_rel = relation(1302, "r13p11_plain");
    let part_rel = relation(1303, "r13p11_part");
    let (plain_id, plain_col) = table_and_col(&fx, "r13p11_plain")?;
    let (part_id, part_col) = table_and_col(&fx, "r13p11_part")?;

    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&plain_rel).await?;
    sink.relation(&part_rel).await?;

    sink.begin(31).await?;
    sink.delete(&plain_rel, &full_row(1, "plain_wire")).await?;
    sink.delete(&part_rel, &full_row(150, "part_wire")).await?;
    sink.commit(39).await?;

    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_plain").await?,
      "0"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_part").await?,
      "0"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_plain_log").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT body FROM r13p11_plain_log").await?,
      "plain_target"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_part_log").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT rid FROM r13p11_part_log").await?,
      "150"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT body FROM r13p11_part_log").await?,
      "part_target"
    );
    let plain_target = TsQuery::parse("plain_target")?;
    assert!(
      gin_hit_li(&fx.engine, plain_id, plain_col, &plain_target)
        .await?
        .is_empty()
    );
    let part_target = TsQuery::parse("part_target")?;
    assert!(
      gin_hit_li(&fx.engine, part_id, part_col, &part_target)
        .await?
        .is_empty()
    );
    let part_wire = TsQuery::parse("part_wire")?;
    assert!(
      gin_hit_li(&fx.engine, part_id, part_col, &part_wire)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_trigger_failure_rolls_back_and_retry_has_one_side_effect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_fail (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run_sql(&mut fx.session, "CREATE TABLE r13p11_fail_log (rid int8)").await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE r13p11_fail_gate (blocked int8)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE FUNCTION r13p11_fail_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO r13p11_fail_log VALUES (OLD.id); \
         IF (SELECT count(*) FROM r13p11_fail_gate) > 0 THEN \
           RAISE EXCEPTION 'boom'; \
         END IF; \
         RETURN OLD; \
       END $$",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TRIGGER r13p11_fail_trg AFTER DELETE ON r13p11_fail \
       FOR EACH ROW EXECUTE FUNCTION r13p11_fail_fn()",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "ALTER TABLE r13p11_fail ENABLE ALWAYS TRIGGER r13p11_fail_trg",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "INSERT INTO r13p11_fail VALUES (3, 'fail_token')",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO r13p11_fail_gate VALUES (1)").await?;

    let rel = relation(1304, "r13p11_fail");
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(41).await?;
    let err = sink
      .delete(&rel, &key_row(3))
      .await
      .expect_err("delete trigger failure must abort the row");
    assert!(err.to_string().contains("boom"), "unexpected error: {err}");
    sink.abort().await?;

    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_fail").await?,
      "1"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_fail_log").await?,
      "0"
    );

    run_sql(&mut fx.session, "DELETE FROM r13p11_fail_gate").await?;
    sink.begin(42).await?;
    sink.delete(&rel, &key_row(3)).await?;
    sink.commit(0).await?;

    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_fail").await?,
      "0"
    );
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_fail_log").await?,
      "1"
    );

    sink.begin(43).await?;
    sink.delete(&rel, &key_row(3)).await?;
    sink.commit(0).await?;
    assert_eq!(
      scalar(&mut fx.session, "SELECT count(*) FROM r13p11_fail_log").await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
