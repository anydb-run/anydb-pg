//! r11p9: replicated inserts must use strict insert semantics and initial-copy
//! batch retries must resume from the committed batch cursor instead of
//! overwriting rows that share a key.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{Error as ReplError, InboundColumn, InboundRelation, InboundRow, InboundSink};
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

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

fn col(name: &str, key: bool) -> InboundColumn {
  InboundColumn {
    name: String::from(name),
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    remote_oid: 20,
    type_modifier: -1,
    sql_type: Some(SqlType::Int8),
    elem_type: None,
  }
}

fn relation(rel_id: u32, table: &str, col_li: Vec<InboundColumn>) -> InboundRelation {
  InboundRelation {
    rel_id,
    nspname: String::from("public"),
    relname: String::from(table),
    replica_identity: b'd',
    col_li,
  }
}

fn row(value_li: &[i64]) -> InboundRow {
  InboundRow {
    value_li: value_li
      .iter()
      .map(|value| Some(value.to_string().into_bytes()))
      .collect(),
    binary_li: vec![false; value_li.len()],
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
  .with_trigger_host(Rc::clone(&fx.engine), fx.auth.clone())
  .with_subscription_sync(sync_key, state)
}

async fn load_sync(
  fx: &Fixture,
  key: &[u8],
) -> Result<Option<SubscriptionSyncState>, Box<dyn error::Error>> {
  let raw = fx
    .engine
    .probe()
    .kv
    .get_raw(key, TimeoutBudget::empty())
    .await?;
  raw
    .map(|raw| SubscriptionSyncState::decode(&raw).map_err(|err| err.to_string().into()))
    .transpose()
}

async fn count_rows(fx: &mut Fixture, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(&mut fx.session, sql).await?;
  Ok(cell_txt(&rows[0], 0))
}

#[test]
fn primary_key_conflict_aborts_without_side_effects_and_retries_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut fx.session, "CREATE INDEX t_v_idx ON t (v)").await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10)").await?;
    run_sql(&mut fx.session, "CREATE TABLE t_log (rid int8)").await?;
    run_sql(
      &mut fx.session,
      "CREATE FUNCTION t_log_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO t_log VALUES (NEW.id); \
         RETURN NEW; \
       END $$",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TRIGGER t_trg AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION t_log_fn()",
    )
    .await?;
    run_sql(&mut fx.session, "ALTER TABLE t ENABLE ALWAYS TRIGGER t_trg").await?;

    let rel = relation(901, "t", vec![col("id", true), col("v", false)]);
    let key = subscription_state_key(fx.org_id, fx.db_id, 901);
    let mut sink = new_sink(&fx, key.clone(), SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink.insert(&rel, &row(&[1, 20])).await?;
    let err = sink
      .commit(0x20)
      .await
      .expect_err("duplicate primary key must fail the inbound transaction");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected duplicate PK error: {err:?}"
    );
    // Simulated stream rollback after the failed commit.
    sink.abort().await?;

    let rows = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t WHERE v = 10").await?,
      "1"
    );
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t WHERE v = 20").await?,
      "0"
    );
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t_log").await?,
      "0"
    );
    assert_eq!(
      load_sync(&fx, &key).await?.map(|state| state.applied_lsn),
      None,
      "a rejected transaction must not advance the durable cursor"
    );

    // Clear the local conflict and retry the same source transaction.
    run_sql(&mut fx.session, "DELETE FROM t WHERE id = 1").await?;
    sink.begin(1).await?;
    sink.insert(&rel, &row(&[1, 20])).await?;
    sink.commit(0x20).await?;

    let rows = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "20");
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t WHERE v = 20").await?,
      "1"
    );
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t WHERE v = 10").await?,
      "0"
    );
    assert_eq!(
      count_rows(&mut fx, "SELECT count(*) FROM t_log").await?,
      "1"
    );
    assert_eq!(
      load_sync(&fx, &key).await?.map(|state| state.applied_lsn),
      Some(0x20)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn composite_primary_key_conflict_and_non_primary_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE c (a int8, b int8, v int8, PRIMARY KEY (a, b))",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE u (id int8 PRIMARY KEY, uk int8 UNIQUE, v int8)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO c VALUES (1, 2, 10)").await?;
    run_sql(&mut fx.session, "INSERT INTO u VALUES (1, 5, 10)").await?;

    let c_rel = relation(
      902,
      "c",
      vec![col("a", true), col("b", true), col("v", false)],
    );
    let mut sink = new_sink(
      &fx,
      subscription_state_key(fx.org_id, fx.db_id, 902),
      SubscriptionSyncState::default(),
    );
    sink.set_session_replication_role(true).await?;
    sink.relation(&c_rel).await?;

    sink.begin(1).await?;
    sink.insert(&c_rel, &row(&[1, 2, 20])).await?;
    let err = sink
      .commit(0x11)
      .await
      .expect_err("composite primary key conflict must fail commit");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected composite PK error: {err:?}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, v FROM c").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 2), "10");

    run_sql(&mut fx.session, "DELETE FROM c WHERE a = 1 AND b = 2").await?;
    sink.begin(1).await?;
    sink.insert(&c_rel, &row(&[1, 2, 20])).await?;
    sink.commit(0x11).await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, v FROM c").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 2), "20");

    let u_rel = relation(
      903,
      "u",
      vec![col("id", true), col("uk", false), col("v", false)],
    );
    sink.relation(&u_rel).await?;
    sink.begin(2).await?;
    sink.insert(&u_rel, &row(&[2, 5, 20])).await?;
    let err = sink
      .commit(0x12)
      .await
      .expect_err("non-primary unique conflict must fail commit");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected unique index conflict error: {err:?}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT id, uk, v FROM u ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 2), "10");

    run_sql(&mut fx.session, "DELETE FROM u WHERE id = 1").await?;
    sink.begin(2).await?;
    sink.insert(&u_rel, &row(&[2, 5, 20])).await?;
    sink.commit(0x12).await?;
    let rows = run_sql(&mut fx.session, "SELECT id, uk, v FROM u ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "2");
    assert_eq!(cell_txt(&rows[0], 1), "5");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn initial_copy_retry_skips_committed_batches_without_duplicate_inserts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE cp (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    let rel = relation(904, "cp", vec![col("id", true), col("v", false)]);
    let key = subscription_state_key(fx.org_id, fx.db_id, 904);

    let mut sink = new_sink(&fx, key.clone(), SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;
    sink.begin_table_copy("public", "cp");
    sink.begin(0).await?;
    sink.insert(&rel, &row(&[1, 10])).await?;
    sink.insert(&rel, &row(&[2, 20])).await?;
    sink.insert(&rel, &row(&[3, 30])).await?;
    sink.commit(0).await?;
    let state = load_sync(&fx, &key)
      .await?
      .ok_or("missing persisted copy phase")?;
    assert_eq!(
      state.table_phase("public", "cp"),
      Some(SubTablePhase::DataCopy)
    );
    sink.abort().await?;

    // Simulated process restart: a new sink resumes the same table copy and
    // receives the COPY stream from row 1 again. Committed rows 1..3 must be
    // skipped by their committed batch cursor rather than overwritten.
    let mut resumed = new_sink(&fx, key, state);
    resumed.set_session_replication_role(true).await?;
    resumed.relation(&rel).await?;
    resumed.begin_table_copy("public", "cp");
    resumed.begin(0).await?;
    for values in [[1, 10], [2, 20], [3, 30], [4, 40], [5, 50]] {
      resumed.insert(&rel, &row(&values)).await?;
    }
    resumed.commit(0).await?;
    resumed.finish_table_copy("public", "cp").await?;

    let rows = run_sql(&mut fx.session, "SELECT id, v FROM cp ORDER BY id").await?;
    assert_eq!(rows.len(), 5);
    for (idx, expected) in [10_i64, 20, 30, 40, 50].into_iter().enumerate() {
      assert_eq!(cell_txt(&rows[idx], 0), (idx + 1).to_string());
      assert_eq!(cell_txt(&rows[idx], 1), expected.to_string());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
