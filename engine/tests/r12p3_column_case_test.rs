//! r12p3: replication maps publisher columns to target columns by exact
//! PostgreSQL identifier match and reports a missing replicated column instead
//! of falling back to a case-insensitive match.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink};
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
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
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

fn new_sink(fx: &Fixture, rel_id: u32) -> EmbedInboundSink<ScopedMemKvStore> {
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
  .with_subscription_sync(
    subscription_state_key(fx.org_id, fx.db_id, rel_id),
    SubscriptionSyncState::default(),
  )
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row
    .get(idx)
    .and_then(|cell| cell.as_deref())
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[test]
fn case_mismatched_publisher_column_fails_instead_of_mapping_to_other_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(&mut fx.session, "CREATE TABLE t (id int8 PRIMARY KEY)").await?;
    let rel = relation(1231, "t", vec![col("Id", true)]);
    let mut sink = new_sink(&fx, 1231);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    assert!(
      sink.insert(&rel, &row(&[5])).await.is_err(),
      "missing quoted column must fail insert"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
    assert_eq!(cell_txt(&rows[0], 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn distinct_quoted_and_unquoted_columns_receive_their_own_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      r#"CREATE TABLE m (id int8 PRIMARY KEY, "Id" int8)"#,
    )
    .await?;
    let rel = relation(1232, "m", vec![col("Id", false), col("id", true)]);
    let mut sink = new_sink(&fx, 1232);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink.insert(&rel, &row(&[10, 1])).await?;
    sink.commit(0x10).await?;
    let rows = run_sql(&mut fx.session, r#"SELECT id, "Id" FROM m"#).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_rejects_missing_case_mismatched_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE u (id int8 PRIMARY KEY, v int8); INSERT INTO u VALUES (1, 10)",
    )
    .await?;
    let rel = relation(1233, "u", vec![col("id", true), col("V", false)]);
    let mut sink = new_sink(&fx, 1233);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    assert!(
      sink
        .update(&rel, Some(&row(&[1])), &row(&[1, 99]))
        .await
        .is_err(),
      "missing quoted target column must fail update"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT id, v FROM u WHERE id = 1").await?;
    assert_eq!(cell_txt(&rows[0], 1), "10");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn exact_case_matching_behavior_is_unchanged() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE n (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    let rel = relation(1234, "n", vec![col("id", true), col("v", false)]);
    let mut sink = new_sink(&fx, 1234);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &row(&[7, 70])).await?;
    sink.commit(0x11).await?;
    let rows = run_sql(&mut fx.session, "SELECT id, v FROM n WHERE id = 7").await?;
    assert_eq!(cell_txt(&rows[0], 0), "7");
    assert_eq!(cell_txt(&rows[0], 1), "70");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
