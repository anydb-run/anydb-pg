//! r12p2: replicated writes recompute stored generated columns from the
//! target table definition, ignore publisher-sent generated values, and use
//! the routed leaf expression for partitioned targets.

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

fn relation(rel_id: u32, table: &str, with_generated: bool) -> InboundRelation {
  let mut col_li = vec![col("id", true), col("a", false), col("c", false)];
  if with_generated {
    col_li.push(col("b", false));
  }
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

async fn single_cell(fx: &mut Fixture, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(&mut fx.session, sql).await?;
  Ok(cell_txt(&rows[0], 0))
}

#[test]
fn replicated_insert_and_update_recompute_stored_generated_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE g (id int8 PRIMARY KEY, a int8, c int8, \
       b int8 GENERATED ALWAYS AS (a * 2) STORED); \
       CREATE INDEX g_b_idx ON g (b)",
    )
    .await?;
    let rel = relation(1221, "g", false);
    let mut sink = new_sink(&fx, 1221);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink.insert(&rel, &row(&[1, 10, 5])).await?;
    sink.commit(0x10).await?;
    let rows = run_sql(&mut fx.session, "SELECT id, a, c, b FROM g WHERE id = 1").await?;
    assert_eq!(cell_txt(&rows[0], 3), "20");

    sink.begin(2).await?;
    sink
      .update(&rel, Some(&row(&[1])), &row(&[1, 15, 5]))
      .await?;
    sink.commit(0x11).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM g WHERE id = 1").await?,
      "30"
    );
    let hit = run_sql(&mut fx.session, "SELECT id FROM g WHERE b = 30").await?;
    assert_eq!(hit.len(), 1);
    assert_eq!(cell_txt(&hit[0], 0), "1");

    // An update touching another column keeps the generated value correct.
    sink.begin(3).await?;
    sink
      .update(&rel, Some(&row(&[1])), &row(&[1, 15, 99]))
      .await?;
    sink.commit(0x12).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM g WHERE id = 1").await?,
      "30"
    );
    assert_eq!(
      single_cell(&mut fx, "SELECT c FROM g WHERE id = 1").await?,
      "99"
    );

    // Publisher-sent generated values are ignored on both insert and update.
    let rel_with_gen = relation(1221, "g", true);
    sink.relation(&rel_with_gen).await?;
    sink.begin(4).await?;
    sink.insert(&rel_with_gen, &row(&[2, 7, 1, 999])).await?;
    sink.commit(0x13).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM g WHERE id = 2").await?,
      "14"
    );
    sink.begin(5).await?;
    sink
      .update(&rel_with_gen, Some(&row(&[2])), &row(&[2, 8, 1, 999]))
      .await?;
    sink.commit(0x14).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM g WHERE id = 2").await?,
      "16"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partition_leaf_recomputes_with_leaf_generated_expression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE gp (id int8 PRIMARY KEY, a int8, \
       b int8 GENERATED ALWAYS AS (a * 2) STORED) PARTITION BY RANGE (id); \
       CREATE TABLE gp_lo PARTITION OF gp FOR VALUES FROM (1) TO (100); \
       CREATE TABLE gp_hi (id int8 PRIMARY KEY, a int8, \
       b int8 GENERATED ALWAYS AS (a * 3) STORED); \
       ALTER TABLE gp ATTACH PARTITION gp_hi FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    let rel = InboundRelation {
      rel_id: 1222,
      nspname: String::from("public"),
      relname: String::from("gp"),
      replica_identity: b'd',
      col_li: vec![col("id", true), col("a", false)],
    };
    let mut sink = new_sink(&fx, 1222);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink.insert(&rel, &row(&[5, 10])).await?;
    sink.insert(&rel, &row(&[150, 10])).await?;
    sink.commit(0x20).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM gp WHERE id = 5").await?,
      "20"
    );
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM gp WHERE id = 150").await?,
      "30"
    );

    sink.begin(2).await?;
    sink
      .update(&rel, Some(&row(&[150])), &row(&[150, 20]))
      .await?;
    sink.commit(0x21).await?;
    assert_eq!(
      single_cell(&mut fx, "SELECT b FROM gp WHERE id = 150").await?,
      "60"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
