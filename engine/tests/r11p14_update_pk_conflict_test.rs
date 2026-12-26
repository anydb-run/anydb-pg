//! r11p14: a replicated UPDATE that changes the primary key must migrate the
//! locked old row and assert the new row key does not exist, so a conflict on
//! the new key rolls back the whole transaction instead of overwriting a row.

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

fn new_sink(
  fx: &Fixture,
  rel_id: u32,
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
  .with_subscription_sync(subscription_state_key(fx.org_id, fx.db_id, rel_id), state)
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

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row
    .get(idx)
    .and_then(|cell| cell.as_deref())
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[test]
fn pk_change_conflict_rolls_back_and_retries_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO t VALUES (1, 10), (2, 20)").await?;
    let rel = relation(814, "t", vec![col("id", true), col("v", false)]);
    let key = subscription_state_key(fx.org_id, fx.db_id, 814);
    let mut sink = new_sink(&fx, 814, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink.update(&rel, Some(&row(&[1])), &row(&[2, 20])).await?;
    let err = sink
      .commit(0x10)
      .await
      .expect_err("migration onto an occupied primary key must fail");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected PK migration conflict error: {err:?}"
    );
    sink.abort().await?;

    let rows = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "20");
    assert_eq!(
      load_sync(&fx, &key).await?.map(|state| state.applied_lsn),
      None,
      "a rejected migration must not advance the durable cursor"
    );

    run_sql(&mut fx.session, "DELETE FROM t WHERE id = 2").await?;
    sink.begin(1).await?;
    sink.update(&rel, Some(&row(&[1])), &row(&[2, 20])).await?;
    sink.commit(0x20).await?;
    let rows = run_sql(&mut fx.session, "SELECT id, v FROM t ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "2");
    assert_eq!(cell_txt(&rows[0], 1), "20");
    assert_eq!(
      load_sync(&fx, &key).await?.map(|state| state.applied_lsn),
      Some(0x20)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn composite_pk_migration_checks_free_and_conflicting_new_keys() -> TestResult {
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
      "INSERT INTO c VALUES (1, 1, 10), (1, 2, 20)",
    )
    .await?;
    let rel = relation(
      815,
      "c",
      vec![col("a", true), col("b", true), col("v", false)],
    );
    let mut sink = new_sink(&fx, 815, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink
      .update(&rel, Some(&row(&[1, 1])), &row(&[1, 2, 30]))
      .await?;
    let err = sink
      .commit(0x11)
      .await
      .expect_err("composite key migration onto an occupied key must fail");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected composite migration conflict error: {err:?}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, v FROM c ORDER BY a, b").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 2), "10");
    assert_eq!(cell_txt(&rows[1], 2), "20");

    run_sql(&mut fx.session, "DELETE FROM c WHERE a = 1 AND b = 2").await?;
    sink.begin(1).await?;
    sink
      .update(&rel, Some(&row(&[1, 1])), &row(&[1, 2, 30]))
      .await?;
    sink.commit(0x12).await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, v FROM c ORDER BY a, b").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "2");
    assert_eq!(cell_txt(&rows[0], 2), "30");

    // Free composite target: (1, 2) migrates onto (2, 1).
    sink.begin(2).await?;
    sink
      .update(&rel, Some(&row(&[1, 2])), &row(&[2, 1, 40]))
      .await?;
    sink.commit(0x13).await?;
    let rows = run_sql(&mut fx.session, "SELECT a, b, v FROM c ORDER BY a, b").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "2");
    assert_eq!(cell_txt(&rows[0], 1), "1");
    assert_eq!(cell_txt(&rows[0], 2), "40");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_pk_migration_conflict_preserves_both_partitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE p (id int8 PRIMARY KEY, v int8) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE p_lo PARTITION OF p FOR VALUES FROM (1) TO (100)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE p_hi PARTITION OF p FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run_sql(&mut fx.session, "INSERT INTO p VALUES (1, 10), (150, 20)").await?;
    let rel = relation(816, "p", vec![col("id", true), col("v", false)]);
    let mut sink = new_sink(&fx, 816, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(1).await?;
    sink
      .update(&rel, Some(&row(&[1])), &row(&[150, 20]))
      .await?;
    let err = sink
      .commit(0x14)
      .await
      .expect_err("cross-partition migration onto an occupied key must fail");
    assert!(
      matches!(err, ReplError::Backend(ref msg) if msg.contains("key already exists")),
      "unexpected cross-partition conflict error: {err:?}"
    );
    sink.abort().await?;
    let rows = run_sql(&mut fx.session, "SELECT id, v FROM p ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "10");
    assert_eq!(cell_txt(&rows[1], 0), "150");
    assert_eq!(cell_txt(&rows[1], 1), "20");

    run_sql(&mut fx.session, "DELETE FROM p WHERE id = 150").await?;
    sink.begin(1).await?;
    sink
      .update(&rel, Some(&row(&[1])), &row(&[150, 20]))
      .await?;
    sink.commit(0x15).await?;
    let rows = run_sql(&mut fx.session, "SELECT id, v FROM p ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "150");
    assert_eq!(cell_txt(&rows[0], 1), "20");
    let lo = run_sql(&mut fx.session, "SELECT count(*) FROM p_lo").await?;
    assert_eq!(cell_txt(&lo[0], 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
