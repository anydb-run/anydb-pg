//! r11p8: replicated inserts into a primary-key-less table must allocate a
//! distinct physical row handle instead of reusing the first column, and
//! identity-based updates and deletes must address only the matching row.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::try_auth_lookup,
  engine::{SubscriptionSyncState, subscription_state_key},
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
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

fn relation() -> InboundRelation {
  let col = |name: &str| InboundColumn {
    name: String::from(name),
    flag: 0,
    remote_oid: 20,
    type_modifier: -1,
    sql_type: Some(SqlType::Int8),
    elem_type: None,
  };
  InboundRelation {
    rel_id: 801,
    nspname: String::from("public"),
    relname: String::from("t"),
    replica_identity: b'f',
    col_li: vec![col("a"), col("b")],
  }
}

fn row(a: Option<i64>, b: i64) -> InboundRow {
  let encode = |value: Option<i64>| value.map(|v| v.to_string().into_bytes());
  InboundRow {
    value_li: vec![encode(a), Some(b.to_string().into_bytes())],
    binary_li: vec![false, false],
  }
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
  .with_subscription_sync(
    subscription_state_key(fx.org_id, fx.db_id, 801),
    SubscriptionSyncState::default(),
  )
}

async fn count(fx: &mut Fixture, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(&mut fx.session, sql).await?;
  Ok(
    rows[0][0]
      .as_deref()
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .unwrap_or_default(),
  )
}

#[test]
fn no_pk_inserts_allocate_distinct_handles_and_identity_changes_single_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(&mut fx.session, "CREATE TABLE t (a int8, b int8)").await?;
    let rel = relation();

    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;
    sink.begin(1).await?;
    sink.insert(&rel, &row(Some(7), 1)).await?;
    sink.insert(&rel, &row(Some(7), 2)).await?;
    sink.insert(&rel, &row(None, 3)).await?;
    sink.insert(&rel, &row(Some(7), 1)).await?;
    sink.commit(0x10).await?;
    drop(sink);

    assert_eq!(count(&mut fx, "SELECT count(*) FROM t").await?, "4");
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 7").await?,
      "3"
    );
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a IS NULL").await?,
      "1"
    );

    // Simulated restart: persisted rows keep distinct handles addressable by
    // the full replica identity.
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel).await?;

    sink.begin(2).await?;
    sink
      .update(&rel, Some(&row(Some(7), 2)), &row(Some(7), 9))
      .await?;
    sink.commit(0x11).await?;
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 7 AND b = 9").await?,
      "1"
    );
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 7 AND b = 2").await?,
      "0"
    );

    sink.begin(3).await?;
    sink.delete(&rel, &row(Some(7), 1)).await?;
    sink.commit(0x12).await?;
    assert_eq!(count(&mut fx, "SELECT count(*) FROM t").await?, "3");
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 7 AND b = 1").await?,
      "1"
    );

    sink.begin(4).await?;
    sink
      .update(&rel, Some(&row(Some(7), 1)), &row(Some(8), 5))
      .await?;
    sink.commit(0x13).await?;
    assert_eq!(count(&mut fx, "SELECT count(*) FROM t").await?, "3");
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 8 AND b = 5").await?,
      "1"
    );
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a = 7 AND b = 1").await?,
      "0"
    );

    sink.begin(5).await?;
    sink.delete(&rel, &row(None, 3)).await?;
    sink.commit(0x14).await?;
    assert_eq!(count(&mut fx, "SELECT count(*) FROM t").await?, "2");
    assert_eq!(
      count(&mut fx, "SELECT count(*) FROM t WHERE a IS NULL").await?,
      "0"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
