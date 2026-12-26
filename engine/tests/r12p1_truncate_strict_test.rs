//! r12p1: replicated TRUNCATE must reject unknown relations, missing target
//! tables and unsupported option bits instead of skipping them and advancing
//! the applied LSN.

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
use anydb_pg_repl::{
  Error as ReplError, InboundColumn, InboundRelation, InboundSink, TRUNCATE_CASCADE,
  TRUNCATE_RESTART_IDENTITY,
};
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

fn relation(rel_id: u32, table: &str) -> InboundRelation {
  InboundRelation {
    rel_id,
    nspname: String::from("public"),
    relname: String::from(table),
    replica_identity: b'd',
    col_li: vec![InboundColumn {
      name: String::from("id"),
      flag: 1,
      remote_oid: 20,
      type_modifier: -1,
      sql_type: Some(SqlType::Int8),
      elem_type: None,
    }],
  }
}

fn new_sink(fx: &Fixture) -> EmbedInboundSink<ScopedMemKvStore> {
  let key = subscription_state_key(fx.org_id, fx.db_id, 1201);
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
  .with_subscription_sync(key, SubscriptionSyncState::default())
}

async fn load_lsn(fx: &Fixture) -> Result<Option<u64>, Box<dyn error::Error>> {
  let key = subscription_state_key(fx.org_id, fx.db_id, 1201);
  let raw = fx
    .engine
    .probe()
    .kv
    .get_raw(&key, TimeoutBudget::empty())
    .await?;
  Ok(
    raw
      .map(|raw| SubscriptionSyncState::decode(&raw).map(|state| state.applied_lsn))
      .transpose()
      .map_err(|err| err.to_string())?,
  )
}

async fn count(fx: &mut Fixture, table: &str) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(&mut fx.session, &format!("SELECT count(*) FROM {table}")).await?;
  Ok(
    rows[0][0]
      .as_deref()
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .unwrap_or_default(),
  )
}

#[test]
fn missing_relation_table_and_unsupported_options_fail_without_advancing_lsn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE a (id int8 PRIMARY KEY); INSERT INTO a VALUES (1); \
       CREATE TABLE b_local (id int8 PRIMARY KEY); INSERT INTO b_local VALUES (1)",
    )
    .await?;
    let rel_a = relation(1202, "a");
    let rel_missing = relation(1203, "missing_table");
    let rel_unknown = relation(1299, "never_registered");
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel_a).await?;
    sink.relation(&rel_missing).await?;

    // Unknown relation id is a protocol error.
    sink.begin(1).await?;
    let err = sink
      .truncate(&[1299], 0)
      .await
      .expect_err("unknown relation id must fail");
    assert!(
      matches!(err, ReplError::Protocol(_)),
      "expected Protocol for unknown relation, got {err:?}"
    );
    sink.abort().await?;
    assert_eq!(load_lsn(&fx).await?, None);

    // Missing target table fails and leaves the existing table intact.
    sink.begin(1).await?;
    let err = sink
      .truncate(&[1203], 0)
      .await
      .expect_err("missing target table must fail");
    assert!(
      matches!(
        err,
        ReplError::Hook(ref msg) if msg.contains("not found in local database")
      ),
      "expected missing-table Hook error, got {err:?}"
    );
    sink.abort().await?;
    assert_eq!(count(&mut fx, "a").await?, "1");
    assert_eq!(load_lsn(&fx).await?, None);

    // One missing table in a multi-table TRUNCATE rolls back the earlier one.
    sink.begin(1).await?;
    let err = sink
      .truncate(&[1202, 1203], 0)
      .await
      .expect_err("missing table in multi-table TRUNCATE must fail");
    assert!(
      matches!(
        err,
        ReplError::Hook(ref msg) if msg.contains("not found in local database")
      ),
      "expected partial missing-table Hook error, got {err:?}"
    );
    sink.abort().await?;
    assert_eq!(count(&mut fx, "a").await?, "1");
    assert_eq!(load_lsn(&fx).await?, None);

    // Unsupported option bits are rejected explicitly.
    let _ = rel_unknown;
    for opt in [TRUNCATE_RESTART_IDENTITY, TRUNCATE_CASCADE] {
      sink.begin(1).await?;
      let err = sink
        .truncate(&[1202], opt)
        .await
        .expect_err("unsupported TRUNCATE option must fail");
      assert!(
        matches!(err, ReplError::Unsupported(_)),
        "expected Unsupported for opt={opt}, got {err:?}"
      );
      sink.abort().await?;
      assert_eq!(count(&mut fx, "a").await?, "1");
      assert_eq!(load_lsn(&fx).await?, None);
    }

    // Existing single-table TRUNCATE still succeeds and advances the cursor.
    sink.begin(2).await?;
    sink.truncate(&[1202], 0).await?;
    sink.commit(0x30).await?;
    assert_eq!(count(&mut fx, "a").await?, "0");
    assert_eq!(load_lsn(&fx).await?, Some(0x30));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_table_truncate_with_all_targets_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE a (id int8 PRIMARY KEY); INSERT INTO a VALUES (1), (2); \
       CREATE TABLE b (id int8 PRIMARY KEY); INSERT INTO b VALUES (3)",
    )
    .await?;
    let rel_a = relation(1204, "a");
    let rel_b = relation(1205, "b");
    let mut sink = new_sink(&fx);
    sink.set_session_replication_role(true).await?;
    sink.relation(&rel_a).await?;
    sink.relation(&rel_b).await?;
    sink.begin(1).await?;
    sink.truncate(&[1204, 1205], 0).await?;
    sink.commit(0x40).await?;
    assert_eq!(count(&mut fx, "a").await?, "0");
    assert_eq!(count(&mut fx, "b").await?, "0");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
