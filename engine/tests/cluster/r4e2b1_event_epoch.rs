//! Physical table lookup and cluster-wide schema epochs.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec(
  session: &mut EmbedSqlSession<anydb_kv_mock::MockTiKvClient>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|err| diag(err).into())
}

#[test]
fn replication_phys_index_resolves_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "phys_index",
        "phys_index_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    exec(&mut session, "CREATE TABLE phys_idx (id int4 PRIMARY KEY);").await?;
    let dir = engine.probe().dir;
    let (phys, scope) = {
      let dir = dir.borrow();
      let table = dir
        .table(org_id, db_id, "phys_idx")
        .ok_or("created table is missing from the directory")?;
      (
        table.meta.phys_table_id,
        table.meta.scope_id.map(|value| value.get()),
      )
    };
    let dir = dir.borrow();
    let found = dir
      .table_by_phys_id(org_id, db_id, phys, scope)
      .ok_or("physical table index did not resolve the created table")?;
    assert_eq!(found.meta.phys_table_id, phys);
    assert_eq!(found.meta.name.as_str(), "phys_idx");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn node_lease_reports_global_schema_epoch_across_databases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "epoch_global",
        "epoch_db1",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    exec(
      &mut session,
      "CREATE TABLE epoch_one (id int4 PRIMARY KEY);",
    )
    .await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let first = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_schema_ver;
    assert!(first > 0, "a DDL must publish a nonzero applied epoch");

    // A second database on the same node must not lower the reported applied
    // watermark; the node reports the highest resident database epoch.
    let (org2, db2, role2) = engine
      .seed(
        "epoch_global",
        "epoch_db2",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session2 =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org2, db2, role2).identity);
    exec(
      &mut session2,
      "CREATE TABLE epoch_two (id int4 PRIMARY KEY);",
    )
    .await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let second = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_schema_ver;
    assert!(
      second >= first,
      "the applied watermark must not regress across databases, got {second} after {first}"
    );

    // An idle infra tick must not park on a timer: the cooperative CDC drain
    // returns promptly and leaves the feed for the next caller wake.
    let mut instance = support::new_instance(cfg).await?;
    let started = Instant::now();
    instance.infra_tick().await?;
    assert!(
      started.elapsed() < Duration::from_millis(500),
      "an idle infra tick must not wait on a fixed poll window"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
