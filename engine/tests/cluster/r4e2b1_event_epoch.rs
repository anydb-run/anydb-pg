//! Physical table lookup and cluster-wide schema epochs.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, RuntimeInvalidation, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestResult {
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
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(&mut session, "CREATE TABLE phys_idx (id int4 PRIMARY KEY);").await?;
    let dir = engine.probe().dir;
    let phys = {
      let dir = dir.borrow();
      let table = dir
        .table(org_id, db_id, "phys_idx")
        .ok_or("created table is missing from the directory")?;
      table.meta.phys_table_id
    };
    let dir = dir.borrow();
    let found = dir
      .table_by_phys_id(org_id, db_id, phys)
      .ok_or("physical table index did not resolve the created table")?;
    assert_eq!(found.meta.phys_table_id, phys);
    assert_eq!(found.meta.name.as_str(), "phys_idx");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn node_lease_reports_control_ts_across_databases() -> TestResult {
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
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut session,
      "CREATE TABLE epoch_one (id int4 PRIMARY KEY);",
    )
    .await?;
    // A DDL commit by this node advances its local schema state; the lease
    // reports the control-plane CDC watermark this node consumed instead.
    let ts1 = Tso::new(engine.probe().tso.tso().await?);
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org.tenant_id),
      },
      ts1,
    ));
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let first = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_control_ts;
    assert_eq!(
      first,
      ts1.get(),
      "the node lease must report the consumed control-plane watermark"
    );

    // A second database on the same node must not lower the watermark: the
    // control-plane CDC timestamp is globally monotonic across databases.
    let (org2, db2, role2) = engine
      .seed(
        "epoch_global",
        "epoch_db2",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session2 = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org2.clone(), db2, role2)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut session2,
      "CREATE TABLE epoch_two (id int4 PRIMARY KEY);",
    )
    .await?;
    let ts2 = Tso::new(engine.probe().tso.tso().await?);
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org2.tenant_id),
      },
      ts2,
    ));
    // A stale control event must not regress the reported watermark.
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(org2.tenant_id),
      },
      ts1,
    ));
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let second = engine
      .probe()
      .kv
      .get_node_lease(engine.node_id.get(), TimeoutBudget::empty())
      .await?
      .ok_or("node lease is missing")?
      .applied_control_ts;
    assert!(
      second >= first && second >= ts2.get(),
      "the control-plane watermark must not regress across databases, got {second} after {first}"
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
