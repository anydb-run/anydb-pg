//! `DROP DATABASE` must propagate object ACL delete failures.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn drop_database_propagates_acl_delete_failure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client, keyspace, &cfg,
    )?);
    let (org, db, role) = engine
      .seed(
        "acl_delete_fail",
        "acl_delete_fail_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    session
      .execute_simple(
        "CREATE DATABASE victim",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    *metric.fail_delete_msg.borrow_mut() = String::from("injected acl delete failure");
    metric.fail_any_delete.set(true);
    let err = session
      .execute_simple(
        "DROP DATABASE victim",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .expect_err("ACL delete failure must abort DROP DATABASE");
    assert!(
      err.message.contains("injected acl delete failure"),
      "ACL delete failure must surface to the caller: {}",
      err.message
    );
    Ok(())
  }))
}
