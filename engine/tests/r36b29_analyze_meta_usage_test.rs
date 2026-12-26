//! ANALYZE metadata deltas must merge only after the auxiliary transaction commits.

use std::{error, rc::Rc};

use anydb_base::OrgId;

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

use anydb_base::{MetaUsageDelta, TimeoutBudget, TimeoutCeiling, now_ms};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvErr;
use anydb_usage::{HOUR_MS, channel_pair};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeFault, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_ok(session: &mut EmbedSqlSession<ProbeStore>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("sql `{sql}` failed ({}): {}", diag.sqlstate, diag.message))?;
  Ok(())
}

#[test]
fn analyze_merges_metadata_only_after_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?;
    let (sender, receiver) = channel_pair(64);
    engine.set_usage_sink(sender.sink());
    let mut collector = receiver.into_collector(1);
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_ok(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY, v int4)").await?;

    engine.flush_local_meta_usage();
    collector.drain();
    let key = (org_id, db_id, now_ms() / HOUR_MS);
    let before = collector.meta_batch().get(key).unwrap_or_default();

    metric.push_fault(ProbeFault::CommitErr(KvErr::Conflict));
    let abort = AbortSource::new();
    let result = session
      .execute_simple("ANALYZE t", TimeoutBudget::empty(), &abort.token())
      .await;
    assert!(result.is_err(), "conflicted ANALYZE commit must fail");
    engine.flush_local_meta_usage();
    collector.drain();
    let after_failure = collector.meta_batch().get(key).unwrap_or_default();
    assert_eq!(
      after_failure, before,
      "failed ANALYZE must not leak metadata deltas"
    );

    exec_ok(&mut session, "ANALYZE t").await?;
    engine.flush_local_meta_usage();
    collector.drain();
    let after_commit = collector.meta_batch().get(key).unwrap_or_default();
    assert_ne!(
      after_commit, before,
      "committed ANALYZE must record stats bytes"
    );
    assert!(
      after_commit.meta_byte_delta > before.meta_byte_delta,
      "committed ANALYZE must add metadata bytes: {:?} -> {:?}",
      before,
      after_commit
    );
    assert_eq!(
      after_commit,
      MetaUsageDelta::new(
        after_commit.meta_byte_delta,
        before.db_cnt_delta,
        before.table_cnt_delta,
        before.obj_cnt_delta,
      )
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
