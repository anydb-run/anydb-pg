//! A failed online index build must archive its job and release the shard
//! lease instead of leaving either behind until the lease TTL expires.

use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{DdlLease, ddl_shard_lease_key};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJobState};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use execute::exec_all;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{execute, support};

type TestResult = Result<(), String>;

/// Runs one statement expected to fail and returns its `SQLSTATE`.
async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

/// Reads the durable lease row of one shard.
async fn read_lease(backend: &MockTiKvClient, shard: u16) -> Result<Option<DdlLease>, String> {
  let ts = backend.tso().await.map_err(|err| err.to_string())?;
  let raw = backend
    .get(GetReq {
      key_li: vec![ddl_shard_lease_key(shard)],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| err.to_string())?
    .into_iter()
    .next()
    .flatten();
  raw
    .as_deref()
    .map(DdlLease::decode)
    .transpose()
    .map_err(|err| err.to_string())
}

#[test]
fn failed_unique_build_archives_the_job_and_releases_the_lease() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster) = support::engine_parts(&cfg).map_err(|err| err.to_string())?;
    let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed(
        "lease_fail_t",
        "lease_fail_db",
        "lease_admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), db, role).identity,
    );

    exec_all(
      &mut session,
      "CREATE TABLE dup_items (id int8 PRIMARY KEY, v int4)",
    )
    .await?;
    exec_all(&mut session, "INSERT INTO dup_items VALUES (1, 7), (2, 7)").await?;
    // Duplicate values fail the unique backfill after the job row and the shard
    // lease are already durable, exercising the failure archive and release.
    let sqlstate = exec_err(
      &mut session,
      "CREATE UNIQUE INDEX dup_items_v_idx ON dup_items (v)",
    )
    .await?;
    assert_eq!(
      sqlstate, "23505",
      "the duplicate backfill must report a unique violation"
    );

    let probe_backend = MockTiKvClient::new(cluster, codec);
    let probe = DdlExecutor::new(probe_backend.clone(), DEFAULT_DDL_SHARD_CNT, 0)
      .map_err(|err| err.to_string())?;
    let shard = probe.queue().shard_of(org.org_id.get());
    let budget = TimeoutBudget::empty();
    assert!(
      probe
        .queue()
        .pending(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .is_empty(),
      "a failed DDL job must leave no active queue row"
    );
    let history = probe
      .queue()
      .history(shard, budget)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(
      history.len(),
      1,
      "the failed DDL job must be archived exactly once"
    );
    assert_eq!(
      history[0].state,
      DdlJobState::Failed,
      "the archived job must keep its failed terminal state"
    );
    assert!(
      read_lease(&probe_backend, shard).await?.is_none(),
      "the shard lease must be released instead of lingering until its TTL"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
