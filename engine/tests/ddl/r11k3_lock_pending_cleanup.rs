//! r11k3: transaction rollback drains a queued unconfirmed table-lock
//! application so the node stays online and another session takes the lock.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, SYS_ADVISORY_LOCK, table_boundary, table_prefix_with};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KvErr, KvStore};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeFault, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| diag.message.to_string())
}

async fn table_lock_row_cnt(
  catalog: &Catalog<ProbeStore>,
  ts: u64,
) -> Result<usize, Box<dyn error::Error>> {
  let begin = table_prefix_with(SYS_ADVISORY_LOCK, 0);
  let end = table_boundary(SYS_ADVISORY_LOCK + 1);
  let (rows, _) = catalog
    .scan_page_at(begin, end, ts, 16, TimeoutBudget::empty())
    .await?;
  Ok(rows.len())
}

#[test]
fn r11k3_rollback_cleans_pending_table_lock_for_new_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let probe = client.clone();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("r11k3_org", "r11k3_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(&mut session, "CREATE TABLE t (id int4)").await?;
    run_sql(&mut session, "BEGIN").await?;
    metric.push_fault(ProbeFault::CommitReplyLossThenGetErr(
      KvErr::Unavailable("injected lock commit reply loss".into()),
      KvErr::Internal("injected table-lock cleanup failure".into()),
    ));
    assert!(
      run_sql(&mut session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
        .await
        .is_err(),
      "the injected post-commit failure must fail LOCK TABLE"
    );
    let probe_catalog = Catalog::new(probe)?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog, engine.probe().tso.tso().await?).await?,
      2,
      "holder row and guard row remain queued before rollback"
    );
    run_sql(&mut session, "ROLLBACK").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog, engine.probe().tso.tso().await?).await?,
      0,
      "rollback must clean the queued holder and guard rows"
    );
    run_sql(&mut other, "BEGIN").await?;
    run_sql(&mut other, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run_sql(&mut other, "ROLLBACK").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog, engine.probe().tso.tso().await?).await?,
      0,
      "the new session must not leave residual rows"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn r11k3_disconnect_cleans_pending_table_lock_for_new_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let probe = client.clone();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      client, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed(
        "r11k3_disc_org",
        "r11k3_disc_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    {
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      run_sql(&mut session, "CREATE TABLE t (id int4)").await?;
      run_sql(&mut session, "BEGIN").await?;
      metric.push_fault(ProbeFault::CommitReplyLossThenGetErr(
        KvErr::Unavailable("injected lock commit reply loss".into()),
        KvErr::Internal("injected table-lock cleanup failure".into()),
      ));
      assert!(
        run_sql(&mut session, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
          .await
          .is_err(),
        "the injected post-commit failure must fail LOCK TABLE"
      );
    }
    let probe_catalog = Catalog::new(probe)?;
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(&mut other, "BEGIN").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog, engine.probe().tso.tso().await?).await?,
      0,
      "the next statement after disconnect must clean the queued rows"
    );
    run_sql(&mut other, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT").await?;
    run_sql(&mut other, "ROLLBACK").await?;
    assert_eq!(
      table_lock_row_cnt(&probe_catalog, engine.probe().tso.tso().await?).await?,
      0
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}
