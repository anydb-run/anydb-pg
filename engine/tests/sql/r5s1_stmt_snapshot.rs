//! One `READ COMMITTED` statement must give point reads, range scans, and
//! index backfills the same statement snapshot, while `REPEATABLE READ` must
//! keep the transaction snapshot.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

struct Fixture {
  log: Rc<ProbeMetric>,
  session_a: EmbedSqlSession<ProbeStore>,
  session_b: EmbedSqlSession<ProbeStore>,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, log) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      store, keyspace, &cfg,
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let session_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), database.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let session_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    Ok(Self {
      log,
      session_a,
      session_b,
    })
  }
}

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn exec_ok<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

#[test]
fn read_committed_pushdown_uses_the_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE snap (id int8 PRIMARY KEY, grp int4, name text)",
      "CREATE INDEX snap_grp ON snap (grp)",
      "INSERT INTO snap VALUES (1, 1, 'a')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL READ COMMITTED").await?;
    exec_ok(&mut f.session_a, "SELECT id FROM snap WHERE id > 0").await?;

    exec_ok(&mut f.session_b, "INSERT INTO snap VALUES (2, 1, 'b')").await?;
    let tso_after_commit = f.log.max_tso.get();

    let read_before = f.log.user_read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap WHERE id > 0").await?;
    assert!(f.log.user_read_cnt.get() > read_before);
    let range_ts = f.log.last_user_read_ts.get();
    assert!(
      range_ts > tso_after_commit,
      "scan reused transaction start {range_ts} instead of a newer statement snapshot \
       (latest tso before the statement was {tso_after_commit})"
    );

    // An index scan and its table backfill must share the statement snapshot.
    let read_index_before = f.log.user_read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id, name FROM snap WHERE grp = 1").await?;
    assert!(f.log.user_read_cnt.get() > read_index_before);
    assert!(
      f.log.last_user_read_ts.get() > tso_after_commit,
      "index scan reused the transaction start snapshot"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn repeatable_read_pushdown_keeps_the_transaction_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE snap_rr (id int8 PRIMARY KEY, grp int4, name text)",
      "CREATE INDEX snap_rr_grp ON snap_rr (grp)",
      "INSERT INTO snap_rr VALUES (1, 1, 'a')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let first_read_before = f.log.user_read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap_rr WHERE id = 1").await?;
    assert!(f.log.user_read_cnt.get() > first_read_before);
    let txn_snapshot = f.log.last_user_read_ts.get();

    exec_ok(&mut f.session_b, "INSERT INTO snap_rr VALUES (2, 1, 'b')").await?;
    let second_before = f.log.user_read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap_rr WHERE id > 0").await?;
    assert!(f.log.user_read_cnt.get() > second_before);
    assert_eq!(
      f.log.last_user_read_ts.get(),
      txn_snapshot,
      "repeatable read scan must keep the transaction snapshot"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
