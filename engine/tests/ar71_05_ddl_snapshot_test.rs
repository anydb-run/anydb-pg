//! Regression tests for `AR71_05`:
//! - Auto-commit and non-table DDL (`CREATE SCHEMA`, `CREATE ROLE`, `GRANT`) skip full-DB
//!   `PlannedTableSnapshot` / `index_li` cloning cleanly.
//! - Explicit transactions with `> 8` staged tables exercise the `ihash::HashSet<TableId>`
//!   deduplication path alongside index-fingerprint comparison (`non_index` vs index DDL).

use std::{error::Error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type Row = Vec<Option<Vec<u8>>>;
type TestResult = Result<(), Box<dyn Error>>;

struct TestEnv {
  instance: AnyDbInstance<ProbeStore, ProbeCdcFeed>,
  sess: EmbedSqlSession<ProbeStore>,
}

fn diag_str(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn setup_env(db_name: &str) -> Result<TestEnv, Box<dyn Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("ar71_org", db_name, "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role).map_err(|err| format!("auth lookup failed: {err}"))?;
  let sess = EmbedSqlSession::new(Rc::clone(&handle), auth.identity);
  Ok(TestEnv { instance, sess })
}

#[test]
fn ar71_05_non_table_ddl_and_hashset_staged_table_fence_refresh() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut env = setup_env("ar71_05_multi_db").await?;

    // Auto-commit non-table and indexed-table DDL setup (`fence_txn.is_none()`).
    exec(&mut env.sess, "CREATE SCHEMA ar71_s;")
      .await
      .map_err(diag_str)?;
    exec(&mut env.sess, "CREATE ROLE ar71_reader;")
      .await
      .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "CREATE TABLE ar71_s.t0 (id int PRIMARY KEY, v int);",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "CREATE INDEX ar71_t0_v_idx ON ar71_s.t0 (v);",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "CREATE TABLE ar71_s.t1 (id int PRIMARY KEY, v int);",
    )
    .await
    .map_err(diag_str)?;
    for idx in 0..10_u32 {
      exec(
        &mut env.sess,
        &format!("CREATE TABLE ar71_s.staged_{idx} (k int PRIMARY KEY, v int);"),
      )
      .await
      .map_err(diag_str)?;
    }

    // Explicit transaction 1: run non-table DDL (`GRANT`) and non-index DDL
    // (`ALTER TABLE ADD COLUMN`) around DML on `t0` to verify `FenceReset::Refresh`.
    exec(&mut env.sess, "BEGIN;").await.map_err(diag_str)?;
    exec(
      &mut env.sess,
      "INSERT INTO ar71_s.t0 (id, v) VALUES (1, 10);",
    )
    .await
    .map_err(diag_str)?;
    exec(&mut env.sess, "GRANT SELECT ON ar71_s.t0 TO ar71_reader;")
      .await
      .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "ALTER TABLE ar71_s.t0 ADD COLUMN note text DEFAULT 'ok';",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "INSERT INTO ar71_s.t0 (id, v, note) VALUES (2, 20, 'hi');",
    )
    .await
    .map_err(diag_str)?;
    exec(&mut env.sess, "COMMIT;").await.map_err(diag_str)?;

    // Explicit transaction 2: stage `> 8` tables in `index_overlay`
    // (`in_txn_li.len() > 8` -> `ihash::HashSet<TableId>` deduplication path).
    exec(&mut env.sess, "BEGIN;").await.map_err(diag_str)?;
    for idx in 0..10_u32 {
      exec(
        &mut env.sess,
        &format!("CREATE INDEX ar71_staged_{idx}_v_idx ON ar71_s.staged_{idx} (v);"),
      )
      .await
      .map_err(diag_str)?;
    }
    exec(
      &mut env.sess,
      "CREATE INDEX ar71_t1_v_idx ON ar71_s.t1 (v);",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "INSERT INTO ar71_s.t1 (id, v) VALUES (7, 70);",
    )
    .await
    .map_err(diag_str)?;
    exec(
      &mut env.sess,
      "INSERT INTO ar71_s.staged_9 (k, v) VALUES (99, 990);",
    )
    .await
    .map_err(diag_str)?;
    exec(&mut env.sess, "COMMIT;").await.map_err(diag_str)?;

    let t0_rows = exec(
      &mut env.sess,
      "SELECT id, v, note FROM ar71_s.t0 ORDER BY id;",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(t0_rows.len(), 2);
    assert_eq!(cell(&t0_rows, 0, 2), "ok");
    assert_eq!(cell(&t0_rows, 1, 2), "hi");

    let s9_rows = exec(&mut env.sess, "SELECT k FROM ar71_s.staged_9;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&s9_rows, 0, 0), "99");

    env.instance.shutdown().await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
