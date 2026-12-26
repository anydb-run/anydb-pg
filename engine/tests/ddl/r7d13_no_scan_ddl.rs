//! Regression coverage for `r7d13`: DDL existence checks use O(1) point
//! lookups (`SYS_META_NAME`) with zero full-catalog scans, while still
//! detecting cross-node conflicts before local directory reloads.

use std::{error, fmt::Display, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget};
use anydb_catalog::{is_meta_table, table_id_of};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  probe_store::{ProbeMetric, ProbeStore},
  support::resolve_keyspace,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn scan_tables(metric: &ProbeMetric) -> Vec<Option<i64>> {
  metric
    .scan_start_li
    .borrow()
    .iter()
    .map(|start| table_id_of(start))
    .collect()
}

fn meta_scan_cnt(metric: &ProbeMetric) -> usize {
  metric
    .scan_start_li
    .borrow()
    .iter()
    .filter_map(|start| table_id_of(start))
    .filter(|tid| is_meta_table(*tid))
    .count()
}

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut tag = String::new();
  for item in out {
    if let ExecOutput::Command { cmd_tag } = item {
      tag = cmd_tag.to_string();
    }
  }
  Ok(tag)
}

async fn exec_err<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Box<PgDiag>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(boxed(format!("expected SQL failure for: {sql}"))),
    Err(err) => Ok(err),
  }
}

#[test]
fn ddl_if_exists_if_not_exists_and_cross_node_conflicts_never_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = resolve_keyspace(&cluster, &cfg)?;

    let (store_a, kv_a) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine_a = Rc::new(EngineCtx::from_backend_with_keyspace(
      store_a,
      keyspace.clone(),
      &cfg,
    )?);
    let (org, db, role) = engine_a
      .seed("acme", "db1", "alice", Default::default())
      .await?;
    let auth_a = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine_a), auth_a);

    // Warm up lazy db load and role/ACL directory on Node A and Node B before
    // asserting zero-scan DDL existence checks.
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS warmup_ns").await?;
    // Preload Node B BEFORE Node A creates objects so Node B's local directory
    // does not contain any of the objects Node A is about to create.
    let (store_b, kv_b) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine_b = Rc::new(EngineCtx::from_backend_with_keyspace(
      store_b, keyspace, &cfg,
    )?);
    let auth_b = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine_b), auth_b);
    // Trigger lazy db load + ACL warm-up on Node B before measuring conflict checks.
    exec(&mut sess_b, "CREATE SCHEMA IF NOT EXISTS warmup_b_ns").await?;

    // Node A creates objects of every DDL kind with zero catalog metadata scans.
    kv_a.reset();
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE SCHEMA meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(
      &mut sess_a,
      "CREATE TABLE IF NOT EXISTS items (id int8 PRIMARY KEY, val text)",
    )
    .await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE TABLE meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(
      &mut sess_a,
      "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok', 'bad')",
    )
    .await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE TYPE meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(&mut sess_a, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE SEQUENCE meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(
      &mut sess_a,
      "CREATE VIEW item_v AS SELECT id, val FROM items",
    )
    .await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE VIEW meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(&mut sess_a, "CREATE PUBLICATION item_pub FOR TABLE items").await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE PUBLICATION meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(&mut sess_a, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE EXTENSION meta-scanned {:?}",
      scan_tables(&kv_a)
    );
    exec(
      &mut sess_a,
      "CREATE FUNCTION add_one(x int4) RETURNS int4 AS $$ SELECT x + 1 $$ LANGUAGE SQL",
    )
    .await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "CREATE FUNCTION meta-scanned {:?}",
      scan_tables(&kv_a)
    );

    // Repeated IF NOT EXISTS / DROP IF EXISTS on Node A perform zero scans.
    kv_a.reset();
    exec(&mut sess_a, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    exec(&mut sess_a, "CREATE TABLE IF NOT EXISTS items (id int8)").await?;
    exec(&mut sess_a, "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok')").await?;
    exec(&mut sess_a, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    exec(&mut sess_a, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    exec(&mut sess_a, "DROP TABLE IF EXISTS missing_tbl").await?;
    exec(&mut sess_a, "DROP SCHEMA IF EXISTS missing_ns").await?;
    exec(&mut sess_a, "DROP SEQUENCE IF EXISTS missing_seq").await?;
    exec(&mut sess_a, "DROP VIEW IF EXISTS missing_v").await?;
    exec(&mut sess_a, "DROP EXTENSION IF EXISTS missing_ext").await?;
    exec(&mut sess_a, "DROP POLICY IF EXISTS missing_pol ON items").await?;
    exec(&mut sess_a, "DROP TRIGGER IF EXISTS missing_trg ON items").await?;
    exec(
      &mut sess_a,
      "ALTER TABLE IF EXISTS missing_tbl ADD COLUMN x int4",
    )
    .await?;
    assert_eq!(
      meta_scan_cnt(&kv_a),
      0,
      "IF EXISTS / IF NOT EXISTS DDL must perform zero catalog scans: {:?}",
      scan_tables(&kv_a)
    );

    // Node B (whose in-memory dir predates Node A's commits) checks live storage
    // via O(1) point lookups and detects every conflict with scan_cnt == 0.
    kv_b.reset();
    assert_eq!(
      exec_err(&mut sess_b, "CREATE SCHEMA ns_a").await?.sqlstate,
      "42P06"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE TABLE items (id int8)")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE TYPE mood AS ENUM ('x')")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE SEQUENCE item_seq")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE VIEW item_v AS SELECT 1")
        .await?
        .sqlstate,
      "42P07"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE PUBLICATION item_pub FOR ALL TABLES")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(&mut sess_b, "CREATE EXTENSION pg_trgm")
        .await?
        .sqlstate,
      "42710"
    );
    assert_eq!(
      exec_err(
        &mut sess_b,
        "CREATE FUNCTION add_one(x int4) RETURNS int4 AS $$ SELECT x $$ LANGUAGE SQL",
      )
      .await?
      .sqlstate,
      "42723"
    );
    // Also IF NOT EXISTS on Node B succeeds cleanly with zero scans.
    exec(&mut sess_b, "CREATE SCHEMA IF NOT EXISTS ns_a").await?;
    exec(&mut sess_b, "CREATE TABLE IF NOT EXISTS items (id int8)").await?;
    exec(&mut sess_b, "CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok')").await?;
    exec(&mut sess_b, "CREATE SEQUENCE IF NOT EXISTS item_seq").await?;
    exec(&mut sess_b, "CREATE EXTENSION IF NOT EXISTS pg_trgm").await?;
    assert_eq!(
      meta_scan_cnt(&kv_b),
      0,
      "cross-node conflict and IF NOT EXISTS checks must perform zero meta scans: {:?}",
      scan_tables(&kv_b)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
