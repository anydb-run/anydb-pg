//! Regression coverage for `r5c6` in `anydb_pg_engine`:
//! `catalog_store/{txn.rs,matview.rs}` advance the cluster epoch monotonically
//! without prefix scanning and fail explicitly when `SYS_SCHEMA_VER` already has
//! a per-database row while `schema_epoch_key()` is missing.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{SchemaVer, schema_epoch_key, schema_ver_key};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec(session: &mut EmbedSqlSession<MockTiKvClient>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|err| diag(err).into())
}

async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(String::from("expected SQL statement to fail")),
    Err(err) => Ok(diag(err)),
  }
}

async fn read_epoch(
  session_engine: &anydb_pg_engine::EngineCtx<MockTiKvClient>,
  key: &[u8],
) -> Result<u64, Box<dyn error::Error>> {
  let raw = session_engine
    .probe()
    .kv
    .get_raw(key, TimeoutBudget::empty())
    .await?
    .ok_or("missing schema version row")?;
  Ok(SchemaVer::decode(&raw)?.version)
}

#[test]
fn pg_catalog_store_advances_epoch_monotonically_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let cluster = engine.sim_cluster().ok_or("missing mock cluster")?;
    let (org, db, role) = engine
      .seed("r5c6_t", "r5c6_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);

    exec(
      &mut session,
      "CREATE TABLE base_t (id int4 PRIMARY KEY);
       ALTER TABLE base_t ADD COLUMN v int4;",
    )
    .await?;
    let epoch_after_table = read_epoch(&engine, &schema_epoch_key()).await?;
    assert!(epoch_after_table >= 1);
    assert_eq!(
      read_epoch(&engine, &schema_ver_key(org_id.get(), db_id.get())).await?,
      epoch_after_table
    );

    exec(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_t AS SELECT id FROM base_t;",
    )
    .await?;
    exec(&mut session, "INSERT INTO base_t (id) VALUES (1), (2);").await?;
    exec(&mut session, "REFRESH MATERIALIZED VIEW mv_t;").await?;
    let epoch_after_mv = read_epoch(&engine, &schema_epoch_key()).await?;
    assert!(
      epoch_after_mv > epoch_after_table,
      "matview refresh swap must advance cluster epoch monotonically"
    );

    exec(
      &mut session,
      "CREATE TABLE p_t (id int4, k int4) PARTITION BY RANGE (k);
       CREATE TABLE p_t_1 PARTITION OF p_t FOR VALUES FROM (0) TO (10);
       ALTER TABLE p_t DETACH PARTITION p_t_1;",
    )
    .await?;
    let epoch_after_detach = read_epoch(&engine, &schema_epoch_key()).await?;
    assert!(
      epoch_after_detach > epoch_after_mv,
      "partition detach GC rewrite must advance cluster epoch monotonically"
    );
    assert_eq!(cluster.internal_ddl_scan_cnt(), 0);
    Ok(())
  })
}

#[test]
fn pg_catalog_store_rejects_missing_global_epoch_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let cluster = engine.sim_cluster().ok_or("missing mock cluster")?;
    let (org, db, role) = engine
      .seed(
        "r5c6_err",
        "r5c6_err_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.org_id;
    let db_id = db.db_id;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);

    exec(
      &mut session,
      "CREATE TABLE base_t (id int4 PRIMARY KEY);
       CREATE MATERIALIZED VIEW mv_t AS SELECT id FROM base_t;
       CREATE TABLE p_t (id int4, k int4) PARTITION BY RANGE (k);
       CREATE TABLE p_t_1 PARTITION OF p_t FOR VALUES FROM (0) TO (10);",
    )
    .await?;
    assert!(
      engine
        .probe()
        .kv
        .get_raw(
          &schema_ver_key(org_id.get(), db_id.get()),
          TimeoutBudget::empty()
        )
        .await?
        .is_some()
    );

    // Delete only the global epoch row while leaving the per-database version
    // row intact to simulate legacy metadata missing the global epoch.
    engine
      .probe()
      .kv
      .delete_raw_li(&[schema_epoch_key()], TimeoutBudget::empty())
      .await?;
    let internal_scan_before = cluster.internal_ddl_scan_cnt();

    let mv_err = exec_err(&mut session, "REFRESH MATERIALIZED VIEW mv_t;").await?;
    assert!(
      mv_err.contains("cluster schema epoch row is missing"),
      "matview swap must surface missing epoch error, got: {mv_err}"
    );
    let part_err = exec_err(&mut session, "ALTER TABLE p_t DETACH PARTITION p_t_1;").await?;
    assert!(
      part_err.contains("cluster schema epoch row is missing"),
      "partition detach must surface missing epoch error, got: {part_err}"
    );
    let ddl_err = exec_err(&mut session, "ALTER TABLE base_t ADD COLUMN v int4;").await?;
    assert!(
      ddl_err.contains("cluster schema epoch row is missing"),
      "DDL executor must surface missing epoch error, got: {ddl_err}"
    );
    assert_eq!(cluster.internal_ddl_scan_cnt(), internal_scan_before);
    Ok(())
  })
}
