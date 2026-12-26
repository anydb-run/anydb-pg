//! Regression coverage for `r5c6` in `anydb_pg_engine`:
//! `catalog_store/{txn.rs,matview.rs}` advance the per-database schema version
//! monotonically without prefix scanning or a cluster-global epoch row.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{SYS_SCHEMA_VER, SchemaVer, schema_ver_key, table_prefix_with};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{probe_store::ProbeStore, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn exec(session: &mut EmbedSqlSession<ProbeStore>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|err| diag(err).into())
}

async fn read_version(
  session_engine: &EngineCtx<ProbeStore>,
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
fn pg_catalog_store_advances_schema_version_monotonically_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
    let (org, db, role) = engine
      .seed("r5c6_t", "r5c6_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec(
      &mut session,
      "CREATE TABLE base_t (id int4 PRIMARY KEY);
       ALTER TABLE base_t ADD COLUMN v int4;",
    )
    .await?;
    let version_after_table =
      read_version(&engine, &schema_ver_key(org_id.get(), db_id.get())).await?;
    assert!(version_after_table >= 1);

    exec(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_t AS SELECT id FROM base_t;",
    )
    .await?;
    exec(&mut session, "INSERT INTO base_t (id) VALUES (1), (2);").await?;
    exec(&mut session, "REFRESH MATERIALIZED VIEW mv_t;").await?;
    let version_after_mv =
      read_version(&engine, &schema_ver_key(org_id.get(), db_id.get())).await?;
    assert!(
      version_after_mv > version_after_table,
      "matview refresh swap must advance the database schema version monotonically"
    );

    exec(
      &mut session,
      "CREATE TABLE p_t (id int4, k int4) PARTITION BY RANGE (k);
       CREATE TABLE p_t_1 PARTITION OF p_t FOR VALUES FROM (0) TO (10);
       ALTER TABLE p_t DETACH PARTITION p_t_1;",
    )
    .await?;
    let version_after_detach =
      read_version(&engine, &schema_ver_key(org_id.get(), db_id.get())).await?;
    assert!(
      version_after_detach > version_after_mv,
      "partition detach GC rewrite must advance the database schema version monotonically"
    );
    let ver_prefix = table_prefix_with(SYS_SCHEMA_VER, 0);
    let ver_scan_cnt = metric
      .scan_range_li
      .borrow()
      .iter()
      .filter(|(start, _)| start.starts_with(&ver_prefix))
      .count();
    assert_eq!(ver_scan_cnt, 0);
    Ok(())
  })
}
