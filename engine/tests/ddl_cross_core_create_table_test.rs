//! Cross-core CREATE TABLE and DROP+CREATE visibility via Database invalidation.

use std::{error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_type::{KeyspaceCodec, KeyspaceId};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockEngine = Rc<EngineCtx<ScopedMemKvStore>>;

fn diag(error: Box<PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

fn core_on(
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
) -> Result<MockEngine, Box<dyn error::Error>> {
  let codec = cluster.codec(&cfg.keyspace).expect("keyspace");
  let id = KeyspaceId::new(codec.id().get().min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, codec.name());
  Ok(Rc::new(EngineCtx::from_backend_with_keyspace(
    cluster.scoped(keyspace.clone()),
    keyspace,
    cfg,
  )?))
}

async fn exec_rows(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, String> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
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

#[test]
fn database_invalidation_reloads_created_and_recreated_tables_on_sibling_core() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let _ = cluster.register_keyspace(&cfg.keyspace)?;
    let core_a = core_on(&cluster, &cfg)?;
    let core_b = core_on(&cluster, &cfg)?;
    let (org, db, role) = core_a
      .seed("anydb", "anydb", "anydb", TimeoutCeiling::default())
      .await?;

    // Both cores warm the database into resident state (`applied_inv_gen.is_some()`).
    let _ = core_a
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&core_a),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&core_b),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_rows(
      &mut sess_a,
      "CREATE TABLE usertable (ycsb_key varchar(255) PRIMARY KEY, field0 text);",
    )
    .await?;
    // Simulate the Database invalidation emitted by `bump_catalog_epoch(org, db, None)`.
    let _ = core_b.apply_invalidation(CatalogInvalidation::database(org.tenant_id, db.db_id.get()));
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    exec_rows(&mut sess_b, "INSERT INTO usertable VALUES ('k1', 'v1');").await?;
    let rows = exec_rows(
      &mut sess_b,
      "SELECT field0 FROM usertable WHERE ycsb_key = 'k1';",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(b"v1".to_vec())]]);

    // DROP + CREATE followed by another Database invalidation must keep sibling inserts working.
    exec_rows(&mut sess_a, "DROP TABLE usertable;").await?;
    exec_rows(
      &mut sess_a,
      "CREATE TABLE usertable (ycsb_key varchar(255) PRIMARY KEY, field0 text);",
    )
    .await?;
    let _ = core_b.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database {
        org_id: OrgId::new(org.tenant_id),
        db_id: db.db_id,
      },
      Tso::new(200),
    ));
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    exec_rows(&mut sess_b, "INSERT INTO usertable VALUES ('k2', 'v2');").await?;
    let rows = exec_rows(
      &mut sess_b,
      "SELECT field0 FROM usertable WHERE ycsb_key = 'k2';",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(b"v2".to_vec())]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
