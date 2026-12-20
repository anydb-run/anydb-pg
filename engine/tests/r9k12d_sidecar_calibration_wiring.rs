//! Zero `b'u'` owner/marker keys on GIN and HNSW creation and updates.

mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, UserId, strinc};
use anydb_catalog::TableMeta;
use anydb_index::index_prefix;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type RawRow = (Vec<u8>, Vec<u8>);
type TestEngine = (Rc<support::MockEngine>, MockCluster, KeyspaceCodec);

fn engine_and_cluster(cfg: &AnyDbConfig) -> Result<TestEngine, TestError> {
  let (engine, cluster) = support::engine_parts(cfg).map_err(|err| err.to_string())?;
  let codec = support::resolve_keyspace(&cluster, cfg).map_err(|err| err.to_string())?;
  Ok((Rc::new(engine), cluster, codec))
}

async fn run_sql(session: &mut EmbedSqlSession<MockTiKvClient>, stmt: &str) -> TestResult {
  session
    .execute_simple(stmt, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn scan_raw(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> Vec<RawRow> {
  let Some(end) = strinc(prefix) else {
    return Vec::new();
  };
  let packed = codec.pack_range(prefix, &end);
  cluster
    .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100_000)
    .into_iter()
    .filter_map(|(key, value)| {
      codec
        .strip_key(&key)
        .ok()
        .map(|logical| (logical.to_vec(), value))
    })
    .collect()
}

fn assert_no_owner_keys(cluster: &MockCluster, codec: &KeyspaceCodec) {
  assert!(
    scan_raw(cluster, codec, b"u").is_empty(),
    "zero b'u' owner or marker keys may be persisted"
  );
}

fn index_target(
  engine: &support::MockEngine,
  org_id: OrgId,
  db_id: DatabaseId,
  table_name: &str,
  index_name: &str,
) -> Result<(TableMeta, Vec<u8>), TestError> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table_name)
    .ok_or("table not resident")?
    .meta
    .clone();
  let index = meta
    .index_li
    .iter()
    .find(|index| index.name.as_str() == index_name)
    .ok_or("index not resident")?;
  let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id)
    .map_err(|err| err.to_string())?;
  Ok((meta, prefix))
}

#[test]
fn r9k12d_gin_creation_and_update_emit_zero_owner_keys_and_no_prefix_scan() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "r9k12d_gin",
        "r9k12d_gin_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE r9k12d_gin_t (id int primary key, body text)",
      "CREATE INDEX r9k12d_gin_body ON r9k12d_gin_t USING gin (body)",
      "INSERT INTO r9k12d_gin_t VALUES (1, 'alpha beta'), (2, 'beta gamma')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, prefix) = index_target(
      &engine,
      org.org_id,
      db.db_id,
      "r9k12d_gin_t",
      "r9k12d_gin_body",
    )?;
    assert_no_owner_keys(&cluster, &codec);
    assert!(!scan_raw(&cluster, &codec, &prefix).is_empty());
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0
    );

    let scan_before = cluster.scan_call_cnt();
    run_sql(
      &mut session,
      "UPDATE r9k12d_gin_t SET body = 'alpha beta delta' WHERE id = 1",
    )
    .await?;
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      2,
      "the only scans are the durable table-lock holder lookups, never the sidecar prefix"
    );
    assert_no_owner_keys(&cluster, &codec);
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn r9k12d_hnsw_creation_writes_zero_owner_keys() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "r9k12d_hnsw",
        "r9k12d_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE r9k12d_hnsw_t (id int primary key, emb vector(3))",
      "CREATE INDEX r9k12d_hnsw_emb ON r9k12d_hnsw_t USING hnsw (emb vector_l2_ops)",
      "INSERT INTO r9k12d_hnsw_t VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, prefix) = index_target(
      &engine,
      org.org_id,
      db.db_id,
      "r9k12d_hnsw_t",
      "r9k12d_hnsw_emb",
    )?;
    assert_no_owner_keys(&cluster, &codec);
    assert!(!scan_raw(&cluster, &codec, &prefix).is_empty());
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0
    );
    Ok(())
  }))
}
