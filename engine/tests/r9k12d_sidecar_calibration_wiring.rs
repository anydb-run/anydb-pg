//! Creation-time sidecar calibration markers and background shard calibration.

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
use anydb_store::{
  USAGE_OWNER_PREFIX, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner, usage_owner_prefix,
  usage_sidecar_marker_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type RawRow = (Vec<u8>, Vec<u8>);
type RawDelete = (Vec<u8>, Option<Vec<u8>>);
type TestEngine = (Rc<support::MockEngine>, MockCluster, KeyspaceCodec);

fn engine_and_cluster(
  cfg: &AnyDbConfig,
) -> Result<TestEngine, TestError> {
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

fn marker_present(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> bool {
  cluster
    .get_value(
      &codec.pack_key(&usage_sidecar_marker_key(prefix)),
      cluster.tso_one(),
    )
    .is_some_and(|raw| raw == USAGE_SIDECAR_MARKER_VALUE)
}

fn remove_ownership(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> TestResult {
  let mut pair_li: Vec<RawDelete> =
    scan_raw(cluster, codec, &usage_owner_prefix(prefix))
      .into_iter()
      .map(|(key, _)| (codec.pack_key(&key), None))
      .collect();
  pair_li.push((codec.pack_key(&usage_sidecar_marker_key(prefix)), None));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(pair_li, start_ts, commit_ts, 0);
  Ok(())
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

fn owner_record_cnt(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> usize {
  scan_raw(cluster, codec, &usage_owner_prefix(prefix))
    .into_iter()
    .filter(|(key, value)| {
      let Some(actual) = key.strip_prefix(&[USAGE_OWNER_PREFIX]) else {
        return false;
      };
      actual.starts_with(prefix) && decode_usage_owner(value).is_some()
    })
    .count()
}

#[test]
fn r9k12d_gin_creation_marks_prefix_and_background_shards_are_idempotent() -> TestResult {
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
    assert!(
      marker_present(&cluster, &codec, &prefix),
      "GIN index creation writes the zero-baseline calibration marker"
    );
    let owned = owner_record_cnt(&cluster, &codec, &prefix);
    assert!(owned > 0);
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0,
      "a marked prefix needs no background calibration"
    );

    let _ = engine.take_storage_transition_pending();
    remove_ownership(&cluster, &codec, &prefix)?;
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
    assert!(!marker_present(&cluster, &codec, &prefix));
    let owned = owner_record_cnt(&cluster, &codec, &prefix);
    let sidecar_n = scan_raw(&cluster, &codec, &prefix)
      .into_iter()
      .filter(|(key, _)| anydb_store::is_gin_sidecar_key(&prefix, key))
      .count();
    assert!(
      owned < sidecar_n,
      "only touched sidecar keys are owned before background calibration"
    );

    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      1
    );
    assert!(marker_present(&cluster, &codec, &prefix));
    assert_eq!(
      owner_record_cnt(&cluster, &codec, &prefix),
      sidecar_n,
      "background shards cover every legacy sidecar key"
    );
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0,
      "repeating the background pass after the marker is durable is a no-op"
    );
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn r9k12d_hnsw_creation_marks_prefix_and_background_shards_are_idempotent() -> TestResult {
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
    assert!(
      marker_present(&cluster, &codec, &prefix),
      "HNSW index creation writes the calibration marker"
    );
    let owned = owner_record_cnt(&cluster, &codec, &prefix);
    let sidecar_n = scan_raw(&cluster, &codec, &prefix)
      .into_iter()
      .filter(|(key, _)| {
        key
          .strip_prefix(prefix.as_slice())
          .and_then(|suffix| suffix.first())
          .is_some_and(|tag| matches!(tag, b'a' | b'v' | b'd' | b'q' | b'm' | b's' | b'h' | b'r'))
      })
      .count();
    assert_eq!(owned, sidecar_n);
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0
    );

    remove_ownership(&cluster, &codec, &prefix)?;
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      1
    );
    assert!(marker_present(&cluster, &codec, &prefix));
    assert_eq!(
      owner_record_cnt(&cluster, &codec, &prefix),
      sidecar_n,
      "background shards cover every legacy graph key"
    );
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0
    );
    Ok(())
  }))
}
