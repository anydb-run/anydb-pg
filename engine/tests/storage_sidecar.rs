//! Database-level Tier-2 GIN and HNSW sidecar byte accounting without `b'u'` keys.

use anydb_spi_type::PrincipalId;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "storage_sidecar/reconcile.rs"]
mod reconcile;
mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_index::index_prefix;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore};
#[cfg(feature = "pgvector")]
use anydb_store::row_prefix;
use anydb_store::{SqlTxn, SqlTxnCfg, sidecar_object_byte};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ordkey::prefix_end;
use probe_store::{ProbeMetric, ProbeStore};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type RawRow = (Vec<u8>, Vec<u8>);
type IndexTarget = (TableMeta, IndexMeta, Vec<u8>);
type SidecarEngine = EngineCtx<ProbeStore>;
type EngineParts = (Rc<SidecarEngine>, Rc<ProbeMetric>);

async fn run_sql(session: &mut EmbedSqlSession<ProbeStore>, stmt: &str) -> TestResult {
  session
    .execute_simple(stmt, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn scan_raw(engine: &SidecarEngine, prefix: &[u8]) -> Vec<RawRow> {
  let Some(end) = prefix_end(prefix) else {
    return Vec::new();
  };
  engine
    .kv_backend()
    .inner
    .scan(&SpiKeyRange::forward(prefix, end, 100_000), None, None)
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|pair| (pair.key, pair.val))
    .collect()
}

async fn assert_no_owner_keys(engine: &SidecarEngine) {
  assert!(
    scan_raw(engine, b"u").await.is_empty(),
    "zero b'u' owner or marker keys may be persisted"
  );
}

fn storage_balance(engine: &SidecarEngine, org_id: OrgId, db_id: DatabaseId) -> i128 {
  i128::from(engine.committed_usage(org_id, db_id).storage_byte_delta)
}

fn apply_delta(balance: &mut i128, delta: &RawUsageDelta) {
  *balance = balance.saturating_add(i128::from(delta.storage_byte_delta));
}

fn table_and_index(
  engine: &Rc<SidecarEngine>,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  table_name: &str,
  index_name: &str,
) -> Result<IndexTarget, TestError> {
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
    .cloned()
    .ok_or("index not resident")?;
  let prefix = index_prefix(meta.phys_table_id, index.index_id).map_err(|err| err.to_string())?;
  Ok((meta, index, prefix))
}

fn view_table_and_index(
  engine: &Rc<SidecarEngine>,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  view_name: &str,
  index_name: &str,
) -> Result<IndexTarget, TestError> {
  let (meta, index) = {
    let dir = engine.probe().dir.borrow();
    let view = dir
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, view_name)
      .ok_or("view not resident")?;
    let backing_id = view.backing_table.ok_or("view has no backing table")?;
    let meta = dir
      .table_by_id(org_id, db_id, backing_id)
      .ok_or("view backing table not resident")?
      .meta
      .clone();
    let index = meta
      .index_li
      .iter()
      .find(|index| index.name.as_str() == index_name)
      .cloned()
      .ok_or("index not resident")?;
    (meta, index)
  };
  let prefix = index_prefix(meta.phys_table_id, index.index_id).map_err(|err| err.to_string())?;
  Ok((meta, index, prefix))
}

fn engine_and_cluster(cfg: &AnyDbConfig) -> Result<EngineParts, TestError> {
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, cfg).map_err(|err| err.to_string())?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine =
    EngineCtx::from_backend_with_keyspace(store, codec, cfg).map_err(|err| err.to_string())?;
  Ok((Rc::new(engine), metric))
}

#[cfg(feature = "pgvector")]
async fn prefix_byte(engine: &SidecarEngine, prefix: &[u8]) -> u64 {
  scan_raw(engine, prefix)
    .await
    .iter()
    .map(|(key, value)| sidecar_object_byte(key, value))
    .sum()
}

#[cfg(feature = "pgvector")]
async fn table_physical_byte(
  engine: &Rc<SidecarEngine>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_name: &str,
) -> Result<u64, TestError> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table_name)
    .ok_or("table not resident")?
    .meta
    .clone();
  let mut total = prefix_byte(engine, &row_prefix(meta.phys_table_id)).await;
  for index in &meta.index_li {
    let prefix = index_prefix(meta.phys_table_id, index.index_id).map_err(|err| err.to_string())?;
    total = total.saturating_add(prefix_byte(engine, &prefix).await);
  }
  Ok(total)
}

#[cfg(feature = "pgvector")]
async fn assert_physical_closed(
  engine: &Rc<SidecarEngine>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_name: &str,
) -> TestResult {
  let expected = table_physical_byte(engine, org_id, db_id, table_name).await?;
  let balance = storage_balance(engine, org_id, db_id);
  assert_eq!(
    balance,
    i128::from(expected),
    "DbSummary data_byte must equal table and index key+value bytes"
  );
  assert!(balance >= 0, "HNSW sidecar balance must never go negative");
  Ok(())
}

async fn commit_sidecar(
  engine: &SidecarEngine,
  owner: u64,
  _prefix: &[u8],
  key: &[u8],
  value: Option<&[u8]>,
) -> Result<RawUsageDelta, TestError> {
  let cfg = SqlTxnCfg::new()
    .with_budget(TimeoutBudget::empty())
    .with_owner(Some(owner));
  let mut txn = SqlTxn::begin(engine.kv_backend(), cfg)
    .await
    .map_err(|err| err.to_string())?;
  let before = txn.get(key).await.map_err(|err| err.to_string())?;
  txn.record_sidecar_object(key, before.as_deref(), value);
  match value {
    Some(value) => txn.put(key, value).map_err(|err| err.to_string())?,
    None => txn.delete(key).map_err(|err| err.to_string())?,
  }
  let outcome = txn.commit().await.map_err(|err| err.to_string())?;
  Ok(outcome.usage)
}

#[test]
fn shared_sidecar_row_tracks_db_delta_and_closes_on_delete() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_shared",
        "sidecar_shared_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth.principal_id = PrincipalId::new(101).expect("principal");
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE shared_t (id bigint primary key, body text)",
      "CREATE INDEX shared_t_body ON shared_t USING gin (body)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "shared_t",
      "shared_t_body",
    )?;
    let mut key = prefix.clone();
    key.push(0x00);
    key.extend_from_slice(b"shared-term");
    let first_value = b"first";
    let second_value = b"second-longer";
    let mut balance = 0_i128;

    let first = commit_sidecar(&engine, 101, &prefix, &key, Some(first_value)).await?;
    apply_delta(&mut balance, &first);
    assert_eq!(balance, i128::from(sidecar_object_byte(&key, first_value)));

    let updated = commit_sidecar(&engine, 102, &prefix, &key, Some(second_value)).await?;
    apply_delta(&mut balance, &updated);
    assert_eq!(balance, i128::from(sidecar_object_byte(&key, second_value)));

    // Rolled-back savepoint and full rollback leave the database ledger untouched.
    let mut rolled = SqlTxn::begin(
      engine.kv_backend(),
      SqlTxnCfg::new()
        .with_budget(TimeoutBudget::empty())
        .with_owner(Some(103)),
    )
    .await
    .map_err(|err| err.to_string())?;
    let before_rolled = rolled.get(&key).await.map_err(|err| err.to_string())?;
    rolled.savepoint("sp").map_err(|err| err.to_string())?;
    rolled.record_sidecar_object(&key, before_rolled.as_deref(), Some(b"rolled"));
    rolled.put(&key, b"rolled").map_err(|err| err.to_string())?;
    rolled
      .rollback_to_savepoint("sp")
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      rolled
        .commit()
        .await
        .map_err(|err| err.to_string())?
        .usage
        .is_zero()
    );

    let removed = commit_sidecar(&engine, 103, &prefix, &key, None).await?;
    apply_delta(&mut balance, &removed);
    assert_eq!(balance, 0);
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[test]
fn gin_sidecar_delta_matches_persisted_rows_and_closes_on_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin",
        "sidecar_gin_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth_a = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth_a.principal_id = PrincipalId::new(101).expect("principal");
    let mut auth_b = auth_a.clone();
    auth_b.principal_id = PrincipalId::new(102).expect("principal");
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    for stmt in [
      "CREATE TABLE gin_t (id bigint primary key, body text)",
      "CREATE INDEX gin_t_body ON gin_t USING gin (body)",
      "INSERT INTO gin_t VALUES (1, 'alpha beta'), (2, 'alpha gamma')",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    run_sql(
      &mut session_b,
      "UPDATE gin_t SET body = 'beta delta' WHERE id = 1",
    )
    .await?;
    run_sql(
      &mut session_b,
      "UPDATE gin_t SET body = 'gamma' WHERE id = 2",
    )
    .await?;
    for stmt in [
      "BEGIN",
      "INSERT INTO gin_t VALUES (3, 'alpha shared')",
      "SAVEPOINT sp",
      "DELETE FROM gin_t WHERE id = 1",
      "ROLLBACK TO SAVEPOINT sp",
      "COMMIT",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let before_rollback = storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id);
    for stmt in [
      "BEGIN",
      "INSERT INTO gin_t VALUES (4, 'rolled back')",
      "ROLLBACK",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      before_rollback
    );
    run_sql(
      &mut session_b,
      "INSERT INTO gin_t VALUES (4, 'alpha retried')",
    )
    .await?;
    run_sql(&mut session_b, "DELETE FROM gin_t WHERE id >= 1").await?;
    run_sql(&mut session_b, "DROP TABLE gin_t").await?;
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0,
      "dropping the table closes db balance to zero"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[test]
fn gin_backfill_and_rebuild_balance_to_zero_on_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin_bf",
        "sidecar_gin_bf_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth.principal_id = PrincipalId::new(101).expect("principal");
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE gin_bf (id bigint primary key, body text)",
      "INSERT INTO gin_bf VALUES (1, 'alpha beta'), (2, 'beta gamma')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    run_sql(
      &mut session,
      "CREATE INDEX gin_bf_body ON gin_bf USING gin (body)",
    )
    .await?;
    run_sql(&mut session, "DROP INDEX gin_bf_body").await?;
    run_sql(
      &mut session,
      "CREATE INDEX gin_bf_body ON gin_bf USING gin (body)",
    )
    .await?;
    run_sql(&mut session, "DROP TABLE gin_bf").await?;
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0,
      "index rebuild and drop close db balance to zero"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[test]
fn gin_matview_refresh_balances_to_zero_on_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin_mv",
        "sidecar_gin_mv_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth.principal_id = PrincipalId::new(101).expect("principal");
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE gin_mv_src (id bigint primary key, body text)",
      "INSERT INTO gin_mv_src VALUES (1, 'alpha beta'), (2, 'gamma delta')",
      "CREATE MATERIALIZED VIEW gin_mv AS SELECT id, body FROM gin_mv_src",
      "CREATE INDEX gin_mv_body ON gin_mv USING gin (body)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, _, first_prefix) = view_table_and_index(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "gin_mv",
      "gin_mv_body",
    )?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW gin_mv").await?;
    let (_, _, refreshed_prefix) = view_table_and_index(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "gin_mv",
      "gin_mv_body",
    )?;
    assert_ne!(refreshed_prefix, first_prefix);
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW gin_mv WITH NO DATA",
    )
    .await?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW gin_mv").await?;
    for stmt in ["DROP MATERIALIZED VIEW gin_mv", "DROP TABLE gin_mv_src"] {
      run_sql(&mut session, stmt).await?;
    }
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0,
      "matview refresh and drop close db balance to zero"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_mutations_balance_to_zero_on_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_hnsw",
        "sidecar_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth_a = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth_a.principal_id = anydb_spi_type::PrincipalId::new(101).expect("principal");
    let mut auth_b = auth_a.clone();
    auth_b.principal_id = anydb_spi_type::PrincipalId::new(102).expect("principal");
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE hnsw_t (id int primary key, emb vector(3))",
      "CREATE INDEX hnsw_t_emb ON hnsw_t USING hnsw (emb vector_l2_ops)",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    run_sql(&mut session_a, "INSERT INTO hnsw_t VALUES (1, '[1,0,0]')").await?;
    run_sql(
      &mut session_b,
      "UPDATE hnsw_t SET emb = '[0,1,0]' WHERE id = 1",
    )
    .await?;
    run_sql(&mut session_b, "INSERT INTO hnsw_t VALUES (2, '[0,0,1]')").await?;
    run_sql(&mut session_b, "DELETE FROM hnsw_t WHERE id = 1").await?;
    run_sql(&mut session_b, "INSERT INTO hnsw_t VALUES (3, '[1,1,0]')").await?;
    let before_duplicate = storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id);
    assert!(
      run_sql(&mut session_a, "INSERT INTO hnsw_t VALUES (3, '[0,0,1]')")
        .await
        .is_err()
    );
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      before_duplicate
    );
    run_sql(&mut session_b, "DROP TABLE hnsw_t").await?;
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0,
      "dropping the table closes hnsw db balance to zero"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_backfill_rebuild_and_matview_refresh_balance_to_zero() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_hnsw_bf",
        "sidecar_hnsw_bf_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth.principal_id = anydb_spi_type::PrincipalId::new(101).expect("principal");
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE hnsw_bf (id int primary key, emb vector(3))",
      "INSERT INTO hnsw_bf VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    run_sql(
      &mut session,
      "CREATE INDEX hnsw_bf_emb ON hnsw_bf USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run_sql(&mut session, "DROP INDEX hnsw_bf_emb").await?;
    run_sql(
      &mut session,
      "CREATE INDEX hnsw_bf_emb ON hnsw_bf USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    for stmt in [
      "CREATE MATERIALIZED VIEW hnsw_mv AS SELECT id, emb FROM hnsw_bf",
      "CREATE INDEX hnsw_mv_emb ON hnsw_mv USING hnsw (emb vector_l2_ops)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW hnsw_mv").await?;
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW hnsw_mv WITH NO DATA",
    )
    .await?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW hnsw_mv").await?;
    for stmt in ["DROP MATERIALIZED VIEW hnsw_mv", "DROP TABLE hnsw_bf"] {
      run_sql(&mut session, stmt).await?;
    }
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0,
      "hnsw rebuild, refresh and drop close to zero"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_graph_rows_close_data_byte_across_dml_truncate_and_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "hnsw_ledger",
        "hnsw_ledger_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    auth.principal_id = anydb_spi_type::PrincipalId::new(101).expect("principal");
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE hnsw_ledger (id bigint primary key, emb vector(3))",
      "CREATE INDEX hnsw_ledger_emb ON hnsw_ledger USING hnsw (emb vector_l2_ops)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    run_sql(
      &mut session,
      "INSERT INTO hnsw_ledger VALUES (1, '[1,0,0]')",
    )
    .await?;
    let (_, _, prefix) = table_and_index(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "hnsw_ledger",
      "hnsw_ledger_emb",
    )?;
    let index_byte: u64 = prefix_byte(&engine, &prefix).await;
    assert!(
      index_byte > 0,
      "HNSW graph rows must be persisted after flush"
    );
    assert_physical_closed(&engine, OrgId::new(org.tenant_id), db.db_id, "hnsw_ledger").await?;
    run_sql(
      &mut session,
      "UPDATE hnsw_ledger SET emb = '[0,1,0]' WHERE id = 1",
    )
    .await?;
    assert_physical_closed(&engine, OrgId::new(org.tenant_id), db.db_id, "hnsw_ledger").await?;
    run_sql(
      &mut session,
      "INSERT INTO hnsw_ledger VALUES (2, '[0,0,1]')",
    )
    .await?;
    run_sql(&mut session, "DELETE FROM hnsw_ledger WHERE id = 2").await?;
    assert_physical_closed(&engine, OrgId::new(org.tenant_id), db.db_id, "hnsw_ledger").await?;
    run_sql(&mut session, "TRUNCATE hnsw_ledger").await?;
    assert_physical_closed(&engine, OrgId::new(org.tenant_id), db.db_id, "hnsw_ledger").await?;
    run_sql(
      &mut session,
      "INSERT INTO hnsw_ledger VALUES (3, '[1,1,0]')",
    )
    .await?;
    assert_physical_closed(&engine, OrgId::new(org.tenant_id), db.db_id, "hnsw_ledger").await?;
    run_sql(&mut session, "DROP TABLE hnsw_ledger").await?;
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}
