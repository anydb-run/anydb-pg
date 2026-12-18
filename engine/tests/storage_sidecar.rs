//! Exact Tier-2 GIN and HNSW sidecar ownership tests.

#[path = "storage_sidecar/reconcile.rs"]
mod reconcile;
mod support;

use std::{collections::BTreeMap, error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, UserId, strinc};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_index::{encode_adjacency, index_prefix};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup, engine::DEFAULT_SCHEMA_ID};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::{
  SqlTxn, SqlTxnCfg, USAGE_OWNER_PREFIX, UsageDelta, UsageHolder, decode_usage_owner,
  is_gin_sidecar_key, usage_owner_key, usage_owner_prefix,
};
use anydb_usage::StorageTransition;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type RawRow = (Vec<u8>, Vec<u8>);
type IndexTarget = (TableMeta, IndexMeta, Vec<u8>);
type EngineParts = (Rc<support::MockEngine>, MockCluster, KeyspaceCodec);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sidecar {
  Gin,
  Hnsw,
}

async fn run_sql(session: &mut EmbedSqlSession<MockTiKvClient>, stmt: &str) -> TestResult {
  session
    .execute_simple(stmt, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn is_sidecar(kind: Sidecar, prefix: &[u8], key: &[u8]) -> bool {
  let Some(suffix) = key.strip_prefix(prefix) else {
    return false;
  };
  let Some(&tag) = suffix.first() else {
    return false;
  };
  match kind {
    Sidecar::Gin => is_gin_sidecar_key(prefix, key),
    Sidecar::Hnsw => matches!(tag, b'a' | b'v' | b'd' | b'q' | b'm' | b's' | b'h' | b'r'),
  }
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

fn assert_owner_records_match(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
  kind: Sidecar,
) -> TestResult {
  let mut physical_byte = 0_u64;
  let mut physical_cnt = 0_u64;
  for (key, value) in scan_raw(cluster, codec, prefix) {
    if !is_sidecar(kind, prefix, &key) {
      continue;
    }
    physical_byte += (key.len() + value.len()) as u64;
    physical_cnt += 1;
  }
  let mut owner_byte = 0_u64;
  let mut owner_cnt = 0_u64;
  for (key, value) in scan_raw(cluster, codec, &usage_owner_prefix(prefix)) {
    let Some(holder) = decode_usage_owner(&value) else {
      return Err("malformed sidecar owner record".into());
    };
    let actual = key
      .strip_prefix(&[USAGE_OWNER_PREFIX])
      .ok_or("malformed sidecar owner key")?;
    if !actual.starts_with(prefix) || !is_sidecar(kind, prefix, actual) {
      continue;
    }
    owner_byte += holder.byte;
    owner_cnt += 1;
  }
  assert_eq!(owner_cnt, physical_cnt, "one owner record per sidecar row");
  assert_eq!(
    owner_byte, physical_byte,
    "owner bytes match persisted rows"
  );
  Ok(())
}

fn owner_holder(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8]) -> Option<UsageHolder> {
  cluster
    .get_value(&codec.pack_key(&usage_owner_key(key)), cluster.tso_one())
    .and_then(|raw| decode_usage_owner(&raw))
}

fn ledger_of(ledger: &mut BTreeMap<Option<u64>, i128>, transition_li: Vec<StorageTransition>) {
  for transition in transition_li {
    if let Some(before) = transition.before {
      *ledger
        .entry(before.owner.user_id.map(UserId::get))
        .or_default() -= i128::from(before.byte);
    }
    if let Some(after) = transition.after {
      *ledger
        .entry(after.owner.user_id.map(UserId::get))
        .or_default() += i128::from(after.byte);
    }
  }
}

fn ledger_of_delta(ledger: &mut BTreeMap<Option<u64>, i128>, delta: &UsageDelta) {
  for object in &delta.object_li {
    if let Some(before) = object.before {
      *ledger.entry(before.owner).or_default() -= i128::from(before.byte);
    }
    if let Some(after) = object.after {
      *ledger.entry(after.owner).or_default() += i128::from(after.byte);
    }
  }
}

fn assert_ledger_matches_owner_records(
  ledger: &BTreeMap<Option<u64>, i128>,
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
) -> TestResult {
  let mut expected: BTreeMap<Option<u64>, i128> = BTreeMap::new();
  for (key, value) in scan_raw(cluster, codec, &usage_owner_prefix(prefix)) {
    let Some(holder) = decode_usage_owner(&value) else {
      return Err("malformed sidecar owner record".into());
    };
    let actual = key
      .strip_prefix(&[USAGE_OWNER_PREFIX])
      .ok_or("malformed sidecar owner key")?;
    if !actual.starts_with(prefix) {
      continue;
    }
    *expected.entry(holder.owner).or_default() += i128::from(holder.byte);
  }
  let actual: BTreeMap<Option<u64>, i128> = ledger
    .iter()
    .filter(|(_, value)| **value != 0)
    .map(|(owner, value)| (*owner, *value))
    .collect();
  assert_eq!(actual, expected, "ledger matches durable sidecar owners");
  Ok(())
}

fn table_and_index(
  engine: &Rc<support::MockEngine>,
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
  let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id)
    .map_err(|err| err.to_string())?;
  Ok((meta, index, prefix))
}

fn view_table_and_index(
  engine: &Rc<support::MockEngine>,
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
  let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id)
    .map_err(|err| err.to_string())?;
  Ok((meta, index, prefix))
}

fn engine_and_cluster(cfg: &AnyDbConfig) -> Result<EngineParts, TestError> {
  let (engine, cluster) = support::engine_parts(cfg).map_err(|err| err.to_string())?;
  let codec = support::resolve_keyspace(&cluster, cfg).map_err(|err| err.to_string())?;
  Ok((Rc::new(engine), cluster, codec))
}

async fn commit_sidecar(
  engine: &support::MockEngine,
  owner: u64,
  prefix: &[u8],
  key: &[u8],
  value: Option<&[u8]>,
) -> Result<UsageDelta, TestError> {
  let cfg = SqlTxnCfg::new()
    .with_budget(TimeoutBudget::empty())
    .with_owner(Some(owner));
  let mut txn = SqlTxn::begin(engine.kv_backend(), cfg)
    .await
    .map_err(|err| err.to_string())?;
  txn.track_sidecar_prefix(prefix);
  match value {
    Some(value) => txn.put(key, value).map_err(|err| err.to_string())?,
    None => txn.delete(key).map_err(|err| err.to_string())?,
  }
  let outcome = txn.commit().await.map_err(|err| err.to_string())?;
  Ok(outcome.usage)
}

#[test]
fn shared_sidecar_row_keeps_first_creator_and_disappears_on_delete() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_shared",
        "sidecar_shared_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE shared_t (id bigint primary key, body text)",
      "CREATE INDEX shared_t_body ON shared_t USING gin (body)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, _, prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "shared_t", "shared_t_body")?;
    let mut key = prefix.clone();
    key.push(0x00);
    key.extend_from_slice(b"shared-term");
    let first_value = b"first";
    let second_value = b"second-longer";
    let first = commit_sidecar(&engine, 101, &prefix, &key, Some(first_value)).await?;
    let mut sidecar_ledger = BTreeMap::new();
    ledger_of_delta(&mut sidecar_ledger, &first);
    assert_eq!(first.object_li.len(), 1);
    let first_after = first.object_li[0].after.ok_or("first after missing")?;
    assert_eq!(first_after.owner, Some(101));
    assert_eq!(first_after.byte, (key.len() + first_value.len()) as u64);
    assert_ledger_matches_owner_records(&sidecar_ledger, &cluster, &codec, &prefix)?;
    let updated = commit_sidecar(&engine, 102, &prefix, &key, Some(second_value)).await?;
    ledger_of_delta(&mut sidecar_ledger, &updated);
    assert_eq!(updated.object_li.len(), 1);
    let before = updated.object_li[0].before.ok_or("update before missing")?;
    let after = updated.object_li[0].after.ok_or("update after missing")?;
    assert_eq!(before.owner, Some(101));
    assert_eq!(after.owner, Some(101), "shared row keeps its first creator");
    assert_eq!(after.byte, (key.len() + second_value.len()) as u64);
    assert_eq!(owner_holder(&cluster, &codec, &key), Some(after));
    assert_ledger_matches_owner_records(&sidecar_ledger, &cluster, &codec, &prefix)?;
    // A rolled-back savepoint never writes an owner record or transition.
    let cfg = SqlTxnCfg::new()
      .with_budget(TimeoutBudget::empty())
      .with_owner(Some(103));
    let mut rolled = SqlTxn::begin(engine.kv_backend(), cfg)
      .await
      .map_err(|err| err.to_string())?;
    rolled.track_sidecar_prefix(&prefix);
    rolled.savepoint("sp").map_err(|err| err.to_string())?;
    rolled.put(&key, b"rolled").map_err(|err| err.to_string())?;
    rolled
      .rollback_to_savepoint("sp")
      .await
      .map_err(|err| err.to_string())?;
    let rolled_out = rolled.commit().await.map_err(|err| err.to_string())?;
    assert!(rolled_out.usage.object_li.is_empty());
    assert_eq!(owner_holder(&cluster, &codec, &key), Some(after));
    assert_ledger_matches_owner_records(&sidecar_ledger, &cluster, &codec, &prefix)?;
    // A retried mutation charges only the committed state once.
    let mut retry = SqlTxn::begin(
      engine.kv_backend(),
      SqlTxnCfg::new()
        .with_budget(TimeoutBudget::empty())
        .with_owner(Some(103)),
    )
    .await
    .map_err(|err| err.to_string())?;
    retry.track_sidecar_prefix(&prefix);
    retry.put(&key, b"retry").map_err(|err| err.to_string())?;
    retry.rollback().await.map_err(|err| err.to_string())?;
    let retried = commit_sidecar(&engine, 103, &prefix, &key, Some(b"retry")).await?;
    ledger_of_delta(&mut sidecar_ledger, &retried);
    assert_eq!(retried.object_li.len(), 1);
    assert_eq!(
      retried.object_li[0]
        .before
        .ok_or("retry before missing")?
        .owner,
      Some(101)
    );
    assert_ledger_matches_owner_records(&sidecar_ledger, &cluster, &codec, &prefix)?;
    let removed = commit_sidecar(&engine, 103, &prefix, &key, None).await?;
    ledger_of_delta(&mut sidecar_ledger, &removed);
    assert_eq!(removed.object_li.len(), 1);
    assert_eq!(
      removed.object_li[0]
        .before
        .ok_or("delete before missing")?
        .owner,
      Some(101)
    );
    assert!(removed.object_li[0].after.is_none());
    assert_eq!(owner_holder(&cluster, &codec, &key), None);
    assert_ledger_matches_owner_records(&sidecar_ledger, &cluster, &codec, &prefix)?;
    Ok(())
  }))
}

#[test]
fn gin_owner_records_match_persisted_sidecar_rows_and_rollback() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin",
        "sidecar_gin_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth_a = auth_lookup(org.clone(), db.clone(), role).identity;
    auth_a.user_id = Some(UserId::new(101));
    let mut auth_b = auth_a.clone();
    auth_b.user_id = Some(UserId::new(102));
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    for stmt in [
      "CREATE TABLE gin_t (id bigint primary key, body text)",
      "CREATE INDEX gin_t_body ON gin_t USING gin (body)",
      "INSERT INTO gin_t VALUES (1, 'alpha beta'), (2, 'alpha gamma')",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(&engine, org.org_id, db.db_id, "gin_t", "gin_t_body")?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    // Both rows share the `alpha` posting rows. Updating the first row leaves
    // the shared owner records intact while changing the non-shared bytes.
    run_sql(
      &mut session_b,
      "UPDATE gin_t SET body = 'beta delta' WHERE id = 1",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    // Removing the second contributor drops the last `alpha` posting rows.
    run_sql(
      &mut session_b,
      "UPDATE gin_t SET body = 'gamma' WHERE id = 2",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    // Savepoint rollback discards its sidecar writes, while the outer commit
    // still owns the inserted row.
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
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    // A full rollback writes no owner record and emits no transition.
    for stmt in [
      "BEGIN",
      "INSERT INTO gin_t VALUES (4, 'rolled back')",
      "ROLLBACK",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    let rollback_trans = engine.take_storage_transition_pending();
    assert!(rollback_trans.is_empty(), "rollback emits no transitions");
    // Retrying the rolled-back statement commits exactly one new owner state.
    run_sql(
      &mut session_b,
      "INSERT INTO gin_t VALUES (4, 'alpha retried')",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "DELETE FROM gin_t WHERE id >= 1").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "DROP TABLE gin_t").await?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(
      ledger.values().all(|value| *value == 0),
      "dropping the table closes every object: {ledger:?}"
    );
    Ok(())
  }))
}

#[test]
fn gin_backfill_and_rebuild_charge_sidecar_rows_without_double_count() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin_bf",
        "sidecar_gin_bf_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE gin_bf (id bigint primary key, body text)",
      "INSERT INTO gin_bf VALUES (1, 'alpha beta'), (2, 'beta gamma')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "CREATE INDEX gin_bf_body ON gin_bf USING gin (body)",
    )
    .await?;
    let (_, _, first_prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "gin_bf", "gin_bf_body")?;
    assert_owner_records_match(&cluster, &codec, &first_prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "DROP INDEX gin_bf_body").await?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&first_prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "CREATE INDEX gin_bf_body ON gin_bf USING gin (body)",
    )
    .await?;
    let (_, _, rebuilt_prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "gin_bf", "gin_bf_body")?;
    assert_owner_records_match(&cluster, &codec, &rebuilt_prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "DROP TABLE gin_bf").await?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&rebuilt_prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(
      ledger.values().all(|value| *value == 0),
      "index rebuild and drop close every object: {ledger:?}"
    );
    Ok(())
  }))
}

#[test]
fn gin_matview_refresh_repopulates_sidecar_ownership() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_gin_mv",
        "sidecar_gin_mv_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE TABLE gin_mv_src (id bigint primary key, body text)",
      "INSERT INTO gin_mv_src VALUES (1, 'alpha beta'), (2, 'gamma delta')",
      "CREATE MATERIALIZED VIEW gin_mv AS SELECT id, body FROM gin_mv_src",
      "CREATE INDEX gin_mv_body ON gin_mv USING gin (body)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    let (_, _, first_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "gin_mv", "gin_mv_body")?;
    assert_owner_records_match(&cluster, &codec, &first_prefix, Sidecar::Gin)?;
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW gin_mv").await?;
    let (_, _, refreshed_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "gin_mv", "gin_mv_body")?;
    assert_ne!(
      refreshed_prefix, first_prefix,
      "refresh swaps the physical table"
    );
    assert!(
      scan_raw(&cluster, &codec, &usage_owner_prefix(&first_prefix)).is_empty(),
      "refresh closes the old sidecar owners"
    );
    assert_owner_records_match(&cluster, &codec, &refreshed_prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW gin_mv WITH NO DATA",
    )
    .await?;
    let (_, _, emptied_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "gin_mv", "gin_mv_body")?;
    assert!(
      scan_raw(&cluster, &codec, &usage_owner_prefix(&emptied_prefix)).is_empty(),
      "with-no-data refresh closes the sidecar owners"
    );
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW gin_mv").await?;
    let (_, _, repopulated_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "gin_mv", "gin_mv_body")?;
    assert_owner_records_match(&cluster, &codec, &repopulated_prefix, Sidecar::Gin)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    for stmt in ["DROP MATERIALIZED VIEW gin_mv", "DROP TABLE gin_mv_src"] {
      run_sql(&mut session, stmt).await?;
    }
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(
      ledger.values().all(|value| *value == 0),
      "matview refresh and drop close every object: {ledger:?}"
    );
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_owner_records_match_graph_mutations_and_disappear_on_drop() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_hnsw",
        "sidecar_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth_a = auth_lookup(org.clone(), db.clone(), role).identity;
    auth_a.user_id = Some(UserId::new(101));
    let mut auth_b = auth_a.clone();
    auth_b.user_id = Some(UserId::new(102));
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE hnsw_t (id int primary key, emb vector(3))",
      "CREATE INDEX hnsw_t_emb ON hnsw_t USING hnsw (emb vector_l2_ops)",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(&engine, org.org_id, db.db_id, "hnsw_t", "hnsw_t_emb")?;
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_a, "INSERT INTO hnsw_t VALUES (1, '[1,0,0]')").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session_b,
      "UPDATE hnsw_t SET emb = '[0,1,0]' WHERE id = 1",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "INSERT INTO hnsw_t VALUES (2, '[0,0,1]')").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "DELETE FROM hnsw_t WHERE id = 1").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "INSERT INTO hnsw_t VALUES (3, '[1,1,0]')").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    // A failed autocommit statement rolls back before the graph flush and
    // emits no sidecar transition.
    assert!(
      run_sql(&mut session_a, "INSERT INTO hnsw_t VALUES (3, '[0,0,1]')")
        .await
        .is_err()
    );
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    assert!(engine.take_storage_transition_pending().is_empty());
    // Retrying the failed statement with a fresh key commits one graph state.
    run_sql(
      &mut session_b,
      "INSERT INTO hnsw_t VALUES (4, '[0.5,0.5,0.5]')",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session_b,
      "UPDATE hnsw_t SET emb = '[0.25,0.75,0]' WHERE id = 4",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "DROP TABLE hnsw_t").await?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(
      ledger.values().all(|value| *value == 0),
      "dropping the table closes every graph object: {ledger:?}"
    );
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_backfill_rebuild_and_matview_refresh_keep_sidecar_ownership() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_hnsw_bf",
        "sidecar_hnsw_bf_db",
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
      "CREATE TABLE hnsw_bf (id int primary key, emb vector(3))",
      "INSERT INTO hnsw_bf VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "CREATE INDEX hnsw_bf_emb ON hnsw_bf USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    let (_, _, first_prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "hnsw_bf", "hnsw_bf_emb")?;
    assert_owner_records_match(&cluster, &codec, &first_prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "DROP INDEX hnsw_bf_emb").await?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&first_prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "CREATE INDEX hnsw_bf_emb ON hnsw_bf USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    let (_, _, rebuilt_prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "hnsw_bf", "hnsw_bf_emb")?;
    assert_owner_records_match(&cluster, &codec, &rebuilt_prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    for stmt in [
      "CREATE MATERIALIZED VIEW hnsw_mv AS SELECT id, emb FROM hnsw_bf",
      "CREATE INDEX hnsw_mv_emb ON hnsw_mv USING hnsw (emb vector_l2_ops)",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, _, first_view_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "hnsw_mv", "hnsw_mv_emb")?;
    assert_owner_records_match(&cluster, &codec, &first_view_prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW hnsw_mv").await?;
    let (_, _, refreshed_view_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "hnsw_mv", "hnsw_mv_emb")?;
    assert_ne!(refreshed_view_prefix, first_view_prefix);
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&first_view_prefix)).is_empty());
    assert_owner_records_match(&cluster, &codec, &refreshed_view_prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW hnsw_mv WITH NO DATA",
    )
    .await?;
    let (_, _, emptied_view_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "hnsw_mv", "hnsw_mv_emb")?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&emptied_view_prefix)).is_empty());
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session, "REFRESH MATERIALIZED VIEW hnsw_mv").await?;
    let (_, _, repopulated_view_prefix) =
      view_table_and_index(&engine, org.org_id, db.db_id, "hnsw_mv", "hnsw_mv_emb")?;
    assert_owner_records_match(&cluster, &codec, &repopulated_view_prefix, Sidecar::Hnsw)?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    for stmt in ["DROP MATERIALIZED VIEW hnsw_mv", "DROP TABLE hnsw_bf"] {
      run_sql(&mut session, stmt).await?;
    }
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(
      ledger.values().all(|value| *value == 0),
      "hnsw rebuild, refresh and drop close every object: {ledger:?}"
    );
    Ok(())
  }))
}
