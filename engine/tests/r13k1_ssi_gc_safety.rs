//! SSI epoch GC safety proof, reader boundary and failure paths.

mod support;

use std::{error, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, GcLease, MeshLockWake, NodeLease, node_lease_key};
use anydb_ddl::GcQueue;
use anydb_index::Handle;
use anydb_kv::{GcLeaseStamp, GetReq, KvClient, ReadMode};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use anydb_store::{SqlTxn, SqlTxnCfg, row_prefix, ssi_write_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

use support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate).into())
}

async fn raw_get(
  client: &MockTiKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

async fn raw_put(
  client: &MockTiKvClient,
  key: &[u8],
  value: &[u8],
) -> TestResult {
  let catalog = Catalog::new(client.clone())?;
  catalog
    .put_raw(key, value, TimeoutBudget::empty())
    .await?;
  Ok(())
}

struct Fixture {
  engine: Rc<support::MockEngine>,
  cluster: anydb_kv_mock::MockCluster,
  codec: anydb_kv::KeyspaceCodec,
  org: anydb_org::OrgMeta,
  db: anydb_catalog::DatabaseMeta,
  role: anydb_org::OrgRole,
}

async fn fixture(node_id: u32, cfg: AnyDbConfig) -> Result<Fixture, Box<dyn error::Error>> {
  let cluster = anydb_kv_mock::MockCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg)?;
  let backend = MockTiKvClient::new(cluster.clone(), codec.clone());
  let engine = Rc::new(support::MockEngine::from_backend_with_wake(
    backend,
    &cfg,
    node_id,
    Rc::new(MeshLockWake::new()?),
  )?);
  let (org, db, role) = engine
    .seed("ssi_gc_proof", "ssi_gc_proof_db", "admin", TimeoutCeiling::default())
    .await?;
  let mut session = EmbedSqlSession::new(
    Rc::clone(&engine),
    auth_lookup(org.clone(), db.clone(), role.clone()).identity,
  );
  exec(
    &mut session,
    "CREATE TABLE ssi_proof_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  Ok(Fixture {
    engine,
    cluster,
    codec,
    org,
    db,
    role,
  })
}

async fn run_ssi_gc(
  cluster: &anydb_kv_mock::MockCluster,
  codec: &anydb_kv::KeyspaceCodec,
  phys_table_id: i64,
) -> Result<Option<u64>, Box<dyn error::Error>> {
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let catalog = Catalog::new(client.clone())?;
  let keyspace_id = codec.id().get();
  let owner_id = LeaseOwnerId::new([9; 16]);
  let lease = catalog
    .acquire_gc_lease(
      keyspace_id,
      owner_id,
      1,
      60_000,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("gc lease must be acquired")?;
  let stamp = GcLeaseStamp {
    keyspace_id,
    owner_id: lease.owner_id.get(),
    lease_epoch: lease.lease_epoch,
  };
  let bound = GcQueue::new()
    .ssi_gc_bound(&catalog, &client, stamp, TimeoutBudget::empty())
    .await?;
  if let Some(watermark) = bound {
    let cfg = SqlTxnCfg::new()
      .with_budget(TimeoutBudget::empty())
      .with_request_source("internal_ssi_gc");
    let txn = SqlTxn::begin(client.clone(), cfg).await?;
    let mut cursor = Vec::new();
    loop {
      let (_, next) = txn
        .gc_ssi_epoch_page(phys_table_id, None, Some(watermark), &cursor)
        .await?;
      let Some(next) = next else {
        break;
      };
      cursor = next;
    }
  }
  Ok(bound)
}

#[test]
fn no_active_reader_reclaims_history_and_rejects_stale_new_reader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(21),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let f = fixture(211, cfg.clone()).await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_proof_t (id, v) VALUES (1, 1)").await?;
    exec(&mut session, "COMMIT").await?;
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_proof_t (id, v) VALUES (2, 2)").await?;
    exec(&mut session, "COMMIT").await?;
    let (phys, scope) = {
      let dir = f.engine.probe().dir.borrow();
      let table = dir
        .table(f.org.org_id, f.db.db_id, "ssi_proof_t")
        .ok_or("created table is missing")?;
      (table.meta.phys_table_id, table.meta.scope_id)
    };
    let epoch_key = |id: i64| {
      let mut row = row_prefix(phys, scope);
      row.extend_from_slice(&Handle::Int(id).encode_handle());
      ssi_write_key(phys, scope, &row)
    };
    let old_key = epoch_key(1);
    let new_key = epoch_key(2);
    let check = MockTiKvClient::new(f.cluster.clone(), f.codec.clone());
    assert!(raw_get(&check, &old_key).await?.is_some());
    assert!(raw_get(&check, &new_key).await?.is_some());
    // A sweep without a proven fixed bound must not fall back to its own page
    // timestamp and delete a reader-visible epoch key.
    let no_proof_cfg = SqlTxnCfg::new().with_budget(TimeoutBudget::empty());
    let no_proof = SqlTxn::begin(check.clone(), no_proof_cfg).await?;
    let (deleted, _) = no_proof
      .gc_ssi_epoch_page(phys, None, None, &[])
      .await?;
    assert_eq!(deleted, 0);
    assert!(raw_get(&check, &old_key).await?.is_some());
    assert!(raw_get(&check, &new_key).await?.is_some());
    drop(session);
    // Republish the idle node lease so the proof scan observes zero active
    // snapshots before the round runs.
    f
      .engine
      .publish_node_lease(TimeoutBudget::empty())
      .await?;
    let bound = run_ssi_gc(&f.cluster, &f.codec, phys).await?;
    assert!(bound.is_some(), "GC round must obtain a safety bound");
    let check = MockTiKvClient::new(f.cluster.clone(), f.codec.clone());
    assert!(
      raw_get(&check, &old_key).await?.is_none(),
      "historical epoch key must be reclaimed when no reader is active"
    );
    assert!(
      raw_get(&check, &new_key).await?.is_none(),
      "epoch key below the round safety ceiling must also be reclaimed"
    );
    let safe_raw = raw_get(&check, &GcLease::ssi_safe_point_key(f.codec.id().get()))
      .await?
      .ok_or("GC round must publish its proven safety bound")?;
    assert!(GcLease::decode_counter(&safe_raw)? > 0);
    // Publish a safe point beyond every future reader snapshot and check that a
    // new serializable transaction refuses to use its snapshot.
    raw_put(
      &check,
      &GcLease::ssi_safe_point_key(f.codec.id().get()),
      &GcLease::encode_counter(u64::MAX),
    )
    .await?;
    let mut stale = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    assert!(
      exec(&mut stale, "BEGIN ISOLATION LEVEL SERIALIZABLE").await.is_err(),
      "a reader below the published GC safe point must be rejected"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lost_registration_blocks_commit_without_business_residue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(22),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let f = fixture(222, cfg).await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    let (phys, scope) = {
      let dir = f.engine.probe().dir.borrow();
      let table = dir
        .table(f.org.org_id, f.db.db_id, "ssi_proof_t")
        .ok_or("created table is missing")?;
      (table.meta.phys_table_id, table.meta.scope_id)
    };
    let row_key = |id: i64| {
      let mut row = row_prefix(phys, scope);
      row.extend_from_slice(&Handle::Int(id).encode_handle());
      row
    };
    let check = MockTiKvClient::new(f.cluster.clone(), f.codec.clone());
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_proof_t (id, v) VALUES (1, 1)").await?;
    // A node restart bumps the durable incarnation generation.
    let node_id = f.engine.node_id.get();
    let generation = Catalog::new(check.clone())?
      .get_node_generation_at(node_id, check.tso().await?, TimeoutBudget::empty())
      .await?;
    raw_put(
      &check,
      &GcLease::node_generation_key(node_id),
      &GcLease::encode_counter(generation.saturating_add(1)),
    )
    .await?;
    assert!(
      exec(&mut session, "COMMIT").await.is_err(),
      "a commit that lost its incarnation proof must fail"
    );
    assert!(
      raw_get(&check, &row_key(1)).await?.is_none(),
      "a rejected commit must leave no business row"
    );
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_proof_t (id, v) VALUES (2, 2)").await?;
    exec(&mut session, "ROLLBACK").await?;
    assert!(
      raw_get(&check, &row_key(2)).await?.is_none(),
      "a rollback must leave no business row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn expired_node_lease_blocks_commit_without_business_residue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(24),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let f = fixture(224, cfg).await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    let (phys, scope) = {
      let dir = f.engine.probe().dir.borrow();
      let table = dir
        .table(f.org.org_id, f.db.db_id, "ssi_proof_t")
        .ok_or("created table is missing")?;
      (table.meta.phys_table_id, table.meta.scope_id)
    };
    let row_key = |id: i64| {
      let mut key = row_prefix(phys, scope);
      key.extend_from_slice(&Handle::Int(id).encode_handle());
      key
    };
    let check = MockTiKvClient::new(f.cluster.clone(), f.codec.clone());
    exec(&mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut session, "INSERT INTO ssi_proof_t (id, v) VALUES (1, 1)").await?;
    let node_id = f.engine.node_id.get();
    let lease_raw = raw_get(&check, &node_lease_key(node_id))
      .await?
      .ok_or("serializable reader must publish its node lease")?;
    let mut lease = NodeLease::decode(&lease_raw)?;
    lease.expire_ts_ms = 0;
    raw_put(&check, &node_lease_key(node_id), &lease.encode()).await?;
    assert!(
      exec(&mut session, "COMMIT").await.is_err(),
      "a commit after node lease renewal loss must fail"
    );
    assert!(
      raw_get(&check, &row_key(1)).await?.is_none(),
      "a rejected commit must leave no business row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn two_nodes_keep_later_epoch_and_fail_write_skew() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      node_id: Some(23),
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let f = fixture(223, cfg.clone()).await?;
    let peer = Rc::new(f.engine.clone_core(&cfg)?);
    peer.mark_db_stale(f.org.org_id, f.db.db_id, 0, None);
    peer
      .ensure_db_loaded(f.org.org_id, f.db.db_id, TimeoutBudget::empty())
      .await?;
    let mut node_a = EmbedSqlSession::new(
      Rc::clone(&f.engine),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    let mut node_b = EmbedSqlSession::new(
      Rc::clone(&peer),
      auth_lookup(f.org.clone(), f.db.clone(), f.role.clone()).identity,
    );
    let (phys, scope) = {
      let dir = f.engine.probe().dir.borrow();
      let table = dir
        .table(f.org.org_id, f.db.db_id, "ssi_proof_t")
        .ok_or("created table is missing")?;
      (table.meta.phys_table_id, table.meta.scope_id)
    };
    let epoch_key = |id: i64| {
      let mut row = row_prefix(phys, scope);
      row.extend_from_slice(&Handle::Int(id).encode_handle());
      ssi_write_key(phys, scope, &row)
    };
    exec(&mut node_a, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut node_a, "SELECT count(*) FROM ssi_proof_t").await?;
    exec(&mut node_b, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    exec(&mut node_b, "SELECT count(*) FROM ssi_proof_t").await?;
    exec(&mut node_b, "INSERT INTO ssi_proof_t (id, v) VALUES (2, 2)").await?;
    exec(&mut node_b, "COMMIT").await?;
    let check = MockTiKvClient::new(f.cluster.clone(), f.codec.clone());
    assert!(raw_get(&check, &epoch_key(2)).await?.is_some());
    let bound = run_ssi_gc(&f.cluster, &f.codec, phys).await?;
    assert!(bound.is_some(), "GC round must obtain a safety bound");
    assert!(
      raw_get(&check, &epoch_key(2)).await?.is_some(),
      "the later node epoch must survive reclamation while an older reader is active"
    );
    exec(&mut node_a, "INSERT INTO ssi_proof_t (id, v) VALUES (1, 1)").await?;
    assert!(
      exec(&mut node_a, "COMMIT").await.is_err(),
      "the older reader must fail serialization instead of committing a write skew"
    );
    assert!(raw_get(&check, &epoch_key(1)).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
