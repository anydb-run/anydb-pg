use core::time::Duration;
use std::{collections::BTreeMap, error, rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, KeyspaceId, OrgId, SchemaId, TableId, TimeoutBudget, TimeoutCeiling, UserId,
};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_kv::KeyspaceCodec as AnydbKvKeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::{SqlTxn, SqlTxnCfg, UsageHolder, decode_usage_owner, usage_owner_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::EngineCtx;
use crate::{
  EmbedSqlSession,
  auth::auth_lookup,
  engine::{SidecarKeyReconcileReq, SidecarKind, SidecarReconcileReq},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SidecarEngine = EngineCtx<MockTiKvClient>;
type SidecarParts = (SidecarEngine, MockCluster, AnydbKvKeyspaceCodec);
type SidecarWrite = (Vec<u8>, Option<Vec<u8>>);

fn mock_engine() -> Result<EngineCtx<MockTiKvClient>, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = AnydbKvKeyspaceCodec::new(id, &codec.name);
  Ok(EngineCtx::from_backend(
    MockTiKvClient::new(cluster, keyspace),
    &cfg,
  )?)
}

fn sidecar_engine() -> Result<SidecarParts, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = AnydbKvKeyspaceCodec::new(id, &codec.name);
  let engine =
    EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace.clone()), &cfg)?;
  Ok((engine, cluster, keyspace))
}

async fn raw_sidecar_commit(
  engine: &SidecarEngine,
  tracked: Option<&[u8]>,
  owner: Option<u64>,
  value_li: &[SidecarWrite],
) -> Result<(), Box<dyn error::Error>> {
  let cfg = SqlTxnCfg::new()
    .with_budget(TimeoutBudget::empty())
    .with_owner(owner);
  let mut txn = SqlTxn::begin(engine.kv_backend(), cfg).await?;
  if let Some(prefix) = tracked {
    txn.track_sidecar_prefix(prefix);
  }
  for (key, value) in value_li {
    match value {
      Some(value) => txn.put(key, value)?,
      None => txn.delete(key)?,
    }
  }
  txn.commit().await?;
  Ok(())
}

fn owner_map(
  cluster: &MockCluster,
  codec: &AnydbKvKeyspaceCodec,
  key_li: &[Vec<u8>],
) -> BTreeMap<Vec<u8>, Option<UsageHolder>> {
  let ts = cluster.tso_one();
  key_li
    .iter()
    .map(|key| {
      let raw = cluster.get_value(&codec.pack_key(&usage_owner_key(key)), ts);
      (key.clone(), raw.and_then(|raw| decode_usage_owner(&raw)))
    })
    .collect()
}

type TransitionSig = Vec<(Option<(Option<u64>, u64)>, Option<(Option<u64>, u64)>)>;

fn transition_sig(engine: &SidecarEngine) -> TransitionSig {
  let mut out: TransitionSig = engine
    .take_storage_transition_pending()
    .into_iter()
    .map(|transition| {
      (
        transition
          .before
          .map(|object| (object.owner.user_id.map(UserId::get), object.byte)),
        transition
          .after
          .map(|object| (object.owner.user_id.map(UserId::get), object.byte)),
      )
    })
    .collect();
  out.sort();
  out
}

#[test]
fn incremental_sidecar_reconcile_matches_full_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let prefix = b"t9001_i1".to_vec();
    let key = |tag: u8, id: u8| {
      let mut key = prefix.clone();
      key.push(tag);
      key.push(id);
      key
    };
    let k1 = key(b'a', 1);
    let k2 = key(b'v', 1);
    let k3 = key(b'm', 0);
    let k4 = key(b'h', 2);
    let k5 = key(b'r', 3);
    let setup = vec![
      (k1.clone(), Some(b"one".to_vec())),
      (k2.clone(), Some(b"two".to_vec())),
      (k3.clone(), Some(b"three".to_vec())),
    ];
    let (engine_a, cluster_a, codec_a) = sidecar_engine()?;
    let (engine_b, cluster_b, codec_b) = sidecar_engine()?;
    for engine in [&engine_a, &engine_b] {
      raw_sidecar_commit(engine, Some(&prefix), Some(101), &setup).await?;
    }
    assert_eq!(
      transition_sig(&engine_a),
      transition_sig(&engine_b),
      "initial calibration matches"
    );
    let changes = vec![
      (k1.clone(), Some(b"one-longer".to_vec())),
      (k2.clone(), None),
      (k4.clone(), Some(b"four".to_vec())),
    ];
    for engine in [&engine_a, &engine_b] {
      raw_sidecar_commit(engine, None, Some(999), &changes).await?;
    }
    let mut changed_key_li = vec![k1.clone(), k2.clone(), k4.clone()];
    let mut untracked_tag = prefix.clone();
    untracked_tag.push(b'z');
    changed_key_li.push(untracked_tag);
    engine_a
      .reconcile_sidecar_key_li(SidecarKeyReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: &prefix,
        key_li: &changed_key_li,
        owner: Some(102),
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        commit_ts: 10,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    engine_b
      .reconcile_sidecar_usage(SidecarReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: &prefix,
        owner: Some(102),
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        commit_ts: 10,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    let key_li = vec![k1.clone(), k2.clone(), k3.clone(), k4.clone()];
    assert_eq!(
      owner_map(&cluster_a, &codec_a, &key_li),
      owner_map(&cluster_b, &codec_b, &key_li),
      "incremental owner records equal full-prefix reconcile"
    );
    assert_eq!(
      transition_sig(&engine_a),
      transition_sig(&engine_b),
      "incremental transitions equal full-prefix reconcile"
    );
    let changes = vec![
      (k1.clone(), None),
      (k4.clone(), Some(b"four-merged-longer".to_vec())),
      (k5.clone(), Some(b"five".to_vec())),
    ];
    for engine in [&engine_a, &engine_b] {
      raw_sidecar_commit(engine, None, Some(999), &changes).await?;
    }
    let changed_key_li = vec![k1.clone(), k4.clone(), k5.clone()];
    engine_a
      .reconcile_sidecar_key_li(SidecarKeyReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: &prefix,
        key_li: &changed_key_li,
        owner: Some(103),
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        commit_ts: 20,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    engine_b
      .reconcile_sidecar_usage(SidecarReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: &prefix,
        owner: Some(103),
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        commit_ts: 20,
        budget: TimeoutBudget::empty(),
      })
      .await?;
    let key_li = vec![k1.clone(), k2.clone(), k3.clone(), k4.clone(), k5.clone()];
    assert_eq!(
      owner_map(&cluster_a, &codec_a, &key_li),
      owner_map(&cluster_b, &codec_b, &key_li),
      "second incremental round keeps first-creator ownership"
    );
    assert_eq!(
      transition_sig(&engine_a),
      transition_sig(&engine_b),
      "second incremental transitions equal full-prefix reconcile"
    );
    assert!(
      !engine_a
        .sidecar_marker_present(&prefix, TimeoutBudget::empty())
        .await?,
      "incremental reconcile leaves an uncalibrated legacy prefix unmarked"
    );
    assert!(
      engine_b
        .sidecar_marker_present(&prefix, TimeoutBudget::empty())
        .await?,
      "full-prefix reconcile records the calibration marker"
    );
    Ok(())
  })
}

#[test]
fn schema_validator_lease_tracks_heartbeat_and_invalidation() -> TestResult {
  let engine = mock_engine()?;
  assert!(!engine.schema_validator_live());

  let rt = MockRuntime::new()?;
  rt.block_on(engine.publish_node_lease(TimeoutBudget::empty()))?;
  let fence = SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    version: 7,
  };
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(engine.schema_validator_live());

  let _ = engine.apply_invalidation(CatalogInvalidation::Table {
    org_id: fence.org_id.get(),
    db_id: fence.db_id.get(),
    schema_id: fence.schema_id.get(),
    table_id: fence.table_id.get(),
    new_epoch: 64,
  });
  assert!(engine.schema_validator_live());
  assert!(!engine.is_schema_fence_fresh(&fence, Instant::now()));
  let _ = Duration::from_secs(0);
  Ok(())
}

#[test]
fn shared_plan_cache_hits_across_connections_and_isolates_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(mock_engine()?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut first = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut second = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();

    first
      .execute_simple(
        "CREATE TABLE t1 (id int PRIMARY KEY, v int); \
         CREATE TABLE t2 (id int PRIMARY KEY, w int); \
         INSERT INTO t1 VALUES (1, 10), (2, 20); \
         INSERT INTO t2 VALUES (1, 30), (2, 40); \
         DISCARD PLANS",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert_eq!(engine.plan_cache_stat().2, 0);
    let (_, miss_base, _) = engine.plan_cache_stat();

    let out = first
      .execute_simple(
        "SELECT v FROM t1 WHERE id = 1",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(matches!(out.first(), Some(ExecOutput::RowSet(_))));
    let (hit0, miss0, len0) = engine.plan_cache_stat();
    assert_eq!(miss0, miss_base + 1);
    assert_eq!(len0, 1);

    let out2 = second
      .execute_simple(
        "SELECT v FROM t1 WHERE id = 2",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(matches!(out2.first(), Some(ExecOutput::RowSet(_))));
    let (hit1, miss1, _) = engine.plan_cache_stat();
    assert!(hit1 > hit0);
    assert_eq!(miss1, miss0);

    second
      .execute_simple(
        "SELECT w FROM t2 WHERE id = 1",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert_eq!(engine.plan_cache_stat().2, 2);

    first
      .execute_simple(
        "ALTER TABLE t1 ADD COLUMN extra int",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert_eq!(engine.plan_cache_stat().2, 1);

    let (hit_before_t2, miss_before_t2, _) = engine.plan_cache_stat();
    second
      .execute_simple(
        "SELECT w FROM t2 WHERE id = 2",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let (hit_after_t2, miss_after_t2, _) = engine.plan_cache_stat();
    assert!(hit_after_t2 > hit_before_t2);
    assert_eq!(miss_after_t2, miss_before_t2);

    let (_, miss_before_t1, _) = engine.plan_cache_stat();
    second
      .execute_simple(
        "SELECT v FROM t1 WHERE id = 1",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert!(engine.plan_cache_stat().1 > miss_before_t1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
