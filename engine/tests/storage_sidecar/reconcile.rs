//! Sidecar ownership calibration, concurrency, replay and scaling tests.

use anydb_catalog::hnsw_intent_key;
use anydb_store::{USAGE_SIDECAR_MARKER_VALUE, usage_sidecar_marker_key};

use super::*;

type RawPair = (Vec<u8>, Option<Vec<u8>>);
type SidecarValue = (Vec<u8>, Vec<u8>);

fn raw_write(cluster: &MockCluster, codec: &KeyspaceCodec, pair_li: Vec<RawPair>) -> TestResult {
  let packed_li: Vec<RawPair> = pair_li
    .into_iter()
    .map(|(key, value)| (codec.pack_key(&key), value))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(packed_li, start_ts, commit_ts, 0);
  Ok(())
}

fn remove_sidecar_ownership(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
) -> TestResult {
  let mut delete_li: Vec<RawPair> = scan_raw(cluster, codec, &usage_owner_prefix(prefix))
    .into_iter()
    .map(|(key, _)| (key, None))
    .collect();
  delete_li.push((usage_sidecar_marker_key(prefix), None));
  raw_write(cluster, codec, delete_li)
}

fn marker_present(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> bool {
  cluster
    .get_value(
      &codec.pack_key(&usage_sidecar_marker_key(prefix)),
      cluster.tso_one(),
    )
    .is_some_and(|raw| raw == USAGE_SIDECAR_MARKER_VALUE)
}

fn owner_holders(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
) -> Result<Vec<Option<u64>>, TestError> {
  let mut out = Vec::new();
  for (key, value) in scan_raw(cluster, codec, &usage_owner_prefix(prefix)) {
    let holder = decode_usage_owner(&value).ok_or("malformed sidecar owner record")?;
    let actual = key
      .strip_prefix(&[USAGE_OWNER_PREFIX])
      .ok_or("malformed sidecar owner key")?;
    if !actual.starts_with(prefix) {
      continue;
    }
    out.push(holder.owner);
  }
  Ok(out)
}

async fn commit_sidecar_values(
  engine: &support::MockEngine,
  owner: u64,
  prefix: &[u8],
  value_li: &[SidecarValue],
) -> Result<UsageDelta, TestError> {
  let cfg = SqlTxnCfg::new()
    .with_budget(TimeoutBudget::empty())
    .with_owner(Some(owner));
  let mut txn = SqlTxn::begin(engine.kv_backend(), cfg)
    .await
    .map_err(|err| err.to_string())?;
  txn.track_sidecar_prefix(prefix);
  for (key, value) in value_li {
    txn.put(key, value).map_err(|err| err.to_string())?;
  }
  let outcome = txn.commit().await.map_err(|err| err.to_string())?;
  Ok(outcome.usage)
}

#[test]
fn gin_legacy_sidecar_calibrates_on_write_and_rebuild() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_legacy_gin",
        "sidecar_legacy_gin_db",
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
      "CREATE TABLE legacy_gin (id int primary key, body text)",
      "CREATE INDEX legacy_gin_body ON legacy_gin USING gin (body)",
      "INSERT INTO legacy_gin VALUES (1, 'alpha beta'), (2, 'beta gamma')",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(
      &engine,
      org.org_id,
      db.db_id,
      "legacy_gin",
      "legacy_gin_body",
    )?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    assert!(marker_present(&cluster, &codec, &prefix));

    // Simulate legacy rows without any durable owner record or marker.
    remove_sidecar_ownership(&cluster, &codec, &prefix)?;
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    assert!(!marker_present(&cluster, &codec, &prefix));
    let _ = engine.take_storage_transition_pending();

    // The write path accounts only the keys it touches; legacy sidecar keys
    // stay unowned until the bounded background shard task calibrates them.
    run_sql(
      &mut session_b,
      "UPDATE legacy_gin SET body = 'alpha beta delta' WHERE id = 1",
    )
    .await?;
    assert!(!marker_present(&cluster, &codec, &prefix));
    let owner_n = scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).len();
    let sidecar_n = scan_raw(&cluster, &codec, &prefix)
      .into_iter()
      .filter(|(key, _)| is_sidecar(Sidecar::Gin, &prefix, key))
      .count();
    assert!(
      owner_n < sidecar_n,
      "write path must not calibrate untouched legacy keys: {owner_n} owned of {sidecar_n}"
    );
    let calibrated_n = engine
      .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
      .await?;
    assert_eq!(calibrated_n, 1);
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    assert!(marker_present(&cluster, &codec, &prefix));
    let holders = owner_holders(&cluster, &codec, &prefix)?;
    assert!(!holders.is_empty());
    assert!(
      holders
        .iter()
        .all(|owner| owner.is_none() || *owner == Some(102)),
      "legacy keys keep their calibrator or the touched writer: {holders:?}"
    );
    assert!(
      holders.iter().any(Option::is_none),
      "untouched legacy keys stay unassigned after background calibration: {holders:?}"
    );
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      0,
      "a second calibration pass is a no-op once the marker is durable"
    );
    let _ = engine.take_storage_transition_pending();

    // Removing the ownership again and rebuilding the index calibrates through
    // the rebuild path instead of leaving unowned keys behind.
    let _ = engine.take_storage_transition_pending();
    remove_sidecar_ownership(&cluster, &codec, &prefix)?;
    let _ = engine.take_storage_transition_pending();
    run_sql(&mut session_b, "DROP INDEX legacy_gin_body").await?;
    let _ = engine.take_storage_transition_pending();
    run_sql(
      &mut session_b,
      "CREATE INDEX legacy_gin_body ON legacy_gin USING gin (body)",
    )
    .await?;
    let (_, _, rebuilt_prefix) = table_and_index(
      &engine,
      org.org_id,
      db.db_id,
      "legacy_gin",
      "legacy_gin_body",
    )?;
    assert_owner_records_match(&cluster, &codec, &rebuilt_prefix, Sidecar::Gin)?;
    assert!(marker_present(&cluster, &codec, &rebuilt_prefix));
    let holders = owner_holders(&cluster, &codec, &rebuilt_prefix)?;
    assert!(!holders.is_empty());
    assert!(
      holders.iter().all(|owner| *owner == Some(102)),
      "rebuilt index keys belong to the rebuild executor: {holders:?}"
    );
    let _ = engine.take_storage_transition_pending();

    run_sql(&mut session_b, "DROP TABLE legacy_gin").await?;
    let _ = engine.take_storage_transition_pending();
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&rebuilt_prefix)).is_empty());
    assert!(!marker_present(&cluster, &codec, &rebuilt_prefix));
    Ok(())
  }))
}

#[test]
fn gin_interleaved_transactions_keep_per_row_ownership() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_concurrent_gin",
        "sidecar_concurrent_gin_db",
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
      "CREATE TABLE conc_gin (id int primary key, body text)",
      "CREATE INDEX conc_gin_body ON conc_gin USING gin (body)",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let (_, _, prefix) =
      table_and_index(&engine, org.org_id, db.db_id, "conc_gin", "conc_gin_body")?;
    let mut ledger = BTreeMap::new();
    ledger_of(&mut ledger, engine.take_storage_transition_pending());

    run_sql(&mut session_a, "BEGIN").await?;
    run_sql(
      &mut session_a,
      "INSERT INTO conc_gin VALUES (1, 'alpha shared concurrent')",
    )
    .await?;
    // The sibling autocommit commits while the first transaction is still open.
    run_sql(
      &mut session_b,
      "INSERT INTO conc_gin VALUES (2, 'alpha shared other')",
    )
    .await?;
    run_sql(&mut session_a, "COMMIT").await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Gin)?;
    let holders = owner_holders(&cluster, &codec, &prefix)?;
    assert!(holders.contains(&Some(101)), "first writer owns its keys");
    assert!(holders.contains(&Some(102)), "second writer owns its keys");
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    run_sql(&mut session_b, "DROP TABLE conc_gin").await?;
    ledger_of(&mut ledger, engine.take_storage_transition_pending());
    assert!(ledger.values().all(|value| *value == 0));
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_legacy_sidecar_calibrates_on_first_write_after_reload() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_legacy_hnsw",
        "sidecar_legacy_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth_a = auth_lookup(org.clone(), db.clone(), role).identity;
    auth_a.user_id = Some(UserId::new(101));
    let mut auth_b = auth_a.clone();
    auth_b.user_id = Some(UserId::new(102));
    let mut auth_c = auth_a.clone();
    auth_c.user_id = Some(UserId::new(103));
    let mut session_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a);
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    let mut session_c = EmbedSqlSession::new(Rc::clone(&engine), auth_c);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE legacy_hnsw (id int primary key, emb vector(3))",
      "CREATE INDEX legacy_hnsw_emb ON legacy_hnsw USING hnsw (emb vector_l2_ops)",
      "INSERT INTO legacy_hnsw VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(
      &engine,
      org.org_id,
      db.db_id,
      "legacy_hnsw",
      "legacy_hnsw_emb",
    )?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    assert!(marker_present(&cluster, &codec, &prefix));
    let _ = engine.take_storage_transition_pending();

    remove_sidecar_ownership(&cluster, &codec, &prefix)?;
    assert!(!marker_present(&cluster, &codec, &prefix));
    let _ = engine.take_storage_transition_pending();

    // A reload drops the resident graph entry; its first flush accounts only
    // the keys it changes and leaves legacy calibration to the background task.
    engine.mark_db_stale(org.org_id, db.db_id, 0, None);
    run_sql(
      &mut session_b,
      "UPDATE legacy_hnsw SET emb = '[0,0,1]' WHERE id = 1",
    )
    .await?;
    assert!(!marker_present(&cluster, &codec, &prefix));
    let owner_n = scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).len();
    let sidecar_n = scan_raw(&cluster, &codec, &prefix)
      .into_iter()
      .filter(|(key, _)| is_sidecar(Sidecar::Hnsw, &prefix, key))
      .count();
    assert!(
      owner_n < sidecar_n,
      "write path must not calibrate untouched legacy graph keys: {owner_n} owned of {sidecar_n}"
    );
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    assert!(marker_present(&cluster, &codec, &prefix));
    let holders = owner_holders(&cluster, &codec, &prefix)?;
    assert!(!holders.is_empty());
    assert!(
      holders
        .iter()
        .all(|owner| owner.is_none() || *owner == Some(102)),
      "legacy keys calibrate unassigned while touched keys keep the writer: {holders:?}"
    );
    assert!(
      holders.contains(&None),
      "untouched legacy graph keys stay unassigned: {holders:?}"
    );
    let _ = engine.take_storage_transition_pending();

    run_sql(
      &mut session_c,
      "INSERT INTO legacy_hnsw VALUES (3, '[1,1,0]')",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    let holders = owner_holders(&cluster, &codec, &prefix)?;
    assert!(
      holders.contains(&Some(102)),
      "legacy keys keep their calibrator"
    );
    assert!(
      holders.contains(&Some(103)),
      "new graph keys belong to session C"
    );
    let _ = engine.take_storage_transition_pending();

    run_sql(&mut session_c, "DROP TABLE legacy_hnsw").await?;
    let _ = engine.take_storage_transition_pending();
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    assert!(!marker_present(&cluster, &codec, &prefix));
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_replayed_intent_calibrates_legacy_ownership() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_replay_hnsw",
        "sidecar_replay_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = auth_lookup(org.clone(), db.clone(), role.clone()).identity;
    auth.user_id = Some(UserId::new(101));
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    for stmt in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE replay_hnsw (id int primary key, emb vector(3))",
      "CREATE INDEX replay_hnsw_emb ON replay_hnsw USING hnsw (emb vector_l2_ops)",
      "INSERT INTO replay_hnsw VALUES (1, '[1,0,0]')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (meta, index, prefix) = table_and_index(
      &engine,
      org.org_id,
      db.db_id,
      "replay_hnsw",
      "replay_hnsw_emb",
    )?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    remove_sidecar_ownership(&cluster, &codec, &prefix)?;
    let _ = engine.take_storage_transition_pending();

    let mut intent = Vec::new();
    intent.push(2_u8);
    intent.push(1_u8);
    intent.extend_from_slice(&meta.table_id.get().to_be_bytes());
    intent.extend_from_slice(&index.index_id.get().to_be_bytes());
    intent.extend_from_slice(&3_u32.to_be_bytes());
    for value in [0.0_f32, 1.0, 0.0] {
      intent.extend_from_slice(&value.to_le_bytes());
    }
    intent.push(0_u8);
    intent.extend_from_slice(&99_i64.to_be_bytes());
    let intent_key = hnsw_intent_key(org.org_id.get(), db.db_id.get(), 777, 0);
    raw_write(&cluster, &codec, vec![(intent_key, Some(intent))])?;

    // Reloading replays the intent; its flush accounts only the replayed graph
    // writes and leaves the missing legacy marker to background calibration.
    engine.mark_db_stale(org.org_id, db.db_id, 0, None);
    run_sql(&mut session, "SELECT count(*) FROM replay_hnsw").await?;
    assert!(!marker_present(&cluster, &codec, &prefix));
    assert_eq!(
      engine
        .calibrate_legacy_sidecar_li(org.org_id, db.db_id, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    assert!(marker_present(&cluster, &codec, &prefix));
    let holders = owner_holders(&cluster, &codec, &prefix)?;
    assert!(!holders.is_empty());
    assert!(
      holders.iter().all(Option::is_none),
      "a background replay calibrates keys into the unassigned holder: {holders:?}"
    );
    let _ = engine.take_storage_transition_pending();

    // A later session-owner write keeps the replayed first creator for shared
    // keys and owns only the new keys it creates.
    let mut auth_b = auth_lookup(org.clone(), db.clone(), role).identity;
    auth_b.user_id = Some(UserId::new(102));
    let mut session_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    run_sql(
      &mut session_b,
      "INSERT INTO replay_hnsw VALUES (2, '[0,0,1]')",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    let _ = engine.take_storage_transition_pending();

    run_sql(&mut session_b, "DROP TABLE replay_hnsw").await?;
    let _ = engine.take_storage_transition_pending();
    assert!(scan_raw(&cluster, &codec, &usage_owner_prefix(&prefix)).is_empty());
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn large_hnsw_flush_does_not_scan_the_whole_prefix() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster, codec) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_large_hnsw",
        "sidecar_large_hnsw_db",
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
      "CREATE TABLE large_hnsw (id int primary key, emb vector(3))",
      "CREATE INDEX large_hnsw_emb ON large_hnsw USING hnsw (emb vector_l2_ops)",
      "INSERT INTO large_hnsw VALUES (1, '[1,0,0]')",
    ] {
      run_sql(&mut session, stmt).await?;
    }
    let (_, _, prefix) = table_and_index(
      &engine,
      org.org_id,
      db.db_id,
      "large_hnsw",
      "large_hnsw_emb",
    )?;
    let mut dummy_li = Vec::with_capacity(4_096);
    let empty_adjacency = encode_adjacency(&[]);
    for node in 100_000_u64..104_096 {
      let mut key = prefix.clone();
      key.push(b'a');
      key.push(0);
      key.extend_from_slice(&node.to_be_bytes());
      dummy_li.push((key, empty_adjacency.clone()));
    }
    commit_sidecar_values(&engine, 101, &prefix, &dummy_li).await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    let _ = engine.take_storage_transition_pending();

    let scans_before = cluster.scan_call_cnt();
    run_sql(
      &mut session,
      "UPDATE large_hnsw SET emb = '[0,1,0]' WHERE id = 1",
    )
    .await?;
    assert_owner_records_match(&cluster, &codec, &prefix, Sidecar::Hnsw)?;
    let scan_delta = cluster.scan_call_cnt() - scans_before;
    assert!(
      scan_delta <= 5,
      "incremental reconcile plus the two durable table-lock lookups must not scan the 4096-row graph prefix: {scan_delta} scans"
    );
    Ok(())
  }))
}
