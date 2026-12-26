//! Sidecar concurrency and scaling tests without persistent `b'u'` owner keys.

use anydb_base::OrgId;
use anydb_spi_type::PrincipalId;

use super::*;

#[cfg(feature = "pgvector")]
type SidecarValue = (Vec<u8>, Vec<u8>);

#[cfg(feature = "pgvector")]
async fn commit_sidecar_values(
  engine: &SidecarEngine,
  owner: u64,
  prefix: &[u8],
  value_li: &[SidecarValue],
) -> Result<RawUsageDelta, TestError> {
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
fn gin_interleaved_transactions_keep_db_balance_and_zero_owner_keys() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_concurrent_gin",
        "sidecar_concurrent_gin_db",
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
      "CREATE TABLE conc_gin (id int primary key, body text)",
      "CREATE INDEX conc_gin_body ON conc_gin USING gin (body)",
    ] {
      run_sql(&mut session_a, stmt).await?;
    }

    run_sql(&mut session_a, "BEGIN").await?;
    run_sql(
      &mut session_a,
      "INSERT INTO conc_gin VALUES (1, 'alpha shared concurrent')",
    )
    .await?;
    run_sql(
      &mut session_b,
      "INSERT INTO conc_gin VALUES (2, 'alpha shared other')",
    )
    .await?;
    run_sql(&mut session_a, "COMMIT").await?;
    assert!(storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id) > 0);
    run_sql(&mut session_b, "DROP TABLE conc_gin").await?;
    assert_eq!(
      storage_balance(&engine, OrgId::new(org.tenant_id), db.db_id),
      0
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}

#[cfg(feature = "pgvector")]
#[test]
fn large_hnsw_flush_does_not_scan_the_whole_prefix() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, metric) = engine_and_cluster(&cfg)?;
    let (org, db, role) = engine
      .seed(
        "sidecar_large_hnsw",
        "sidecar_large_hnsw_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let mut auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity;
    auth.principal_id = anydb_spi_type::PrincipalId::new(101).ok_or("zero principal")?;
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
      anydb_base::OrgId::new(org.tenant_id),
      db.db_id,
      "large_hnsw",
      "large_hnsw_emb",
    )?;
    let mut dummy_li = Vec::with_capacity(4_096);
    let empty_adjacency = anydb_index::encode_node_layers(false, &[])?;
    for node in 100_000_u64..104_096 {
      let mut key = prefix.clone();
      key.push(b'a');
      key.push(0);
      key.extend_from_slice(&node.to_be_bytes());
      dummy_li.push((key, empty_adjacency.clone()));
    }
    commit_sidecar_values(&engine, 101, &prefix, &dummy_li).await?;

    let scans_before = metric.scan_req_cnt.get();
    run_sql(
      &mut session,
      "UPDATE large_hnsw SET emb = '[0,1,0]' WHERE id = 1",
    )
    .await?;
    let scan_delta = metric.scan_req_cnt.get() - scans_before;
    assert!(
      scan_delta <= 5,
      "incremental reconcile plus table-lock lookups must not scan the 4096-row graph prefix: {scan_delta} scans"
    );
    assert_no_owner_keys(&engine).await;
    Ok(())
  }))
}
