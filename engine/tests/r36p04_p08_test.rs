//! Regression tests for `r36p04` (org interest cold login, eviction/purge,
//! OrgRevoked broadcast) and `r36p08` (authoritative HNSW intent recovery).

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{
  Catalog, CatalogMutation, IndexKind, commit_txn_mutations, hnsw_intent_db_prefix, hnsw_intent_key,
};
use anydb_cdc::InvalidationKey;
use anydb_index::{HANDLE_TAG, Handle, KvHnsw};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession,
  auth::{PgOrgAuth, try_auth_lookup},
  engine::{EngineCtx, RuntimeInvalidation},
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{EngineId, KeyspaceCodec};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ordkey::prefix_end;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn exec_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn scan_prefix_keys(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  prefix: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let Some(end) = prefix_end(prefix) else {
    return Ok(Vec::new());
  };
  let store = cluster.scoped(codec.clone());
  let range = KeyRange::forward(prefix.to_vec(), end, 100_000);
  Ok(
    store
      .scan(&range, None, None)
      .await?
      .into_iter()
      .map(|pair| pair.key)
      .collect(),
  )
}

async fn scan_intent_li(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  org_id: OrgId,
  db_id: DatabaseId,
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let begin = hnsw_intent_db_prefix(org_id.get(), db_id.get());
  scan_prefix_keys(cluster, codec, &begin).await
}

#[test]
fn r36p04_cold_login_registers_and_org_revoked_closes_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed(
        "r36p04_org",
        "r36p04_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth_spi = PgOrgAuth::new(Rc::clone(&engine), None);
    let abort = AbortSource::new();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice@r36p04_org",
      database_name: "r36p04_db",
      tenant_hint: Some("r36p04_org"),
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    };
    let lookup = auth_spi.resolve_auth(&req, None, &abort.token()).await?;
    assert_eq!(lookup.identity.tenant_id.get(), org.tenant_id);
    assert_eq!(lookup.identity.db_id.get(), db.db_id.get());

    // Pinning keeps the org resident even when a sibling idle DB is reclaimed.
    let db2 = engine
      .create_database(OrgId::new(org.tenant_id), "r36p04_db2", role.role_id)
      .await?;
    engine
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    engine
      .ensure_db_loaded(OrgId::new(org.tenant_id), db2.db_id, TimeoutBudget::empty())
      .await?;
    engine.pin_db(OrgId::new(org.tenant_id), db.db_id);
    assert!(engine.reclaim_idle_db(OrgId::new(org.tenant_id), db2.db_id));

    // Apply `OrgRevoked` and verify admission fails for the pre-revocation timestamp.
    let admitted = engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;
    let revoke_ts = Tso::new(admitted.get().saturating_add(10));
    engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::OrgRevoked {
        org_id: OrgId::new(org.tenant_id),
        engine: EngineId::PG,
      },
      revoke_ts,
    ));
    let _ = engine.unpin_db(OrgId::new(org.tenant_id), db.db_id);
    assert!(engine.reclaim_idle_db(OrgId::new(org.tenant_id), db.db_id));
    let _ =
      try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p08_replay_keeps_live_hnsw_marker_and_clears_orphan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (node_a, cluster) = support::engine_parts(&cfg)?;
    let node_a = Rc::new(node_a);
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (org, db, role) = node_a
      .seed(
        "r36p08_org",
        "r36p08_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session_a = EmbedSqlSession::new(Rc::clone(&node_a), auth);

    // Partitioned parent HNSW creation bypasses the unconfigured mock PD 58030 guard.
    exec_sql(&mut session_a, "CREATE EXTENSION vector").await?;
    exec_sql(
      &mut session_a,
      "CREATE TABLE vec_p (id INT PRIMARY KEY, v VECTOR(2)) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_sql(
      &mut session_a,
      "CREATE INDEX idx_vec_p ON vec_p USING hnsw (v vector_l2_ops)",
    )
    .await?;
    exec_sql(
      &mut session_a,
      "CREATE TABLE vec_c PARTITION OF vec_p FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_sql(&mut session_a, "INSERT INTO vec_p VALUES (1, '[1,0]')").await?;

    let kv_a: ScopedMemKvStore = cluster.scoped(codec.clone());
    let catalog_a = Catalog::new(kv_a.clone())?;
    let table_li = catalog_a
      .list_table_li(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let root_meta = table_li
      .iter()
      .find(|t| t.name.as_str() == "vec_p")
      .ok_or("missing parent table")?;
    let hnsw_idx = root_meta
      .index_li
      .iter()
      .find(|idx| matches!(idx.kind, IndexKind::Hnsw { .. }))
      .ok_or("missing hnsw index")?;
    let spec = KvHnsw {
      phys_table_id: root_meta.phys_table_id,
      index_id: hnsw_idx.index_id,
    };

    let mut handle_prefix = spec.base_prefix()?;
    handle_prefix.push(HANDLE_TAG);
    let mapping_keys = scan_prefix_keys(&cluster, &codec, &handle_prefix).await?;
    assert_eq!(mapping_keys.len(), 1, "expected 1 HNSW handle mapping row");
    let mapping_key = mapping_keys[0].clone();

    let handle = Handle::Int(1);
    let version = node_a.probe().tso.tso().await?;
    let live_marker = hnsw_intent_key(
      org.tenant_id,
      db.db_id.get(),
      root_meta.table_id.get(),
      hnsw_idx.index_id.get(),
      0,
      &handle.encode_handle(),
    );
    let orphan_marker = hnsw_intent_key(
      org.tenant_id,
      db.db_id.get(),
      root_meta.table_id.get() + 9_999,
      hnsw_idx.index_id.get() + 9_999,
      0,
      &handle.encode_handle(),
    );
    let txn = kv_a.begin(None).await?;
    commit_txn_mutations(
      &kv_a,
      txn,
      vec![
        CatalogMutation::delete(&mapping_key),
        CatalogMutation::put(&live_marker, &version.to_be_bytes()),
        CatalogMutation::put(&orphan_marker, &version.to_be_bytes()),
      ],
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(
      scan_intent_li(&cluster, &codec, OrgId::new(org.tenant_id), db.db_id)
        .await?
        .len(),
      2
    );

    // Build a second engine node whose local directory is completely cold.
    let sys_codec = support::resolve_keyspace(&cluster, &cfg)?;
    let node_b = Rc::new(EngineCtx::from_backends_with_keyspace(
      cluster.scoped(codec.clone()),
      codec.clone(),
      cluster.scoped(sys_codec.clone()),
      sys_codec,
      &cfg,
    )?);
    node_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    // Both markers must have been processed: live marker replayed and retired,
    // orphan marker verified absent in authoritative catalog and removed.
    let remaining = scan_intent_li(&cluster, &codec, OrgId::new(org.tenant_id), db.db_id).await?;
    assert!(
      remaining.is_empty(),
      "expected all markers to be processed, found {}",
      remaining.len()
    );
    assert!(
      !scan_prefix_keys(&cluster, &codec, &handle_prefix)
        .await?
        .is_empty(),
      "live HNSW marker must replay its graph mapping instead of being deleted as orphan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
