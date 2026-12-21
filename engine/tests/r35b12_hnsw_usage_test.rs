//! HNSW graph connection and storage byte metering migrated from inline module.

use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget, strinc};
use anydb_index::{KvHnsw, NodeWrite, VectorMetric};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EngineCtx,
  tier2::{HnswUsageIndexForTest, graph_conn_hides_heartbeat_hub_for_test},
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

fn prefix_byte(cluster: &MockCluster, codec: &anydb_kv::KeyspaceCodec, prefix: &[u8]) -> u64 {
  let Some(end) = strinc(prefix) else {
    return 0;
  };
  let packed = codec.pack_range(prefix, &end);
  cluster
    .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100_000)
    .into_iter()
    .map(|(key, value)| {
      let key_byte = codec.strip_key(&key).map_or(key.len(), <[u8]>::len);
      let byte = key_byte.saturating_add(value.len());
      u64::try_from(byte).unwrap_or(u64::MAX)
    })
    .sum()
}

#[test]
fn graph_conn_hides_transaction_heartbeat_hub() -> Result<(), Box<dyn std::error::Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let backend = MockTiKvClient::new(cluster, codec);
    let (backend_has_hub, conn_hides_hub) = graph_conn_hides_heartbeat_hub_for_test(backend);
    assert!(
      backend_has_hub,
      "the mock backend itself exposes a transaction heartbeat hub"
    );
    assert!(
      conn_hides_hub,
      "internal HNSW graph connections must not join the heartbeat hub"
    );
    Ok::<(), Box<dyn std::error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hnsw_usage_delta_closes_against_physical_rows() -> Result<(), Box<dyn std::error::Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let backend = MockTiKvClient::new(cluster.clone(), codec.clone());
    let engine = EngineCtx::from_backend(backend, &cfg)?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(7),
    };
    let prefix = spec.base_prefix()?;
    let mut index = HnswUsageIndexForTest::new(
      engine.kv_backend(),
      spec,
      VectorMetric::L2,
      16,
    )?;
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let budget = TimeoutBudget::empty();
    let assert_closed = |engine: &EngineCtx<MockTiKvClient>, index: &HnswUsageIndexForTest<_>| {
      index.record_usage(engine, org_id, db_id);
      let expected = prefix_byte(&cluster, &codec, &prefix);
      let actual = i128::from(engine.committed_usage(org_id, db_id).storage_byte_delta);
      assert_eq!(actual, i128::from(expected));
      assert!(actual >= 0);
    };

    let vector = [1.0_f32, 0.0];
    let write_li = [NodeWrite {
      node: 1,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    assert_closed(&engine, &index);
    assert!(prefix_byte(&cluster, &codec, &prefix) > 0);

    let updated = [0.0_f32, 1.0];
    let update_li = [NodeWrite {
      node: 1,
      vector: &updated,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&update_li, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    assert_closed(&engine, &index);

    index.mark_tombstone(1, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    assert_closed(&engine, &index);
    assert_eq!(index.take_usage_delta().0, 0);
    Ok::<(), Box<dyn std::error::Error>>(())
  }))?;
  Ok(())
}
