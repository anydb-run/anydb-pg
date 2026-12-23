//! HNSW graph connection and storage byte metering migrated from inline module.

use std::error::Error;

use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_index::{KvHnsw, NodeWrite, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_pg_engine::{EngineCtx, tier2::HnswUsageIndexForTest};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use ordkey::prefix_end;

async fn prefix_byte(backend: &ScopedMemKvStore, prefix: &[u8]) -> u64 {
  let Some(end) = prefix_end(prefix) else {
    return 0;
  };
  backend
    .scan(&KeyRange::forward(prefix, end, 100_000), None, None)
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|pair| {
      let byte = pair.key.len().saturating_add(pair.val.len());
      u64::try_from(byte).unwrap_or(u64::MAX)
    })
    .sum()
}

#[test]
fn hnsw_usage_delta_closes_against_physical_rows() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = cluster.register_keyspace("anydb")?;
    let backend = cluster.scoped(codec.clone());
    let engine = EngineCtx::from_backend_with_keyspace(backend.clone(), codec, &cfg)?;
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(7),
    };
    let prefix = spec.base_prefix()?;
    let mut index = HnswUsageIndexForTest::new(engine.kv_backend(), spec, VectorMetric::L2, 16)?;
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let budget = TimeoutBudget::empty();

    let vector = [1.0_f32, 0.0];
    let write_li = [NodeWrite {
      node: 1,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    index.record_usage(&engine, org_id, db_id);
    let expected = prefix_byte(&backend, &prefix).await;
    let actual = i128::from(engine.committed_usage(org_id, db_id).storage_byte_delta);
    assert_eq!(actual, i128::from(expected));
    assert!(actual >= 0);
    assert!(expected > 0);

    let updated = [0.0_f32, 1.0];
    let update_li = [NodeWrite {
      node: 1,
      vector: &updated,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&update_li, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    index.record_usage(&engine, org_id, db_id);
    let expected = prefix_byte(&backend, &prefix).await;
    let actual = i128::from(engine.committed_usage(org_id, db_id).storage_byte_delta);
    assert_eq!(actual, i128::from(expected));
    assert!(actual >= 0);

    index.mark_tombstone(1, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    index.record_usage(&engine, org_id, db_id);
    let expected = prefix_byte(&backend, &prefix).await;
    let actual = i128::from(engine.committed_usage(org_id, db_id).storage_byte_delta);
    assert_eq!(actual, i128::from(expected));
    assert!(actual >= 0);
    assert_eq!(index.take_usage_delta().0, 0);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
