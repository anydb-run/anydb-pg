//! Infra-core single-leader lease drives durable usage retention sweeps.

mod support;
#[allow(dead_code)]
#[path = "support/shared_mock.rs"]
mod shared_mock;

use std::{error, rc::Rc, time::Duration};

use anydb_base::{
  DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_catalog::CatalogInvalidation;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EngineCtx, TopologyRuntime, instance::InvalidationRx, run_topology_with_boot,
};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_kv::KeyspaceCodec;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, CdcFeedSpi, CdcOpen, Result as RuntimeResult, RuntimeCdcFeed,
};
use anydb_usage::{
  HOUR_MS, StorageObject, StorageTransition, TiKvUsageStore, UsageOwner, UsageStore, UsageTarget,
  channel_pair, table_range,
};
use hio::{MockRuntime, chan::mpmc, time::sleep};
use hio_sync::AbortSource;
use shared_mock::SharedMockClient;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Idle CDC body: the sweep test does not need catalog invalidation events.
struct SharedCdcFeed;

impl CdcFeedSpi for SharedCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(None)
  }

  fn abort(&mut self) {}
}

impl CdcOpen<SharedMockClient> for SharedCdcFeed {
  fn open(
    _client: &SharedMockClient,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

#[test]
fn infra_lease_sweeps_expired_usage_ledgers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (_close, stop) = mpmc::null_async();
    let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      usage_hourly_retention_day: 0,
      ..AnyDbConfig::default()
    };
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let seed_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let seed_store =
      TiKvUsageStore::new(seed_client.clone()).with_engine(EngineKind::Pg, seed_client);
    let old_hour = anydb_base::now_ms() / HOUR_MS;
    let base_hour = old_hour.saturating_sub(6);
    cluster.set_physical_ms(base_hour * HOUR_MS);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let writer = seed_store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_metered(writer);
    let owner = UsageOwner {
      org_id: OrgId::new(5),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(6),
      user_id: Some(UserId::new(1)),
    };
    let mut prev = 0_u64;
    for hour in base_hour..old_hour {
      let next = prev + 100;
      collector.storage.record(StorageTransition {
        at_ms: hour * HOUR_MS + 500,
        before: (prev != 0).then_some(StorageObject { owner, byte: prev }),
        after: Some(StorageObject { owner, byte: next }),
      })?;
      let mut slice = UsageSlice::new(
        EngineKind::Pg,
        1,
        OrgId::new(5),
        DatabaseId::new(6),
        RoleId::new(7),
      );
      slice.user_id = 1;
      slice.cpu_ns = 10;
      slice.window_start_ms = hour * HOUR_MS;
      collector.ingest(slice);
      prev = next;
    }
    collector.storage.advance(old_hour * HOUR_MS)?;
    cluster.set_physical_ms(old_hour * HOUR_MS);
    collector
      .flush_metered(&seed_store, budget, &abort, |_| {})
      .await?;

    let plugin_set = PluginSet::new();
    let shared_client = SharedMockClient::new(cluster.clone(), codec.clone());
    let boot = move |cfg: AnyDbConfig, _core: usize| {
      let client = shared_client.clone();
      async move { EngineCtx::from_backend(client, &cfg) }
    };
    let worker = |_worker: usize, _engine: Rc<EngineCtx<SharedMockClient>>, _inv: InvalidationRx| async move {
      sleep(Duration::from_millis(80)).await;
      Ok::<(), String>(())
    };
    run_topology_with_boot::<SharedMockClient, SharedCdcFeed, _, _, _, _>(
      cfg,
      TopologyRuntime {
        plugin_set: &plugin_set,
        usage_mirror: None,
        boot,
      },
      &stop,
      &src_rx,
      worker,
    )?;

    let check_client = MockTiKvClient::new(cluster.clone(), codec);
    let check_store =
      TiKvUsageStore::new(check_client.clone()).with_engine(EngineKind::Pg, check_client);
    let cpu_rows = check_store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(anydb_usage::SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(cpu_rows.is_empty(), "expired CPU ledger rows must be swept");
    assert!(
      check_store
        .active_org_li(0, old_hour.saturating_add(2), budget, &abort)
        .await?
        .is_empty(),
      "expired activity markers must be swept"
    );
    let opening = check_store.storage_opening(owner, old_hour, budget, &abort).await?;
    assert_eq!(opening.opening_byte, 600);
    assert_eq!(opening.confirmed_until_hour, old_hour);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
