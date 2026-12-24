//! Pinned `N + 1` topology over simulator engines.

use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_mock_kv::spi::ScopedMemKvStore;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::run_topology_with_boot;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use anydb_pg_engine::run_topology_unpinned_with_boot;
use anydb_pg_engine::{
  AnyDbConfig, CoreBoot, EngineCtx, Error, Result, TopologyRuntime, cdc_feed::BackgroundCdcFeed,
  instance::InvalidationRx,
};
use anydb_plugin_core::PluginSet;
use anydb_rel_sys::GlobalAllocRow;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use hio_chan::{MAsyncRx, mpmc};

use crate::support::mock_engine;

/// Type of the simulator client used by the topology.
type SimClient = ScopedMemKvStore;

/// Runs the pinned topology over simulator engines.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_mock_topology<W, Fut>(
  cfg: AnyDbConfig,
  stop: &MAsyncRx<mpmc::Null>,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx<SimClient>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugin_set = PluginSet::new();
  let rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg, core| async move {
      let engine = mock_engine(&cfg)?;
      if core > 1 {
        let mask = EngineMask::one(EngineId::PG).unwrap_or(EngineMask::ALL);
        engine
          .tenant_plane()
          .bootstrap_root(mask)
          .await
          .map_err(|err| Error::Config(Box::new(err.to_string())))?;
        let mut txn = engine
          .rel_catalog()
          .begin(
            TenantId::ROOT,
            DatabaseId::new(0),
            SchemaId::new(0),
            GlobalAllocRow::TABLE,
          )
          .await
          .map_err(|err| Error::Config(Box::new(err.to_string())))?;
        GlobalAllocRow::put(
          &mut txn,
          &GlobalAllocRow {
            category: 1,
            next_id: 1_000 * u64::try_from(core).unwrap_or(2),
          },
        )
        .await
        .map_err(|err| Error::Config(Box::new(err.to_string())))?;
        txn
          .commit()
          .await
          .map_err(|err| Error::Config(Box::new(err.to_string())))?;
      }
      Ok(engine)
    },
  };
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  {
    run_topology_unpinned_with_boot::<SimClient, BackgroundCdcFeed, _, _, _, _>(
      cfg, rt, stop, source, worker,
    )
  }
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  {
    run_topology_with_boot::<SimClient, BackgroundCdcFeed, _, _, _, _>(
      cfg, rt, stop, source, worker,
    )
  }
}
