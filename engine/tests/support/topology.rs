//! Pinned `N + 1` topology over simulator engines.

use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  CoreBoot, EngineCtx, TopologyRuntime, instance::InvalidationRx, run_topology_with_boot,
};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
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
) -> anydb_runtime::Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx<SimClient>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugin_set = PluginSet::new();
  run_topology_with_boot::<SimClient, MockCdcFeed, _, _, _, _>(
    cfg,
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: |cfg, _core| async move { mock_engine(&cfg) },
    },
    stop,
    source,
    worker,
  )
}
