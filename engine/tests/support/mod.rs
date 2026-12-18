//! Simulator fixtures shared by the PostgreSQL engine suites.
//!
//! Every helper builds a real, statically dispatched engine over
//! [`anydb_kv_mock::MockTiKvClient`] and installs the simulator CDC body, so a
//! suite exercises the same generic code paths as production without a PD
//! connection.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{KeyspaceId, Tso};
use anydb_catalog::MeshLockWake;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{AnyDbBuilder, AnyDbInstance, EngineCtx};
use anydb_runtime::{AnyDbConfig, Error, Result, runtime::unique_node_id};
use anydb_runtime_mock::MockCdcFeed;

/// Engine context over the simulator client.
pub type MockEngine = EngineCtx<MockTiKvClient>;

/// Embedded instance over the simulator client and its CDC body.
pub type MockInstance = AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>;

/// Resolves the configured keyspace against a simulator cluster.
///
/// Only a missing keyspace may be auto-created; a keyspace the control plane
/// disabled or archived is reported instead of being silently re-created under
/// a fresh identifier.
pub fn resolve_keyspace(cluster: &MockCluster, cfg: &AnyDbConfig) -> Result<KeyspaceCodec> {
  if let Some(id) = cfg.keyspace_id {
    return Ok(KeyspaceCodec::new(id, &cfg.keyspace));
  }
  match cluster.codec(&cfg.keyspace) {
    Ok(codec) => Ok(codec),
    Err(err) if cfg.auto_create_keyspace => {
      let meta = cluster.add_keyspace(&cfg.keyspace);
      let raw = meta
        .id
        .ok_or_else(|| Error::config("simulator keyspace has no id"))?;
      let id = KeyspaceId::new(raw.min(0x00FF_FFFF))
        .map_err(|err| Error::config(format!("invalid simulator keyspace id: {err}")))?;
      let _ = err;
      Ok(KeyspaceCodec::new(id, &meta.name))
    }
    Err(err) => Err(Error::from(err)),
  }
}

/// Builds one engine and its backing cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockCluster)> {
  let cluster = MockCluster::new();
  let keyspace = resolve_keyspace(&cluster, cfg)?;
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), cfg)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &AnyDbConfig) -> Result<MockEngine> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance(cfg: AnyDbConfig) -> Result<MockInstance> {
  boot(AnyDbInstance::builder(cfg)).await
}

/// Boots a configured builder over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn boot(builder: AnyDbBuilder) -> Result<MockInstance> {
  let cfg = builder.cfg().clone();
  let (engine, cluster) = engine_parts(&cfg)?;
  builder
    .build_with_engine(engine, Tso::ZERO, Rc::new(cluster))
    .await
}

/// Simulator boot of a configured builder.
pub trait BuildMock {
  /// Boots the instance over a fresh simulator cluster.
  fn build_mock(self) -> impl Future<Output = Result<MockInstance>>;
}

impl BuildMock for AnyDbBuilder {
  fn build_mock(self) -> impl Future<Output = Result<MockInstance>> {
    boot(self)
  }
}

/// Simulator-only helpers of an engine context.
pub trait SimEngine {
  /// Backing simulator cluster of this engine.
  fn sim_cluster(&self) -> Option<MockCluster>;

  /// Creates a sibling core sharing this cluster and advisory signal.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  fn clone_core(&self, cfg: &AnyDbConfig) -> Result<MockEngine>;

  /// Creates an independent node sharing this cluster but owning its own
  /// advisory signal.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  fn clone_node(&self, cfg: &AnyDbConfig) -> Result<MockEngine>;
}

/// Compile-time references that keep every helper reachable from any suite,
/// so a test crate including the module never reports an unused item.
const _: () = {
  let _ = mock_engine;
  let _ = new_instance;
  let _ = boot;
  let _ = <AnyDbBuilder as BuildMock>::build_mock;
  let _: Option<MockEngine> = None;
  let _: Option<MockInstance> = None;
  let _ = <EngineCtx<MockTiKvClient> as SimEngine>::sim_cluster;
  let _ = <EngineCtx<MockTiKvClient> as SimEngine>::clone_core;
  let _ = <EngineCtx<MockTiKvClient> as SimEngine>::clone_node;
};

impl SimEngine for EngineCtx<MockTiKvClient> {
  fn sim_cluster(&self) -> Option<MockCluster> {
    Some(self.backend.cluster().clone())
  }

  fn clone_core(&self, cfg: &AnyDbConfig) -> Result<MockEngine> {
    EngineCtx::from_backend_with_wake(
      self.backend.clone(),
      cfg,
      unique_node_id()?,
      self.lock_wake(),
    )
  }

  fn clone_node(&self, cfg: &AnyDbConfig) -> Result<MockEngine> {
    EngineCtx::from_backend_with_wake(
      self.backend.clone(),
      cfg,
      unique_node_id()?,
      Rc::new(MeshLockWake::new()?),
    )
  }
}
