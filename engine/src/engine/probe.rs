//! White-box engine observation handle and builtin plugin initialization.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::TableId;
use anydb_catalog::{AdvisoryLockManager, Catalog};
use anydb_exec::AutoIdCache;
use anydb_pg_sysview::SequenceState;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceCodec;
use anydb_store::TableStore;
use ihash::HashMap;

use super::{EmbedTso, EngineCtx, OrgCatalog};
use crate::{
  Error, Result,
  cluster::ClusterViewState,
  plugin_host::EmbedPluginHost,
};

/// White-box observation handle over one engine's planes.
pub struct EngineProbe<'a, B: KvStore + Clone + 'static> {
  /// Resident catalog bound to this core.
  pub kv: &'a Rc<Catalog<B>>,
  /// Lazily loaded per-database catalog view of this core.
  pub dir: &'a Rc<RefCell<OrgCatalog>>,
  /// Per-core auto-increment windows.
  pub auto_id: &'a Rc<AutoIdCache<B>>,
  /// Resolved keyspace.
  pub keyspace: &'a KeyspaceCodec,
  /// Timestamp source of this core.
  pub tso: &'a EmbedTso<B>,
  /// Advisory-lease manager of this core.
  pub advisory: &'a Rc<AdvisoryLockManager<B>>,
  /// Per-core replay buffer of reserved sequence values.
  pub sequence: &'a Rc<RefCell<SequenceState>>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: &'a RefCell<ClusterViewState>,
  /// Extension registry of this core.
  pub plugin_reg: &'a Rc<RefCell<PluginRegistry>>,
  /// Table stores opened by DDL and DML of this core.
  pub table_store: &'a RefCell<HashMap<TableId, TableStore>>,
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Projects the observed handles of this engine's planes.
  pub fn probe(&self) -> EngineProbe<'_, B> {
    EngineProbe {
      kv: &self.catalog.kv,
      dir: &self.catalog.dir,
      auto_id: &self.catalog.auto_id,
      keyspace: &self.store.keyspace,
      tso: &self.store.tso,
      advisory: &self.cluster.advisory,
      sequence: &self.catalog.sequence,
      cluster_view: &self.cluster.cluster_view,
      plugin_reg: &self.plugin.reg,
      table_store: &self.catalog.table_store,
    }
  }
}

/// Registry and lifecycle host of the builtin plugin set.
type PluginPair = (Rc<RefCell<PluginRegistry>>, Rc<EmbedPluginHost>);

/// Builds the builtin plugin registry and host of one core.
///
/// # Errors
///
/// Returns a configuration failure when an auto-installed plugin cannot be
/// registered; a silently empty registry would hide the broken builtin set.
pub(in crate::engine) fn init_plugin_set() -> Result<PluginPair> {
  let set = builtin_plugin_set();
  let mut reg = PluginRegistry::new();
  let host = EmbedPluginHost::new();
  host.configure_from_set(&set);
  set
    .populate(&mut reg)
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok((Rc::new(RefCell::new(reg)), Rc::new(host)))
}
