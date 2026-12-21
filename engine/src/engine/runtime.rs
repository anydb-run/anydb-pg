//! Engine construction and core runtime plumbing.

use core::cell::Cell;

use anydb_base::{BoundedLru, KeyspaceLayout, MetaUsageCtx};
use anydb_exec::parallel::ParallelClient;
use anydb_kv::GcPd;
use anydb_kv_proto::pdpb::ServiceMode;
use anydb_net::{PID_CORE_MAX, PID_NODE_MASK};
use anydb_plan::plan_cache::shared_plan_cache_bytes;
use anydb_runtime::{
  TrafficClass,
  runtime::{CdcOpen, compression_cfg, unique_node_id},
};
use anydb_usage::LocalMetaUsageMap;

use super::{
  plane::{
    CatalogSnapCache, IDLE_DB_CACHE_CAP, IdleDbTracker, PLAN_CACHE_BYTE_CAP, StatsTableCache,
  },
  *,
};
use crate::sql::CachedPlanEntry;

/// Maximum strong `TxIdAllocator` entries cached per core.
pub(crate) const TXID_ALLOC_CACHE_CAP: usize = 1_024;
/// Maximum weak `TxIdAllocator` handles retained for in-flight reuse per core.
pub(crate) const TXID_ALLOC_WEAK_CAP: usize = 16_384;

/// Generation tag fencing cached `TxIdAllocator` handles against drops and recreates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct TxIdScopeGen {
  pub(crate) evicted_inv_gen: Option<u64>,
  pub(crate) dropped_ts: Tso,
}

type StrongTxIdEntry<B> = (TxIdScopeGen, Rc<TxIdAllocator<B>>);
type WeakTxIdEntry<B> = (TxIdScopeGen, Weak<TxIdAllocator<B>>);

/// Bounded two-tier cache of durable write-xid allocators.
///
/// Strong references live in a bounded LRU; eviction drops an entry immediately
/// when no external `Rc` exists, or demotes a `Weak` handle while an in-flight
/// transaction still owns it so concurrent callers reuse the same allocator.
/// Each entry records [`TxIdScopeGen`] so a drop or same-name recreate never
/// reuses or falsely evicts a mismatched generation.
pub(crate) struct TxIdAllocCache<B: KvClient> {
  hot: BoundedLru<(OrgId, DatabaseId), StrongTxIdEntry<B>>,
  weak: BoundedLru<(OrgId, DatabaseId), WeakTxIdEntry<B>>,
}

impl<B: KvClient> TxIdAllocCache<B> {
  pub(crate) fn new() -> Self {
    Self::with_caps(TXID_ALLOC_CACHE_CAP, TXID_ALLOC_WEAK_CAP)
  }

  pub(crate) fn with_caps(hot_cap: usize, weak_cap: usize) -> Self {
    Self {
      hot: BoundedLru::with_capacity_clamped(hot_cap),
      weak: BoundedLru::with_capacity_clamped(weak_cap),
    }
  }

  /// Returns a live allocator matching `scope_gen`, or builds and caches one.
  pub(crate) fn get_or_insert(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    scope_gen: TxIdScopeGen,
    build: impl FnOnce() -> Rc<TxIdAllocator<B>>,
  ) -> Rc<TxIdAllocator<B>> {
    let key = (org_id, db_id);
    if let Some((entry_gen, alloc)) = self.hot.remove(&key) {
      if entry_gen == scope_gen {
        self.insert_hot(key, entry_gen, Rc::clone(&alloc));
        return alloc;
      }
      drop(alloc);
    }
    if let Some((entry_gen, weak)) = self.weak.remove(&key)
      && entry_gen == scope_gen
      && let Some(alloc) = weak.upgrade()
    {
      self.insert_hot(key, entry_gen, Rc::clone(&alloc));
      return alloc;
    }
    let alloc = build();
    self.insert_hot(key, scope_gen, Rc::clone(&alloc));
    alloc
  }

  fn insert_hot(
    &mut self,
    key: (OrgId, DatabaseId),
    scope_gen: TxIdScopeGen,
    alloc: Rc<TxIdAllocator<B>>,
  ) {
    self.weak.remove(&key);
    if let Some((old_key, (old_gen, old_alloc))) = self.hot.insert(key, (scope_gen, alloc))
      && Rc::strong_count(&old_alloc) > 1
    {
      self
        .weak
        .insert(old_key, (old_gen, Rc::downgrade(&old_alloc)));
    }
  }

  /// Removes any strong or weak handle of `(org_id, db_id)`.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    let key = (org_id, db_id);
    self.hot.remove(&key);
    self.weak.remove(&key);
  }

  /// Drops weak entries whose external strong references have all ended.
  pub(crate) fn prune_dead_weak(&mut self) {
    let _ = self
      .weak
      .remove_where(|_, (_, weak)| weak.strong_count() == 0);
  }

  #[inline]
  pub(crate) fn strong_len(&self) -> usize {
    self.hot.len()
  }

  #[inline]
  pub(crate) fn weak_len(&self) -> usize {
    self.weak.len()
  }
}

/// Optional storage planes bound to one engine context.
struct Planes<B: KvClient> {
  /// Control-plane client and keyspace on `_sys`.
  sys: Option<B>,
  /// Real TiKV transport and its PD client.
  real: Option<(TiKvTransport, Rc<PdClient>)>,
}

/// Builds the node-local schema proof and the process-unique lease owner.
///
/// The caller supplies a non-zero [`NodeId`], so the validator is always
/// available without an `unwrap` or a panic path.
fn node_proof(node_id: NodeId) -> Rc<SchemaValidator> {
  let owner_id = LeaseOwnerId::new(node_owner_raw_of(node_id));
  Rc::new(SchemaValidator::new(node_id, owner_id))
}

/// Deterministic lease owner bytes of one node identity.
///
/// The catalog's advisory reaper decodes the node id from bytes `0..4` and the
/// worker core from bytes `4..8`, so both stay in the 32-bit wire form.
fn node_owner_raw_of(node_id: NodeId) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..4].copy_from_slice(&node_id_wire(node_id).to_be_bytes());
  raw
}

/// Deterministic lease owner bytes of one worker core inside a compute node.
///
/// Core `0` matches [`node_owner_raw_of`], which is the owner recorded on
/// `SYS_NODE_LEASE`; worker cores `1..=N` carry their core index in bytes
/// `4..8` so sibling cores on the same compute node exclude each other on
/// durable advisory locks while remaining tied to the parent node's lease.
fn core_owner_raw_of(node_id: NodeId, core_id: u32) -> [u8; 16] {
  let mut raw = node_owner_raw_of(node_id);
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw
}

impl<B: KvClient> EngineCtx<B> {
  /// Bind the PostgreSQL catalog and the organization directory to distinct clients.
  pub fn from_backends(backend: B, sys: B, cfg: &AnyDbConfig) -> Result<Self> {
    Self::from_parts(
      backend,
      Planes {
        sys: Some(sys),
        real: None,
      },
      cfg,
      1,
      0,
      Rc::new(MeshLockWake::new()?),
    )
  }

  /// Builds one engine over an injected static backend.
  ///
  /// The constructor never inspects a storage enum: catalog, auto-increment,
  /// advisory locks and the timestamp source all come from `backend`. The
  /// caller owns any CDC factory or GC source and passes them to the handles
  /// that need them.
  ///
  /// # Errors
  ///
  /// Returns a catalog, auto-increment or advisory construction failure.
  pub fn from_backend(backend: B, cfg: &AnyDbConfig) -> Result<Self> {
    Self::from_backend_with_wake(backend, cfg, 1, Rc::new(MeshLockWake::new()?))
  }

  /// Builds one engine over an injected static backend with an explicit node
  /// identity and advisory release signal.
  ///
  /// Two contexts sharing one storage cluster use distinct node identities and
  /// either a shared signal (sibling cores of one process) or a fresh one (two
  /// independent compute nodes).
  ///
  /// # Errors
  ///
  /// Returns a catalog, auto-increment or advisory construction failure.
  pub fn from_backend_with_wake(
    backend: B,
    cfg: &AnyDbConfig,
    node_id: u32,
    lock_wake: Rc<MeshLockWake>,
  ) -> Result<Self> {
    Self::from_parts(
      backend,
      Planes {
        sys: None,
        real: None,
      },
      cfg,
      node_id,
      0,
      lock_wake,
    )
  }

  /// Current active KV backend.
  #[inline]
  pub fn kv_backend(&self) -> B {
    self.backend.clone()
  }

  /// Control-plane KV backend of this core.
  #[inline]
  pub fn sys_kv_backend(&self) -> B {
    self.store.sys_backend.clone()
  }

  /// Advisory release signal shared by the sibling cores of this process.
  #[inline]
  #[must_use]
  pub fn lock_wake(&self) -> Rc<MeshLockWake> {
    Rc::clone(&self.cluster.lock_wake)
  }

  /// Opens one replication backend over a required GC source.
  ///
  /// Both ports stay statically dispatched: a caller may select any
  /// [`CdcOpen`] feed body and [`GcPd`] source, while the keyspace, catalog and
  /// org directory always come from this core. The GC handle is mandatory,
  /// so a slot can never reach a safe-point call without its control plane.
  #[must_use]
  pub fn repl_backend_with<S: CdcOpen<B>, G: GcPd>(
    &self,
    org_id: u64,
    db_id: u64,
    gc: Rc<G>,
  ) -> EmbedReplBackend<B, S, G> {
    EmbedReplBackend::new(
      self.backend.clone(),
      self.store.keyspace.clone(),
      Rc::clone(&self.catalog.kv),
      org_id,
      db_id,
      gc,
    )
    .with_dir(Rc::clone(&self.catalog.dir))
  }

  /// Opens one independent system transaction on this core's storage.
  ///
  /// Used for auxiliary work such as GIN index maintenance that must become
  /// durable after the user transaction commits without joining it. The
  /// auxiliary transaction inherits the caller's statement budget so index
  /// maintenance cannot outlive the user-visible deadline.
  ///
  /// # Errors
  ///
  /// Returns the transaction-begin failure.
  pub async fn begin_aux_txn(&self, budget: TimeoutBudget) -> Result<SqlTxn<B>> {
    self.begin_aux_txn_with_owner(budget, None).await
  }

  /// Opens one independent system transaction assigned to a durable owner.
  ///
  /// # Errors
  ///
  /// Returns the transaction-begin failure.
  pub async fn begin_aux_txn_with_owner(
    &self,
    budget: TimeoutBudget,
    owner: Option<u64>,
  ) -> Result<SqlTxn<B>> {
    let cfg = SqlTxnCfg::new().with_budget(budget).with_owner(owner);
    let mut txn = SqlTxn::begin(self.backend.clone(), cfg).await?;
    self.attach_schema_validator(&mut txn);
    Ok(txn)
  }

  /// Opens one auxiliary write transaction bound to `(org_id, db_id)` with an
  /// allocated durable write transaction identifier.
  ///
  /// # Errors
  ///
  /// Returns the transaction-begin or transaction-id allocation failure.
  pub async fn begin_aux_txn_for_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    owner: Option<u64>,
  ) -> Result<SqlTxn<B>> {
    let mut txn = self.begin_aux_txn_with_owner(budget, owner).await?;
    self.attach_txid_allocator(&mut txn, org_id, db_id);
    txn.ensure_write_xid().await?;
    Ok(txn)
  }

  /// Returns this core's cached durable write-xid allocator for `(org_id, db_id)`.
  pub(crate) fn txid_allocator(&self, org_id: OrgId, db_id: DatabaseId) -> Rc<TxIdAllocator<B>> {
    let scope_gen = self.txid_scope_gen(org_id, db_id);
    let backend = self.store.sys_backend.clone();
    self
      .catalog
      .txid_alloc_map
      .borrow_mut()
      .get_or_insert(org_id, db_id, scope_gen, || {
        Rc::new(TxIdAllocator::new(backend, org_id.get(), db_id.get()))
      })
  }

  /// Binds a transaction to the durable write-xid allocator of `(org_id, db_id)`.
  pub(crate) fn attach_txid_allocator(
    &self,
    txn: &mut SqlTxn<B>,
    org_id: OrgId,
    db_id: DatabaseId,
  ) {
    txn.attach_txid_allocator(self.txid_allocator(org_id, db_id));
  }

  /// Replaces the core's plugin configuration from a Rust [`PluginSet`].
  ///
  /// # Errors
  ///
  /// Returns an error if an auto-installed plugin fails initialization.
  pub fn apply_plugin_set(&self, set: &PluginSet) -> Result<()> {
    let mut fresh = PluginRegistry::new();
    set
      .populate(&mut fresh)
      .map_err(|err| Error::Config(Box::new(err.message.to_string())))?;
    *self.plugin.reg.borrow_mut() = fresh;
    self.plugin.host.configure_from_set(set);
    Ok(())
  }

  /// Queue of dropped physical ranges awaiting safe-point destruction.
  #[inline]
  pub const fn gc_queue(&self) -> &RefCell<GcQueue> {
    &self.runtime.gc_queue
  }

  /// Assembles one context from a resolved backend and optional real planes.
  fn from_parts(
    backend: B,
    planes: Planes<B>,
    cfg: &AnyDbConfig,
    node_id: u32,
    core_id: usize,
    lock_wake: Rc<MeshLockWake>,
  ) -> Result<Self> {
    let Planes { sys, real } = planes;
    // The node identity is 32-bit; only its pid projection must be non-zero.
    if node_id & PID_NODE_MASK == 0 {
      return Err(Error::Config(Box::new(String::from(
        "node id must leave a non-zero wire node projection",
      ))));
    }
    if core_id > PID_CORE_MAX {
      return Err(Error::Config(Box::new(String::from(
        "core id must stay inside the wire core field",
      ))));
    }
    let node_id = NodeId::new(u64::from(node_id))
      .ok_or_else(|| Error::Config(Box::new(String::from("node id must be non-zero"))))?;
    let keyspace = backend.keyspace().clone();
    let sys_backend = sys.unwrap_or_else(|| backend.clone());
    // The user auto-increment cache and the identifier allocators all share the
    // control-plane keyspace, matching the online DDL executor's allocator.
    let meta_usage = MetaUsageCtx::new();
    let catalog = Rc::new(Catalog::with_meta_usage(
      backend.clone(),
      meta_usage.clone(),
    )?);
    let auto_id = Rc::new(AutoIdCache::new(bounded_auto_id(sys_backend.clone(), cfg)?));
    let sys_id = Rc::new(
      SysIdAllocator::new(TiKvAutoIdStore::new(sys_backend.clone()), cfg.autoid)
        .map_err(Error::from)?,
    );
    let real_transport = real.as_ref().map(|(transport, _)| transport.clone());
    let copr_client = real
      .is_some()
      .then(|| Rc::new(CoprClient::new(backend.clone())));
    let tso = EmbedTso::new(backend.clone());
    let (plugin_reg, plugin_host) = init_plugin_set()?;
    let schema_validator = node_proof(node_id);
    // The core id was validated against the wire core field above, so the
    // narrowing cast is exact.
    let advisory_owner = LeaseOwnerId::new(core_owner_raw_of(node_id, core_id as u32));
    let advisory = Rc::new(AdvisoryLockManager::from_shared_opt(
      Rc::clone(&catalog),
      Some(schema_validator.node_id()),
      advisory_owner,
      ADVISORY_LOCK_TTL_MS,
    ));
    let plugin = PluginPlane {
      reg: plugin_reg,
      host: plugin_host,
    };
    let catalog = CatalogPlane {
      kv: catalog,
      dir: Rc::new(RefCell::new(OrgCatalog::default())),
      acl: RefCell::new(PgAclState::default()),
      auto_id,
      sys_id,
      txid_alloc_map: RefCell::new(TxIdAllocCache::new()),
      stats_cache: StatsTableCache::new(),
      catalog_snap_cache: CatalogSnapCache::new(),
      table_store: RefCell::new(HashMap::default()),
      ddl_exec: RefCell::new(None),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
    };
    let store = StorePlane {
      sys_backend,
      real_transport,
      copr_client,
      keyspace,
      tso,
    };
    let cluster = ClusterPlane {
      core_id: Cell::new(core_id),
      advisory,
      lock_wake,
      advisory_activity: Rc::new(Notify::new()),
      session_drop_wake: Rc::new(Notify::new()),
      cluster_view: RefCell::new(ClusterViewState::default()),
      signal_li: Rc::new(RefCell::new(Vec::new())),
      activity_map: RefCell::new(HashMap::default()),
      cancel_map: RefCell::new(HashMap::default()),
      cancel_reason_map: RefCell::new(HashMap::default()),
      local_abort_hook: RefCell::new(HashMap::default()),
      peer_db_hook: RefCell::new(None),
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      revoke_committed_tso: RefCell::new(HashMap::default()),
      revoke_disconnected_tso: RefCell::new(HashMap::default()),
      revoke_gap_floor: Cell::new(0),
      revoke_gap_open: Cell::new(false),
    };
    let runtime = RuntimePlane {
      plan_cache: shared_plan_cache_bytes(PLAN_CACHE_BYTE_CAP, CachedPlanEntry::heap_bytes),
      plan_cache_gen: Cell::new(0),
      work_mem: cfg.work_mem,
      default_org_timeout: cfg.default_org_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      usage_sink: RefCell::new(None),
      local_usage: RefCell::new(LocalUsageMap::new()),
      local_meta: RefCell::new(LocalMetaUsageMap::new()),
      meta_usage,
      local_usage_tx: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      gc_queue: RefCell::new(GcQueue::new()),
      gc: None,
    };
    let lease = LeasePlane {
      schema_validator,
      applied_control_ts: Cell::new(0),
      last_node_lease_ms: Cell::new(0),
      last_node_lease_ver: Cell::new(0),
      last_node_lease_oldest: Cell::new(0),
      tso_wall_offset_ms: Cell::new(0),
      active_txn_ts: RefCell::new(HashMap::default()),
    };
    let inval = InvalPlane {
      inv_tx: RefCell::new(None),
      inv_overflow: Cell::new(false),
      db_state: RefCell::new(HashMap::default()),
      idle_db: RefCell::new(IdleDbTracker::new(IDLE_DB_CACHE_CAP)),
      org_cache: RefCell::new(org_cache::OrgAuthCache::default()),
      org_plane_li: RefCell::new(Vec::new()),
      org_interest: RefCell::new(org_interest::OrgInterestState::default()),
    };
    Ok(Self {
      node_id,
      backend,
      metric: Rc::new(RuntimeMetric::new()),
      tier2: Tier2State::new(),
      catalog,
      store,
      cluster,
      runtime,
      lease,
      inval,
      plugin,
      parallel: RefCell::new(None),
      sub_reconcile_gen: Rc::new(Cell::new(0)),
      read_row_take_fn: |_| 0,
    })
  }

  /// Installs this core's cross-core query scheduler client.
  pub fn install_parallel_client(&self, client: Rc<ParallelClient>) {
    *self.parallel.borrow_mut() = Some(client);
  }

  /// Borrows this core's cross-core query scheduler client, when present.
  #[inline]
  pub fn parallel_client(&self) -> Option<Rc<ParallelClient>> {
    self.parallel.borrow().as_ref().cloned()
  }
}

/// Builds one bounded auto-increment cache over `backend`.
fn bounded_auto_id<B: KvClient>(
  backend: B,
  cfg: &AnyDbConfig,
) -> Result<BoundedAutoIdCache<TiKvAutoIdStore<B>>> {
  BoundedAutoIdCache::new(TiKvAutoIdStore::new(backend), cfg.autoid).map_err(Error::from)
}

impl EngineCtx {
  /// Builds an engine over a real PD/TiKV cluster.
  ///
  /// Connects across all configured `pd_endpoint_li` until one responds,
  /// discovers every live store in the cluster, and installs `.with_store_li`
  /// on [`TiKvClient`] so range GC and multi-region routing cover the cluster.
  ///
  /// # Errors
  ///
  /// Returns the PD connection, keyspace resolution, store discovery, catalog
  /// or auto-increment configuration failure.
  pub async fn new_real(cfg: &AnyDbConfig) -> Result<Self> {
    Self::new_real_for_core(cfg, 0).await
  }

  /// Builds a real PD/TiKV engine bound to one worker `core_id`.
  ///
  /// Resolves `<prefix>_sys` and `<prefix>_pg` from the configured
  /// `keyspace_prefix`, matching `CoreClusterRuntime` and `anydb doctor`, and
  /// binds the engine's user and metadata planes to the PostgreSQL slot.
  /// The data plane carries the configured external resource group while the
  /// control plane carries the internal one; neither falls back to `default`.
  ///
  /// Sibling cores on the same compute node share the node-level schema
  /// proof owner while carrying distinct `core_id` bytes in their advisory
  /// lease owner, preventing mutual re-entry across worker cores.
  ///
  /// # Errors
  ///
  /// Returns an invalid keyspace prefix, the PD connection, keyspace
  /// resolution, store discovery, catalog or auto-increment configuration
  /// failure.
  pub async fn new_real_for_core(cfg: &AnyDbConfig, core_id: usize) -> Result<Self> {
    if cfg.pd_endpoint_li.is_empty() {
      return Err(Error::Config(Box::new(String::from(
        "pd_endpoint_li must not be empty",
      ))));
    }
    let policy = cfg.resource_group_policy()?;
    // Resolve the control plane and the PostgreSQL data plane from the same
    // `KeyspaceLayout` that `CoreClusterRuntime` and `anydb doctor` use, so a
    // real deployment never creates a bare `<prefix>` keyspace.
    let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
      .map_err(|err| Error::Config(Box::new(format!("invalid keyspace prefix: {err}"))))?;
    let pd = PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
      .await
      .map_err(Error::from)?;
    let compression = compression_cfg(cfg);
    let pd = Rc::new(pd);
    let transport = connect_transport(Rc::clone(&pd), compression)
      .await
      .map_err(Error::from)?
      .with_copr_cache_cfg(cfg.copr_cache_cfg());
    let sys_codec = resolve_keyspace(
      &*pd,
      &RootScope::Named(layout.sys_name()),
      cfg.auto_create_keyspace,
    )
    .await
    .map_err(Error::from)?;
    let pg_codec = resolve_keyspace(
      &*pd,
      &RootScope::Named(layout.engine_name(EngineKind::Pg)),
      cfg.auto_create_keyspace,
    )
    .await
    .map_err(Error::from)?;
    if pd.service_mode() == ServiceMode::ApiSvcMode {
      pd.set_keyspace_id(pg_codec.id().get());
      pd.refresh_tso_primary().await.map_err(Error::from)?;
    }
    transport.register_keyspace(KeyspaceSlot::Sys, sys_codec.clone());
    transport.register_keyspace(KeyspaceSlot::Engine(EngineKind::Pg), pg_codec.clone());
    let client = transport
      .client_for_slot_with(KeyspaceSlot::Engine(EngineKind::Pg), pg_codec.clone())
      .with_resource_group(policy.group(TrafficClass::External));
    let sys_client = transport
      .client_for_slot_with(KeyspaceSlot::Sys, sys_codec.clone())
      .with_resource_group(policy.group(TrafficClass::Internal));
    let node_id = match cfg.node_id {
      Some(node_id) => node_id,
      None => unique_node_id()?,
    };
    let mut engine = Self::from_parts(
      client,
      Planes {
        sys: Some(sys_client),
        real: Some((transport, Rc::clone(&pd))),
      },
      cfg,
      node_id,
      core_id,
      Rc::new(MeshLockWake::new()?),
    )?;
    engine.runtime.gc = Some(pd);
    engine.read_row_take_fn = TiKvClient::take_read_row_cnt;
    Ok(engine)
  }

  /// Real TiKV client behind this backend, when it is cluster-backed.
  pub fn tikv_client(&self) -> Option<&TiKvClient> {
    Some(&self.backend)
  }
}
