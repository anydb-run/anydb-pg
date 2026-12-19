//! Per-process engine instance and the `N + 1` core topology.

use anydb_kv::GcCoordinator;
use cdc::CatalogFeed;
mod builder;
mod cdc;
mod index_recovery;
pub mod infra;
mod renew;
mod session;
mod sidecar_calibration;
mod topology;
mod watch;

use core::cell::{Cell, RefCell};
use std::{
  collections::VecDeque,
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, Error as BaseError, LeaseOwnerId, TimeoutBudget, Tso, UsageSlice};
use anydb_catalog::{CatalogInvalidation, DatabaseMeta};
use anydb_cdc::{InvalidationKey, WatchEvent, WatchKind, WatchPayload};
use anydb_ddl::{GcAdvance, GcQueue, GcRun};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity, UsageSinkSpi};
use anydb_kv::{GcPd, KvClient, PdClient, TiKvClient};
use anydb_org::{OrgMeta, OrgRole};
use anydb_pg_proto::PgResult;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_usage::{
  TiKvUsageStore, UsageCollector, UsageRollup, UsageSender, UsageSink, channel_pair,
};
use hio::{
  chan::{AsyncRx, MAsyncTx, mpmc, mpsc},
  spawn_local,
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_mesh::{MeshError, MeshSpscMatrix};
use hio_sync::AbortSource;
pub use session::{SessionHandle, own_output};
use topology::{CONTROL_RING_CAP, MESH_RING_CAP, USAGE_RING_CAP, usage_flush_budget};
pub use topology::{
  InvalidationRx, run_topology, run_topology_with_boot, run_topology_with_plugin_set,
  run_topology_with_plugin_set_and_usage,
};

/// One pinned core of the instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreSpec {
  /// Dense core index; zero is the Infra core.
  pub idx: usize,
  /// Logical CPU the core pins to.
  pub cpu_id: u16,
}

impl CoreSpec {
  /// Whether this is the dedicated Infra/CDC/GC core.
  #[inline]
  pub const fn is_infra(self) -> bool {
    self.idx == 0
  }
}

/// Role of one pinned core in the `N + 1` topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreRole {
  /// Dedicated Infra / CDC / GC core.
  Infra,
  /// SQL worker core.
  Sql,
}

/// Boot record of one pinned core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreBoot {
  /// Dense core index; zero is the Infra core.
  pub core_idx: usize,
  /// Logical CPU the core pinned to.
  pub cpu_id: u16,
  /// Whether `pin_verify` accepted the affinity of this thread.
  pub pinned: bool,
  /// Core role.
  pub role: CoreRole,
}

/// Bounded deadline granted to one Infra-core control RPC.
const INFRA_RPC_TIMEOUT_MS: u64 = 5_000;

/// Builds the bounded budget of one Infra-core control RPC.
fn infra_rpc_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(INFRA_RPC_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Engine boot and plugin wiring of one topology run.
pub struct TopologyRuntime<'a, Boot> {
  /// Plugin set applied to every SQL worker core.
  pub plugin_set: &'a PluginSet,
  /// Optional usage mirror of the Infra ring.
  pub usage_mirror: Option<UsageSender>,
  /// Per-core engine factory.
  pub boot: Boot,
}

use crate::{
  auth::{PgOrgAuth, auth_diag, session_identity},
  engine::{
    EngineCtx, NodeCoreSlot, RuntimeInvalidation, StorageTransitionBatch, StorageTransitionRx,
    drain_storage_rx,
  },
  sql::{pinned, util::unix_now_ms},
};

/// Org created for an embedded instance that starts from an empty cluster.
pub const DEFAULT_ORG: &str = anydb_org::DEFAULT_ORG;
/// Lease TTL granted to the active GC coordinator core (in milliseconds).
pub(crate) const GC_LEASE_TTL_MS: u64 = 60_000;
/// Safety-point barrier TTL passed to `GcAdvance`, in seconds.
///
/// PD interprets the barrier lease in seconds, so the value must not carry the
/// millisecond TTL of the local `SYS_GC_LEASE` row.
pub(crate) const GC_ADVANCE_TTL_SEC: i64 = 60;
/// Minimum interval between GC lease renewal and safe-point drain ticks.
pub(crate) const GC_LEASE_RENEW_INTERVAL_MS: u64 = 20_000;
/// Database created for an embedded instance.
pub const DEFAULT_DATABASE: &str = "anydb";
/// PostgreSQL maintenance database expected by upstream clients and admin tools.
pub const DEFAULT_PG_DATABASE: &str = "postgres";
/// Compatibility database expected by upstream PostgreSQL fuzz drivers.
pub const DEFAULT_TEST_DATABASE: &str = "test";
/// Login role created for an embedded instance.
pub const DEFAULT_ROLE: &str = "anydb";
/// Interval between retention prunes of the in-memory usage rollup.
pub(crate) const USAGE_PRUNE_INTERVAL_MS: u64 = 60_000;

/// Worker request forwarded to the Infra core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReq {
  /// Worker core that submitted the request.
  pub worker: u32,
  /// Request family: 1 starts a subscription, 2 stops one, 3 queues GC.
  pub kind: u8,
  /// Org of the request.
  pub org_id: u64,
  /// Database of the request.
  pub db_id: u64,
  /// Monotonic request sequence of the worker.
  pub seq: u64,
}

thread_local! {
  /// Whether the calling reactor already owns the process Infra core.
  static INFRA_SLOT: Cell<bool> = const { Cell::new(false) };
}

/// Releases the reactor-local singleton slot when the instance is dropped.
struct SingletonGuard;

impl SingletonGuard {
  fn acquire() -> Result<Self> {
    INFRA_SLOT.with(|taken| {
      if taken.get() {
        return Err(Error::DuplicateInstance);
      }
      taken.set(true);
      Ok(Self)
    })
  }
}

impl Drop for SingletonGuard {
  fn drop(&mut self) {
    INFRA_SLOT.with(|taken| taken.set(false));
  }
}

/// Embedded engine instance owning the Infra core and the SQL worker topology.
///
/// The backend, the CDC feed body and the GC source are static generics with
/// production defaults, so a boot path may inject the simulator or a recording
/// source without naming any storage enum.
pub struct AnyDbInstance<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed, G: GcPd = PdClient> {
  cfg: AnyDbConfig,
  core_li: Vec<CoreSpec>,
  engine: Rc<EngineCtx<B>>,
  /// Registration guard of this core in the node watermark registry.
  _node_core_slot: NodeCoreSlot,
  auth: PgOrgAuth<B>,
  default_auth: SessionIdentity,
  default_bypass_rls: bool,
  /// Directed invalidation mesh of the Infra core.
  watch: MeshSpscMatrix<WatchEvent>,
  /// One cache fence and at most one batch of revocations per slow worker.
  watch_dirty_li: Vec<VecDeque<(InvalidationKey, Tso)>>,
  /// Number of invalidation messages the Infra core published.
  invalidation_cnt: u64,
  /// Worker sink of this instance's own usage ring.
  usage_sink: UsageSink,
  /// Collector that folds worker slices into the persistent usage rollup.
  usage_collector: UsageCollector,
  /// Exact storage transitions emitted by committed business transactions.
  storage_rx: StorageTransitionRx,
  /// TiKV-backed usage store of this instance.
  usage_store: TiKvUsageStore<B>,
  /// Cross-engine usage rollup served by `/v1/usage`.
  usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Cancellation source bounding each usage flush.
  usage_abort: AbortSource,
  /// Cancellation source stopping the background advisory-lease renewal.
  advisory_abort: AbortSource,
  /// Cancellation source stopping the background index recovery task.
  ddl_abort: AbortSource,
  /// Cancellation source stopping the background sidecar calibration task.
  sidecar_abort: AbortSource,
  control_tx: MAsyncTx<mpsc::Ring<WorkerReq>>,
  control_rx: AsyncRx<mpsc::Ring<WorkerReq>>,
  /// Mandatory catalog CDC feed of the Infra core.
  cdc: cdc::CatalogFeed<S>,
  /// Mandatory GC control-plane source of this instance.
  gc: Rc<G>,
  /// Monotonic lease epoch held by the embedded coordinator.
  gc_lease_epoch: u64,
  /// Streaming cursor retained across SSI epoch GC ticks.
  gc_ssi_cursor: infra::SsiGcCursor,
  /// Process-unique GC lease holder nonce.
  gc_owner_id: LeaseOwnerId,
  /// Last timestamp (ms) when GC lease acquisition/drain ran.
  last_gc_ms: u64,
  shutdown: bool,
  _guard: SingletonGuard,
}

impl AnyDbInstance<TiKvClient, GrpcFeed, PdClient> {
  /// Starts a fluent builder for customizing plugins and native C-ABI search paths.
  #[must_use]
  pub fn builder(cfg: AnyDbConfig) -> AnyDbBuilder {
    AnyDbBuilder::new(cfg)
  }

  /// Creates the instance from `cfg` over the configured PD/TiKV cluster.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog or watcher failure. A second
  /// live instance in the same process reports [`Error::DuplicateInstance`].
  pub async fn new(cfg: AnyDbConfig) -> Result<Self> {
    pinned(|| Self::builder(cfg).build()).await
  }

  /// Boots an embedded instance applying `plugin_set` during engine initialization.
  async fn build_with_plugin_set(cfg: AnyDbConfig, plugin_set: &PluginSet) -> Result<Self> {
    let cfg = cfg.validate()?;
    let engine = pinned(|| EngineCtx::new_real(&cfg)).await?;
    // Capture the feed start before any database is loaded lazily, so an
    // object event committed between boot and the first load is replayed.
    let cdc_start_ts = Tso::new(engine.store.tso.tso().await?);
    let gc = engine.runtime.gc.clone().ok_or_else(|| {
      Error::RealCluster(Box::new(String::from("PD GC control plane is unavailable")))
    })?;
    pinned(|| Self::from_engine(cfg.into_inner(), engine, plugin_set, cdc_start_ts, gc)).await
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> AnyDbInstance<B, S, G> {
  /// Boots an embedded instance over an already built static engine.
  ///
  /// The caller owns engine construction, so an injected backend never has to
  /// be expressed as a storage enum. The GC source is injected the same way.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure. A
  /// second live instance in the same process reports
  /// [`Error::DuplicateInstance`].
  pub async fn from_engine(
    cfg: AnyDbConfig,
    engine: EngineCtx<B>,
    plugin_set: &PluginSet,
    cdc_start_ts: Tso,
    gc: Rc<G>,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    let cfg = cfg.validate()?;
    let guard = SingletonGuard::acquire()?;
    let core_li = select_core_li(&cfg)?;
    engine.apply_plugin_set(plugin_set)?;
    let node_core_slot = engine.register_applied_control_watermark();
    let engine = Rc::new(engine);
    let (org, database, role) = pinned(|| {
      engine.seed(
        DEFAULT_ORG,
        DEFAULT_DATABASE,
        DEFAULT_ROLE,
        cfg.default_org_timeout,
      )
    })
    .await?;
    // Standard PostgreSQL tools and upstream fuzzers expect `/postgres` and
    // `/test` alongside the default org database.
    pinned(|| engine.ensure_database(org.org_id, DEFAULT_PG_DATABASE, role.role_id)).await?;
    pinned(|| engine.ensure_database(org.org_id, DEFAULT_TEST_DATABASE, role.role_id)).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(DEFAULT_ORG))?;
    let default_auth = session_auth(&org, &database, &role);
    let default_bypass_rls = role.bypass_rls;
    let watch = MeshSpscMatrix::new(core_li.len(), MESH_RING_CAP)?;
    let watch_dirty_li = vec![VecDeque::new(); core_li.len()];
    let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
    let usage_sink = usage_sender.sink();
    engine.set_usage_sink(usage_sink.clone());
    let (storage_tx, storage_rx) = mpmc::bounded_async::<StorageTransitionBatch>(USAGE_RING_CAP);
    engine.set_storage_transition_tx(storage_tx);
    let cdc = CatalogFeed::open(&engine, cdc_start_ts, cdc_start_ts)?;
    let usage_store = engine.usage_store()?;
    let usage_abort = AbortSource::new();
    let usage_token = usage_abort.token();
    let writer = pinned(|| {
      usage_store.register_writer(
        EngineKind::Pg,
        engine.node_id.get(),
        usage_flush_budget(),
        &usage_token,
      )
    })
    .await?;
    let usage_collector = usage_receiver.into_metered(writer);
    let (control_tx, control_rx) = mpsc::bounded_async(CONTROL_RING_CAP);
    // Advisory leases outlive individual statements, so this core renews them
    // on the engine lifecycle instead of only at statement boundaries.
    let advisory_abort = AbortSource::new();
    {
      let renew_engine = Rc::clone(&engine);
      let renew_stop = advisory_abort.token();
      spawn_local(renew::run_advisory_renewal(renew_engine, async move {
        renew_stop.aborted().await
      }));
    }
    let ddl_abort = AbortSource::new();
    {
      let recovery_engine = Rc::clone(&engine);
      let recovery_stop = ddl_abort.token();
      spawn_local(pinned(|| {
        index_recovery::run(recovery_engine, recovery_stop)
      }));
    }
    let sidecar_abort = AbortSource::new();
    {
      let sidecar_engine = Rc::clone(&engine);
      let sidecar_stop = sidecar_abort.token();
      spawn_local(pinned(|| {
        sidecar_calibration::run(sidecar_engine, sidecar_stop)
      }));
    }
    Ok(Self {
      cfg: cfg.into_inner(),
      core_li,
      engine,
      _node_core_slot: node_core_slot,
      auth,
      default_auth,
      default_bypass_rls,
      watch,
      watch_dirty_li,
      invalidation_cnt: 0,
      usage_sink,
      usage_collector,
      storage_rx,
      usage_store,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      usage_abort,
      advisory_abort,
      ddl_abort,
      sidecar_abort,
      control_tx,
      control_rx,
      cdc,
      gc,
      gc_lease_epoch: 1,
      gc_ssi_cursor: infra::SsiGcCursor::default(),
      gc_owner_id: LeaseOwnerId::generate()
        .map_err(|err| Error::Runtime(Box::new(err.to_string())))?,
      last_gc_ms: 0,
      shutdown: false,
      _guard: guard,
    })
  }

  /// Effective configuration.
  #[inline]
  pub const fn config(&self) -> &AnyDbConfig {
    &self.cfg
  }

  /// Pinned cores in dense order; index zero is the Infra core.
  #[inline]
  pub fn core_li(&self) -> &[CoreSpec] {
    &self.core_li
  }

  /// Number of SQL worker cores.
  #[inline]
  pub const fn worker_core_cnt(&self) -> usize {
    self.cfg.worker_core_cnt
  }

  /// Total core count, including the Infra core.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.core_li.len()
  }

  /// The one dedicated Infra/CDC/GC core.
  #[inline]
  pub fn infra_core(&self) -> CoreSpec {
    self.core_li[0]
  }

  /// SQL worker cores in dense order.
  pub fn worker_core_li(&self) -> impl Iterator<Item = CoreSpec> + '_ {
    self.core_li.iter().copied().filter(|core| !core.is_infra())
  }

  /// Auth resolver of this instance.
  #[inline]
  pub const fn auth(&self) -> &PgOrgAuth<B> {
    &self.auth
  }

  /// Engine context of this instance.
  #[inline]
  pub fn engine(&self) -> &EngineCtx<B> {
    &self.engine
  }

  /// Shared engine handle used to open sessions and core servers.
  #[inline]
  pub fn engine_handle(&self) -> Rc<EngineCtx<B>> {
    Rc::clone(&self.engine)
  }

  /// Opens an embedded session for the default login.
  ///
  /// # Errors
  ///
  /// Returns the session construction failure.
  pub fn session(&self) -> Result<SessionHandle<B>> {
    Ok(SessionHandle::new(
      Rc::clone(&self.engine),
      self.default_auth.clone(),
      self.default_bypass_rls,
    ))
  }

  /// Opens an embedded session for an explicit org, database and role.
  /// Returns the lookup failure of an unknown org or role.
  pub async fn session_as(
    &mut self,
    org: &str,
    database: &str,
    role: &str,
  ) -> PgResult<SessionHandle<B>> {
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: role,
      database_name: database,
      org_hint: Some(org),
      sni_host: None,
      is_tls: false,
      default_org: Some(DEFAULT_ORG),
    };
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = self
      .auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await
      .map_err(auth_diag)?;
    // The wire layer rejects the verifier-less placeholder as `28P01`; an
    // embedded session has no handshake, so it must fail closed here.
    if lookup.identity.role_id.get() == 0 {
      return Err(auth_diag(BaseError::Auth));
    }
    let admitted = self
      .engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await?;
    Ok(SessionHandle::admitted(
      Rc::clone(&self.engine),
      lookup.identity,
      lookup.bypass_rls,
      admitted,
    ))
  }

  /// Stops accepting work, flushes pending usage slices and releases the singleton slot.
  ///
  /// # Errors
  ///
  /// Returns any final usage persistence error.
  pub async fn shutdown(mut self) -> Result<()> {
    self.flush_shutdown().await?;
    Ok(())
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> Drop for AnyDbInstance<B, S, G> {
  fn drop(&mut self) {
    // Embedded sessions can outlive the instance owning the receiver.
    self.engine.runtime.usage_sink.borrow_mut().take();
    self.usage_abort.abort();
    self.advisory_abort.abort();
    self.ddl_abort.abort();
    self.sidecar_abort.abort();
    self.cdc.abort();
  }
}

/// Builds the immutable facts of one seeded session.
pub use builder::AnyDbBuilder;
use builder::{select_core_li, session_auth};
