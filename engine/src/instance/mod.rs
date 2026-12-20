//! Per-process engine instance and the `N + 1` core topology.

use core::future::Future;

use anydb_kv::GcCoordinator;
use cdc::CatalogFeed;
mod builder;
mod cdc;
mod copr_cache;
mod gc_maint;
mod index_recovery;
pub mod infra;
mod renew;
mod session;
mod sidecar_calibration;
pub mod topology;
mod watch;

use core::cell::{Cell, RefCell};
use std::{
  collections::VecDeque,
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, Error as BaseError, LeaseOwnerId, TimeoutBudget, Tso, UsageSlice};
use anydb_catalog::{CatalogInvalidation, DatabaseMeta, NodeLease};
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
use ihash::HashMap;
use infra::{CoreClient, CoreSnapshotState};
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
  /// Low-frequency GC lease state and resumable cleanup cursors.
  gc_maint: gc_maint::MaintCursorState,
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
    pinned(|| engine.init_default_cpu_groups()).await?;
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
    let usage_collector = usage_receiver.into_billing_collector(engine.node_id.get());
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
      gc_maint: gc_maint::MaintCursorState::default(),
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

type CoreSnapshotMap = HashMap<usize, CoreSnapshotState>;

thread_local! {
  static CORE_CLIENT_MAP: RefCell<HashMap<usize, CoreClient>> = RefCell::new(HashMap::default());
  static CORE_SNAPSHOT_MAP: RefCell<CoreSnapshotMap> = RefCell::new(HashMap::default());
  static STANDALONE_GEN_MAP: RefCell<HashMap<usize, u64>> = RefCell::new(HashMap::default());
  static STANDALONE_LEASE_MAP: RefCell<HashMap<usize, NodeLease>> = RefCell::new(HashMap::default());
  static NEXT_SNAPSHOT_SEQ: Cell<u64> = const { Cell::new(1) };
}

#[inline]
pub(crate) fn engine_key_of<B: KvClient>(engine: &EngineCtx<B>) -> usize {
  Rc::as_ptr(&engine.lease.schema_validator) as usize
}

#[inline]
fn min_nonzero(left: u64, right: u64) -> Option<u64> {
  match (left != 0, right != 0) {
    (true, true) => Some(left.min(right)),
    (true, false) => Some(left),
    (false, true) => Some(right),
    (false, false) => None,
  }
}

/// Allocates a snapshot registration id disjoint from 32-bit backend pids.
pub(crate) fn next_snapshot_reg_id(core_id: u64) -> u64 {
  let seq = NEXT_SNAPSHOT_SEQ.with(|cell| {
    let id = cell.get();
    cell.set(id.saturating_add(1));
    id
  });
  (1_u64 << 63) | ((core_id & 0x7fff) << 48) | (seq & 0x0000_ffff_ffff_ffff)
}

fn notify_snapshot_min(engine_key: usize, min_ts: u64) {
  CORE_CLIENT_MAP.with(|map| {
    if let Some(client) = map.borrow_mut().get_mut(&engine_key) {
      client.set_snapshot_min(min_ts);
    }
  });
}

/// Registers one active serializable snapshot for one engine client.
pub(crate) fn register_node_snapshot(engine_key: usize, reg_id: u64, start_ts: u64) {
  let min_ts = CORE_SNAPSHOT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    map
      .entry(engine_key)
      .or_insert_with(|| CoreSnapshotState::new(false))
      .insert(reg_id, start_ts)
  });
  notify_snapshot_min(engine_key, min_ts);
}

/// Releases one snapshot registration of one engine client.
pub(crate) fn release_node_snapshot(engine_key: usize, reg_id: u64) {
  let min_ts = CORE_SNAPSHOT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let state = map.get_mut(&engine_key)?;
    let min_ts = state.remove(reg_id)?;
    if state.is_empty() && !state.bound {
      map.remove(&engine_key);
    }
    Some(min_ts)
  });
  if let Some(min_ts) = min_ts {
    notify_snapshot_min(engine_key, min_ts);
  }
}

/// Adapts `SsiSnapshotProof::Drop` to release a snapshot entry by `engine_key`.
pub(crate) fn release_node_snapshot_proof(_node_id: u64, engine_key: u64, reg_id: u64) {
  release_node_snapshot(engine_key as usize, reg_id);
}

/// Oldest active snapshot registered for one engine client.
pub(crate) fn node_oldest_snapshot_ts(engine_key: usize) -> Option<u64> {
  let client_oldest = CORE_CLIENT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let client = map.get_mut(&engine_key)?;
    match client {
      CoreClient::Infra(infra) => Some(infra.coord.borrow().oldest_snapshot_ts()),
      CoreClient::Worker(worker) => {
        worker.drain_summary();
        let summary_oldest = worker
          .last_summary
          .map_or(0, |summary| summary.oldest_snapshot_ts);
        Some(min_nonzero(summary_oldest, worker.local_snapshot_min))
      }
      CoreClient::Local(local) => {
        Some((local.local_snapshot_min != 0).then_some(local.local_snapshot_min))
      }
    }
  });
  if let Some(oldest) = client_oldest {
    return oldest;
  }
  CORE_SNAPSHOT_MAP.with(|map| {
    map
      .borrow()
      .get(&engine_key)
      .and_then(CoreSnapshotState::min_ts_opt)
  })
}

pub(crate) fn local_node_min(engine_key: usize) -> Option<u64> {
  CORE_CLIENT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    match map.get_mut(&engine_key)? {
      CoreClient::Worker(worker) => {
        worker.drain_summary();
        Some(worker.last_summary.map_or(0, |summary| summary.min1))
      }
      CoreClient::Infra(infra) => Some(
        infra
          .coord
          .borrow()
          .summary()
          .map_or(0, |summary| summary.min1),
      ),
      CoreClient::Local(local) => Some(local.last_applied),
    }
  })
}

pub(crate) fn local_node_min_with_commit(engine_key: usize, commit_ts: Option<u64>) -> Option<u64> {
  CORE_CLIENT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let Some(client) = map.get_mut(&engine_key) else {
      return commit_ts;
    };
    match client {
      CoreClient::Worker(worker) => {
        worker.drain_summary();
        Some(worker.last_summary.map_or(0, |summary| {
          summary.min_with_commit(worker.core_idx, worker.last_applied, commit_ts)
        }))
      }
      CoreClient::Infra(infra) => Some(infra.coord.borrow().summary().map_or(0, |summary| {
        summary.min_with_commit(0, infra.last_applied, commit_ts)
      })),
      CoreClient::Local(local) => {
        Some(commit_ts.map_or(local.last_applied, |floor| local.last_applied.max(floor)))
      }
    }
  })
}

pub(crate) fn bind_snapshot_slot(engine_key: usize) -> u64 {
  CORE_SNAPSHOT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let state = map
      .entry(engine_key)
      .or_insert_with(|| CoreSnapshotState::new(true));
    state.bound = true;
    state.min_ts()
  })
}

/// Returns the cached committed `NodeLease` and generation for `engine_key`.
pub(crate) fn cached_node_lease(engine_key: usize) -> Option<(NodeLease, u64)> {
  let hit = CORE_CLIENT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let client = map.get_mut(&engine_key)?;
    Some(match client {
      CoreClient::Worker(worker) => {
        if worker.report_tx.is_closed() {
          return Some(None);
        }
        worker.drain_summary();
        Some((worker.last_lease?, worker.last_summary?.generation?))
      }
      CoreClient::Infra(infra) => Some((infra.last_lease?, infra.coord.borrow().generation()?)),
      CoreClient::Local(local) => Some((local.last_lease?, local.generation?)),
    })
  });
  if let Some(result) = hit {
    return result;
  }
  let lease = STANDALONE_LEASE_MAP.with(|map| map.borrow().get(&engine_key).copied())?;
  let generation = STANDALONE_GEN_MAP.with(|map| map.borrow().get(&engine_key).copied())?;
  Some((lease, generation))
}

/// Updates the cached committed `NodeLease` for `engine_key`.
pub(crate) fn store_node_lease(engine_key: usize, lease: Option<NodeLease>) {
  let stored = CORE_CLIENT_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let Some(client) = map.get_mut(&engine_key) else {
      return false;
    };
    match client {
      CoreClient::Worker(worker) => worker.last_lease = lease,
      CoreClient::Infra(infra) => infra.last_lease = lease,
      CoreClient::Local(local) => local.last_lease = lease,
    }
    true
  });
  if !stored {
    STANDALONE_LEASE_MAP.with(|map| {
      let mut map = map.borrow_mut();
      match lease {
        Some(lease) => {
          map.insert(engine_key, lease);
        }
        None => {
          map.remove(&engine_key);
        }
      }
    });
  }
}

pub(crate) fn with_core_client_mut<R>(
  engine_key: usize,
  f: impl FnOnce(Option<&mut CoreClient>) -> R,
) -> R {
  CORE_CLIENT_MAP.with(|map| f(map.borrow_mut().get_mut(&engine_key)))
}

pub(crate) fn with_standalone_gen<R>(f: impl FnOnce(&mut HashMap<usize, u64>) -> R) -> R {
  STANDALONE_GEN_MAP.with(|tbl| f(&mut tbl.borrow_mut()))
}

pub(crate) fn insert_core_client(engine_key: usize, client: CoreClient) {
  CORE_CLIENT_MAP.with(|map| {
    map.borrow_mut().insert(engine_key, client);
  });
}

pub(crate) fn report_client_applied(engine_key: usize, ts: u64) {
  CORE_CLIENT_MAP.with(|map| {
    if let Some(client) = map.borrow_mut().get_mut(&engine_key) {
      client.set_applied(ts);
    }
  });
}

pub(crate) fn drop_core_client(engine_key: usize) {
  let removed = CORE_CLIENT_MAP.with(|map| map.borrow_mut().remove(&engine_key));
  if let Some(CoreClient::Worker(mut worker)) = removed {
    worker.pending_exit = true;
    worker.flush_pending();
  }
  CORE_SNAPSHOT_MAP.with(|map| {
    map.borrow_mut().remove(&engine_key);
  });
  STANDALONE_GEN_MAP.with(|tbl| {
    tbl.borrow_mut().remove(&engine_key);
  });
  STANDALONE_LEASE_MAP.with(|tbl| {
    tbl.borrow_mut().remove(&engine_key);
  });
}

/// Runs the advisory lease renewal loop with a caller-supplied period (test hook).
#[doc(hidden)]
pub async fn run_advisory_renewal_with_period<B: KvClient>(
  engine: Rc<EngineCtx<B>>,
  period: Duration,
  stop: impl Future<Output = ()>,
) {
  renew::run_advisory_renewal_with_period(engine, period, stop).await;
}
