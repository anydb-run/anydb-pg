//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, Ready, pending},
  num::NonZeroU16,
  result::Result as CoreResult,
  time::Duration,
};
use std::{env, rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchWorker};
use anydb_ddl::{GcAdvance, GcRun};
use anydb_exec::parallel::ParallelEndpoint;
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::KvStore;
use anydb_spi_type::EngineId;
use anydb_usage::{HOUR_MS, UsageReceiver, UsageSender, channel_pair};
use hio::{
  CoreCtx, Either, RuntimeBuilder,
  net::NetBufPoolCfg,
  rt::{
    CoreIoCtxCfg, PlatTopo, PlatWake, run_each_resolved, run_each_unpinned_with, tuning::CoreState,
  },
  select, spawn_local,
  topo::{CpuInfo, Placement, Topology, pin_verify, probe},
};
use hio_chan::{
  AsyncRx, AsyncTx, CloseHandle, MAsyncRx, MAsyncTx, Mux, RecvErr, TryRecvErr, mpmc, mpsc,
  oneshot::OneshotTx, spsc,
};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;
use hio_trait::PollMode;

use super::{
  CoreBoot, CoreRole, GC_ADVANCE_TTL_SEC, GC_LEASE_RENEW_INTERVAL_MS, GC_LEASE_TTL_MS,
  TopologyRuntime, builder, cdc, infra_rpc_budget,
};
mod coordinator;
mod core_loop;
mod usage_batch;

pub use coordinator::{
  CoreReport, CoreReportRx, CoreReportTx, NodeCoordinator, NodeWatermarkSummary,
  SnapshotPublishAck, SummaryRx, SummaryTx,
};
use core_loop::{
  infra_core, merge_core_outcome, pick_root_failure, sql_core, wait_infra_usage_flushed,
};
use usage_batch::{UsageBatchMuxRx, handoff_one, spsc_batch_mux_slots, spsc_mux_slots};

use crate::{
  AnyDbConfig, Error, Result,
  cdc_feed::{CdcFeedSpi, CdcOpen, advance_gc, coalesce_batch_invalidation_li},
  cluster::{
    NODE_LEASE_TTL_MS, NodeSignalRx, NodeSignalTx, dispatch_infra_signal_li, signal_fanout_pair,
  },
  engine::{EngineCtx, LOCAL_USAGE_BATCH_RING_CAP, LocalUsageTx, RuntimeInvalidation},
  sql::{pinned, util::unix_now_ms},
};

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 65_536;
/// Depth of the worker-to-Infra watermark/snapshot report ring.
pub(crate) const CORE_REPORT_CAP: usize = 256;
/// Depth of each Infra-to-worker watermark summary ring.
pub(crate) const WATERMARK_SUMMARY_CAP: usize = 64;
/// Bounded deadline granted to one usage flush pass.
pub(crate) const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;

/// Builds a bounded statement budget for one usage flush round.
pub(crate) fn usage_flush_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(USAGE_FLUSH_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Worker invalidation endpoint owned by one SQL core.
pub struct InvalidationRx {
  watch: WatchWorker,
  user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>,
  signal_rx: Option<NodeSignalRx>,
  parallel: Option<ParallelEndpoint>,
}

impl InvalidationRx {
  /// Builds one worker endpoint over its watch stream and user-revoke stream.
  #[must_use]
  pub(crate) const fn new(
    watch: WatchWorker,
    user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>,
  ) -> Self {
    Self {
      watch,
      user_rx,
      signal_rx: None,
      parallel: None,
    }
  }

  /// Attaches the Infra core's lock-free notify/cancel fanout receiver.
  #[must_use]
  pub(crate) fn with_signal_rx(mut self, signal_rx: NodeSignalRx) -> Self {
    self.signal_rx = Some(signal_rx);
    self
  }

  /// Attaches this SQL core's cross-core parallel scheduling endpoint.
  #[must_use]
  pub(crate) fn with_parallel_endpoint(mut self, endpoint: ParallelEndpoint) -> Self {
    self.parallel = Some(endpoint);
    self
  }

  /// Takes the Infra core's lock-free notify/cancel fanout receiver once.
  pub fn take_signal_rx(&mut self) -> Option<NodeSignalRx> {
    self.signal_rx.take()
  }

  /// Takes the cross-core parallel scheduling endpoint once.
  pub fn take_parallel_endpoint(&mut self) -> Option<ParallelEndpoint> {
    self.parallel.take()
  }

  /// Receives the next invalidation or targeted user revocation.
  ///
  /// # Errors
  ///
  /// Returns the receive error only once both streams are closed.
  pub async fn recv(&mut self) -> CoreResult<RuntimeInvalidation, RecvErr> {
    // User revocations are left-biased so a disabled user's termination is
    // applied before any queued cache invalidation from the same batch.
    match select(self.user_rx.recv(), self.watch.recv()).await {
      Either::Left(Ok(invalidation)) => Ok(invalidation),
      Either::Left(Err(err)) => Err(err),
      Either::Right(Ok(event)) => Ok(RuntimeInvalidation::from(event)),
      Either::Right(Err(err)) => Err(err),
    }
  }
}

/// Completion sender of one worker invalidation endpoint.
type EndpointTx = MAsyncTx<mpmc::One<InvalidationRx>>;
/// Live wake handle, executor state, invalidation endpoint sender and summary sender of one SQL core.
type WakePair = (usize, PlatWake, CoreState, EndpointTx, SummaryTx);
/// Per-worker SPSC sender into the Infra wake multiplexer.
type WakeTx = AsyncTx<spsc::Ring<WakePair>>;
/// Infra multiplexer receiving one startup wake pair per SQL worker.
type WakeMux = Mux<spsc::Ring<WakePair>>;
/// Single-slot handoff routing the usage receiver to the Infra core.
type UsageRecvRx = MAsyncRx<mpmc::One<UsageReceiver>>;
/// Single-slot handoff routing the node report receiver to the Infra core.
type ReportRecvRx = MAsyncRx<mpmc::One<CoreReportRx>>;
/// Per-worker SPSC sender into the Infra completion multiplexer.
type DoneTx = AsyncTx<spsc::Ring<()>>;
/// Infra multiplexer receiving one exit notice per SQL worker.
type DoneMux = Mux<spsc::Ring<()>>;
/// One worker core state reported to the Infra core, stored by dense core index.
type ReportedWake = Option<(PlatWake, CoreState, EndpointTx, SummaryTx)>;
/// Shutdown receiver paired with a `CloseHandle`.
type StopRx = MAsyncRx<mpmc::Null>;

/// Managed receive buffer count per SQL worker core.
pub const SQL_WORKER_NET_BUF_CAP: NonZeroU16 = match NonZeroU16::new(256) {
  Some(cap) => cap,
  None => NonZeroU16::MIN,
};

/// Builds the enlarged per-core receive buffer pool for SQL worker cores.
#[inline]
#[must_use]
pub const fn sql_worker_net_buf_pool_cfg() -> NetBufPoolCfg {
  NetBufPoolCfg::new().with_driver_buf_cap(SQL_WORKER_NET_BUF_CAP)
}

/// Resolves the optional SQL-core busy-poll budget from `ANYDB_BUSY_POLL_US`.
fn sql_poll_mode_from_env() -> PollMode {
  env::var("ANYDB_BUSY_POLL_US")
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok())
    .filter(|&us| us > 0)
    .map_or(PollMode::Interrupt, |us| PollMode::BusyPoll { us })
}

/// Pinning mode selected for topology execution.
enum TopoRunMode<'a> {
  /// Hard-pinned execution using a pre-resolved `(PlatTopo, Vec<CpuInfo>)` slice.
  Resolved {
    topo: &'a PlatTopo,
    cpu_li: &'a [CpuInfo],
  },
  /// Unpinned execution reserved for multi-core local tests without hard CPU pinning.
  Unpinned { core_cnt: usize },
}

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  usage_batch: Option<LocalUsageTx>,
  report: &'a CoreReportTx,
  wake: WakeTx,
  done: DoneTx,
  /// Shutdown receiver observed by the core's background advisory renewal.
  stop: &'a StopRx,
  /// Broadcast receiver closed by Infra after `collector.flush` completes.
  infra_flushed: &'a StopRx,
  /// Whether SQL core startup should seed the default org/db/role catalog.
  seed: bool,
}

/// Inputs of the dedicated Infra core.
struct InfraInput<'a> {
  stop: &'a StopRx,
  source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker_cnt: usize,
  wake_mux: WakeMux,
  usage_recv: &'a UsageRecvRx,
  usage_batch_recv: &'a UsageBatchMuxRx,
  report_recv: &'a ReportRecvRx,
  done_mux: DoneMux,
  /// Broadcast close handle released after `collector.flush` finishes.
  infra_flushed_tx: Option<CloseHandle<mpmc::Null>>,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
}

/// Resolves the ordered `(PlatTopo, Vec<CpuInfo>)` core plan once before creating
/// topology channels, peer mailboxes, or cancellation hubs (`IF01`).
///
/// # Errors
///
/// Returns an error if topology probing fails, explicit CPUs are duplicated or
/// unavailable, or the core count is less than 2.
pub fn resolve_topology_plan(cfg: &AnyDbConfig) -> Result<(PlatTopo, Vec<CpuInfo>)> {
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let topo =
    probe().map_err(|err| Error::Runtime(Box::new(format!("topology probe failed: {err}"))))?;
  let cpu_li = topo
    .resolve_core_li(cfg.core_cnt(), &place)
    .map_err(|err| Error::Runtime(Box::new(format!("CPU topology resolution failed: {err}"))))?;
  if cpu_li.len() < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  Ok((topo, cpu_li))
}

/// Boots the pinned topology with an injected per-core engine factory.
///
/// The factory owns every connection detail, so an embedded or test caller can
/// hand in a static backend while the Infra core, invalidation watcher and usage
/// ring keep their production behaviour.
///
/// # Errors
///
/// Returns a configuration, topology, CPU pinning, engine, watcher or worker failure.
pub fn run_topology_with_boot<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let cfg = cfg.validate()?;
  let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
  run_topology_with_resolved::<B, S, Boot, Bf, W, Fut>(
    cfg.into_inner(),
    (&topo, &cpu_li),
    runtime,
    stop,
    source,
    worker,
  )
}

/// Boots the pinned topology over a pre-resolved `(topo, cpu_li)` plan (`IF01` + `IF44`).
///
/// Callers that construct cross-core mailboxes or cancel hubs indexed by worker
/// core id call [`resolve_topology_plan`] first, construct those tables using
/// `cpu_li.len() - 1`, and then invoke this function with the exact same slice.
///
/// # Errors
///
/// Returns a configuration, CPU pinning, engine, watcher or worker failure.
pub fn run_topology_with_resolved<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  plan: (&PlatTopo, &[CpuInfo]),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (topo, cpu_li) = plan;
  run_topology_with_resolved_io::<B, S, Boot, Bf, W, Fut>(
    cfg,
    (topo, cpu_li, CoreIoCtxCfg::new()),
    runtime,
    stop,
    source,
    worker,
  )
}

/// Boots the pinned topology over a pre-resolved `(topo, cpu_li)` plan with explicit [`CoreIoCtxCfg`].
///
/// # Errors
///
/// Returns a configuration, CPU pinning, engine, watcher or worker failure.
pub fn run_topology_with_resolved_io<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  plan: (&PlatTopo, &[CpuInfo], CoreIoCtxCfg),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (topo, cpu_li, io_cfg) = plan;
  run_topology_with_resolved_io_seeded::<B, S, Boot, Bf, W, Fut>(
    cfg,
    (topo, cpu_li, io_cfg, true),
    runtime,
    stop,
    source,
    worker,
  )
}

/// Boots the pinned topology over a pre-resolved `(topo, cpu_li)` plan with explicit [`CoreIoCtxCfg`] and catalog seed flag.
///
/// # Errors
///
/// Returns a configuration, CPU pinning, engine, watcher or worker failure.
pub fn run_topology_with_resolved_io_seeded<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  plan: (&PlatTopo, &[CpuInfo], CoreIoCtxCfg, bool),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (topo, cpu_li, io_cfg, seed) = plan;
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, NoopPostStop, _>(
    cfg,
    (TopoRunMode::Resolved { topo, cpu_li }, io_cfg, seed),
    runtime,
    stop,
    source,
    (worker, None),
  )
}

/// Boots the pinned topology over a pre-resolved `(topo, cpu_li)` plan with a per-core post-flush backend shutdown hook.
///
/// # Errors
///
/// Returns a configuration, CPU pinning, engine, watcher, worker, or backend shutdown failure.
pub fn run_topology_with_resolved_io_seeded_with_stop<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: AnyDbConfig,
  plan: (&PlatTopo, &[CpuInfo], CoreIoCtxCfg, bool),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  hooks: (W, PostStop),
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (topo, cpu_li, io_cfg, seed) = plan;
  let (worker, post_flush_stop) = hooks;
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
    cfg,
    (TopoRunMode::Resolved { topo, cpu_li }, io_cfg, seed),
    runtime,
    stop,
    source,
    (worker, Some(&post_flush_stop)),
  )
}

/// Boots the `N + 1` topology without hard OS CPU pinning for multi-core local tests.
///
/// # Errors
///
/// Returns a configuration, engine, watcher or worker failure.
pub fn run_topology_unpinned_with_boot<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_unpinned_with_boot_io::<B, S, Boot, Bf, W, Fut>(
    cfg,
    CoreIoCtxCfg::new(),
    runtime,
    stop,
    source,
    worker,
  )
}

/// Boots the `N + 1` topology without hard OS CPU pinning with explicit [`CoreIoCtxCfg`].
///
/// # Errors
///
/// Returns a configuration, engine, watcher or worker failure.
pub fn run_topology_unpinned_with_boot_io<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  io_cfg: CoreIoCtxCfg,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_unpinned_with_boot_io_seeded::<B, S, Boot, Bf, W, Fut>(
    cfg,
    (io_cfg, true),
    runtime,
    stop,
    source,
    worker,
  )
}

/// Boots the `N + 1` topology without hard OS CPU pinning with explicit [`CoreIoCtxCfg`] and catalog seed flag.
///
/// # Errors
///
/// Returns a configuration, engine, watcher or worker failure.
pub fn run_topology_unpinned_with_boot_io_seeded<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  io_seed: (CoreIoCtxCfg, bool),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (io_cfg, seed) = io_seed;
  let cfg = cfg.validate()?;
  let core_cnt = cfg.core_cnt();
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, NoopPostStop, _>(
    cfg.into_inner(),
    (TopoRunMode::Unpinned { core_cnt }, io_cfg, seed),
    runtime,
    stop,
    source,
    (worker, None),
  )
}

/// Boots the `N + 1` topology without hard CPU pinning and runs a per-core post-flush backend shutdown hook.
///
/// # Errors
///
/// Returns a configuration, engine, watcher, worker, or backend shutdown failure.
pub fn run_topology_unpinned_with_boot_io_seeded_with_stop<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: AnyDbConfig,
  io_seed: (CoreIoCtxCfg, bool),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  hooks: (W, PostStop),
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (io_cfg, seed) = io_seed;
  let cfg = cfg.validate()?;
  let core_cnt = cfg.core_cnt();
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  let (worker, post_flush_stop) = hooks;
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
    cfg.into_inner(),
    (TopoRunMode::Unpinned { core_cnt }, io_cfg, seed),
    runtime,
    stop,
    source,
    (worker, Some(&post_flush_stop)),
  )
}

type NoopPostStop = fn(usize) -> Ready<CoreResult<(), String>>;

fn run_topology_with_mode<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: AnyDbConfig,
  mode_io: (TopoRunMode<'_>, CoreIoCtxCfg, bool),
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  hooks: (W, Option<&PostStop>),
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (worker, post_flush_stop) = hooks;
  let (mode, io_cfg, seed) = mode_io;
  let (core_cnt, require_pin) = match &mode {
    TopoRunMode::Resolved { cpu_li, .. } => (cpu_li.len(), true),
    TopoRunMode::Unpinned { core_cnt } => (*core_cnt, false),
  };
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  let worker_cnt = core_cnt.saturating_sub(1);
  let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
  let usage_recv_rx = handoff_one(usage_receiver, "usage receiver routing failed")?;
  // Retained on `mpsc::bounded_async`: `CoreReportTx` is cloned across tasks in
  // `cluster/lease.rs`, outside this change scope.
  let (report_tx, report_rx) = mpsc::bounded_async::<CoreReport>(CORE_REPORT_CAP);
  let report_recv_rx = handoff_one(report_rx, "node report receiver routing failed")?;
  let (wake_mux_rx, wake_slot_li) = spsc_mux_slots::<WakePair>(worker_cnt, "wake")?;
  let (done_mux_rx, done_slot_li) = spsc_mux_slots::<()>(worker_cnt, "done")?;
  let (infra_flushed_tx, infra_flushed_rx) = mpmc::null_async();
  let infra_flushed_slot = handoff_one(infra_flushed_tx, "infra flushed routing failed")?;
  let (usage_batch_mux_rx, usage_batch_slot_li) =
    spsc_batch_mux_slots(worker_cnt, LOCAL_USAGE_BATCH_RING_CAP, "usage_batch")?;
  let sql_poll_mode = sql_poll_mode_from_env();
  let sql_buf_cfg = sql_worker_net_buf_pool_cfg();
  let configure = |core_idx: usize, _cpu: &CpuInfo, builder: RuntimeBuilder| {
    let builder = builder.io_ctx_cfg(io_cfg.clone());
    if core_idx == 0 {
      builder.poll_mode(PollMode::Interrupt)
    } else {
      builder
        .numa_local(true)
        .net_buf_pool_cfg(sql_buf_cfg)
        .poll_mode(sql_poll_mode)
    }
  };
  let body = |ctx: CoreCtx| {
    let cfg = &cfg;
    let worker = &worker;
    let runtime = &runtime;
    let boot_engine = &runtime.boot;
    let usage_sender = &usage_sender;
    let report_tx = &report_tx;
    let wake_slot_li = &wake_slot_li;
    let done_slot_li = &done_slot_li;
    let wake_mux_rx = &wake_mux_rx;
    let done_mux_rx = &done_mux_rx;
    let usage_recv_rx = &usage_recv_rx;
    let usage_batch_mux_rx = &usage_batch_mux_rx;
    let usage_batch_slot_li = &usage_batch_slot_li;
    let report_recv_rx = &report_recv_rx;
    let infra_flushed_slot = &infra_flushed_slot;
    let infra_flushed_rx = &infra_flushed_rx;
    async move {
      let core_pinned = pin_verify(ctx.cpu.id);
      let role = if ctx.core_idx == 0 {
        CoreRole::Infra
      } else {
        CoreRole::Sql
      };
      let mut infra_flushed_tx = if role == CoreRole::Infra {
        infra_flushed_slot.try_recv().ok()
      } else {
        None
      };
      let boot = CoreBoot {
        core_idx: ctx.core_idx,
        cpu_id: ctx.cpu.id,
        pinned: core_pinned,
        role,
      };
      if require_pin && !core_pinned {
        drop(infra_flushed_tx.take());
        return (
          boot,
          Err(format!(
            "CPU pin verification failed for core {} on cpu {}",
            ctx.core_idx, ctx.cpu.id
          )),
        );
      }
      let outcome = if role == CoreRole::Infra {
        let wake_mux = wake_mux_rx
          .try_recv()
          .map_err(|_| String::from("wake mux was not routed to the Infra core"));
        let done_mux = done_mux_rx
          .try_recv()
          .map_err(|_| String::from("done mux was not routed to the Infra core"));
        match (wake_mux, done_mux) {
          (Ok(wake_mux), Ok(done_mux)) => {
            let origin_wake = ctx.local_wake();
            let origin_state = ctx.core_state().clone();
            let mut input = InfraInput {
              stop,
              source,
              worker_cnt,
              wake_mux,
              usage_recv: usage_recv_rx,
              usage_batch_recv: usage_batch_mux_rx,
              report_recv: report_recv_rx,
              done_mux,
              infra_flushed_tx: infra_flushed_tx.take(),
              origin_wake: &origin_wake,
              origin_state: &origin_state,
            };
            pinned(|| infra_core::<B, S, _, _, _, _>(cfg, &mut input, boot_engine, post_flush_stop))
              .await
          }
          (Err(err), _) | (_, Err(err)) => {
            drop(infra_flushed_tx.take());
            let post_res = match post_flush_stop {
              Some(hook) => pinned(|| hook(0)).await,
              None => Ok(()),
            };
            merge_core_outcome(Err(err), post_res)
          }
        }
      } else {
        let slot_idx = ctx.core_idx.saturating_sub(1);
        let wake = wake_slot_li
          .get(slot_idx)
          .and_then(|rx| rx.try_recv().ok())
          .ok_or_else(|| String::from("wake sender was not routed to the SQL core"));
        let done = done_slot_li
          .get(slot_idx)
          .and_then(|rx| rx.try_recv().ok())
          .ok_or_else(|| String::from("done sender was not routed to the SQL core"));
        match (wake, done) {
          (Ok(wake), Ok(done)) => {
            let mut channel = SqlChannel {
              usage: usage_sender,
              usage_batch: usage_batch_slot_li
                .get(slot_idx)
                .and_then(|rx| rx.try_recv().ok()),
              report: report_tx,
              wake,
              done,
              stop,
              infra_flushed: infra_flushed_rx,
              seed,
            };
            pinned(|| {
              sql_core(
                cfg,
                runtime.plugin_set,
                &ctx,
                (worker, post_flush_stop),
                &mut channel,
                boot_engine,
              )
            })
            .await
          }
          (Err(err), _) | (_, Err(err)) => {
            wait_infra_usage_flushed(ctx.core_idx, infra_flushed_rx).await;
            let post_res = match post_flush_stop {
              Some(hook) => pinned(|| hook(ctx.core_idx)).await,
              None => Ok(()),
            };
            merge_core_outcome(Err(err), post_res)
          }
        }
      };
      (boot, outcome)
    }
  };
  let result = match mode {
    TopoRunMode::Resolved { topo, cpu_li } => run_each_resolved(topo, cpu_li, configure, body),
    TopoRunMode::Unpinned { core_cnt } => run_each_unpinned_with(core_cnt, configure, body),
  }
  .map_err(|err| Error::Runtime(Box::new(format!("topology boot failed: {err}"))))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(Box::new(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    ))));
  }
  let (boot_li, failure) = pick_root_failure(result);
  match failure {
    Some(err) => Err(Error::Runtime(Box::new(err))),
    None => Ok(boot_li),
  }
}
