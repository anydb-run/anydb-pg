//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, Ready},
  num::NonZeroU16,
  result::Result as CoreResult,
  time::Duration,
};
use std::{env, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::WatchWorker;
use anydb_exec::parallel::ParallelEndpoint;
use anydb_spi_kv::KvStore;
use hio::{
  CoreCtx, Either, RuntimeBuilder,
  net::NetBufPoolCfg,
  rt::{CoreIoCtxCfg, PlatTopo, run_each_resolved, run_each_unpinned_with},
  select,
  topo::{CpuInfo, Placement, Topology, probe},
};
use hio_chan::{AsyncRx, MAsyncRx, RecvErr, mpmc, spsc};
use hio_trait::PollMode;

use super::{CoreBoot, TopologyRuntime};
mod coordinator;
mod core_loop;
mod usage_batch;

pub use coordinator::{
  CoreReport, CoreReportRx, CoreReportTx, NodeCoordinator, NodeWatermarkSummary,
  SnapshotPublishAck, SummaryRx, SummaryTx,
};
use core_loop::{CoreRunCtx, TopologyBus, pick_root_failure, run_core_task};

use crate::{
  AnyDbConfig, Error, Result,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  cluster::NodeSignalRx,
  engine::{EngineCtx, RuntimeInvalidation},
};

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 65_536;
/// Bounded deadline granted to one usage flush pass.
const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;
/// Extended deadline granted to final graceful-shutdown usage persistence.
const USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS: u64 = 20_000;

/// Builds a bounded statement budget for one usage flush round.
pub(crate) fn usage_flush_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(USAGE_FLUSH_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Builds a bounded statement budget for graceful-shutdown usage persistence.
pub(crate) fn usage_shutdown_flush_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Builds a periodic or graceful-shutdown usage flush budget according to `shutdown`.
pub(crate) fn usage_flush_budget_for(shutdown: bool) -> TimeoutBudget {
  if shutdown {
    usage_shutdown_flush_budget()
  } else {
    usage_flush_budget()
  }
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
  const fn new(watch: WatchWorker, user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>) -> Self {
    Self {
      watch,
      user_rx,
      signal_rx: None,
      parallel: None,
    }
  }

  /// Attaches the Infra core's lock-free notify/cancel fanout receiver.
  #[must_use]
  fn with_signal_rx(mut self, signal_rx: NodeSignalRx) -> Self {
    self.signal_rx = Some(signal_rx);
    self
  }

  /// Attaches this SQL core's cross-core parallel scheduling endpoint.
  #[must_use]
  fn with_parallel_endpoint(mut self, endpoint: ParallelEndpoint) -> Self {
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

/// Validates an unpinned configuration and returns `(inner_cfg, core_cnt)`.
fn validate_unpinned_cfg(cfg: AnyDbConfig) -> Result<(AnyDbConfig, usize)> {
  let cfg = cfg.validate()?;
  let core_cnt = cfg.core_cnt();
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  Ok((cfg.into_inner(), core_cnt))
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
  let (cfg, core_cnt) = validate_unpinned_cfg(cfg)?;
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, NoopPostStop, _>(
    cfg,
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
  let (cfg, core_cnt) = validate_unpinned_cfg(cfg)?;
  let (worker, post_flush_stop) = hooks;
  run_topology_with_mode::<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
    cfg,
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
  let bus = TopologyBus::new(worker_cnt)?;
  let run_ctx = CoreRunCtx {
    cfg: &cfg,
    plugin_set: runtime.plugin_set,
    boot: &runtime.boot,
    worker: &worker,
    post_flush_stop,
    stop,
    source,
    worker_cnt,
    require_pin,
    seed,
  };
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
  let body = |ctx: CoreCtx| run_core_task::<B, S, _, _, _, _, _, _>(ctx, &bus, &run_ctx);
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
