//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, pending},
  num::NonZeroU16,
  result::Result as CoreResult,
  time::Duration,
};
use std::{env, rc::Rc, time::Instant};

use anydb_base::{EngineKind, TimeoutBudget, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchWorker};
use anydb_ddl::{GcAdvance, GcRun};
use anydb_exec::parallel::ParallelEndpoint;
use anydb_kv::{GcCoordinator, KvClient, PdClient, TiKvClient, TiKvTransport};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_usage::{HOUR_MS, UsageReceiver, UsageSender, channel_pair};
use hio::{
  CoreCtx, Either,
  chan::{
    AsyncRx, AsyncTx, MAsyncRx, MAsyncTx, Mux, OneshotTx, RecvErr, TryRecvErr, mpmc, mpsc, spsc,
  },
  net::NetBufPoolCfg,
  rt::{PlatWake, tuning::CoreState},
  select, spawn_local,
  time::{sleep, timeout},
  topo::{Placement, Topology, pin_verify, probe},
  r#trait::PollMode,
};
use hio_sync::{AbortSource, AbortToken};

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
use core_loop::{infra_core, sql_core};
use usage_batch::{UsageBatchMuxRx, handoff_one, spsc_batch_mux_slots, spsc_mux_slots};

use crate::{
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

/// Node-level mesh service starter run on the Infra core.
type MeshStarter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
/// Single-slot handoff delivering one mesh service starter to the Infra core.
type MeshStarterSlot = MAsyncRx<mpmc::One<MeshStarter>>;
/// One worker core's mesh endpoint installer closure.
type MeshInstaller = Box<dyn FnOnce() + Send>;
/// Single-slot handoff delivering one mesh installer to a SQL worker core.
type MeshInstallerSlot = MAsyncRx<mpmc::One<MeshInstaller>>;

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  usage_batch: Option<LocalUsageTx>,
  report: &'a CoreReportTx,
  wake: WakeTx,
  done: DoneTx,
  copr_cache: Option<super::copr_cache::Installer>,
  /// Node-level TSO mesh endpoint installer for this SQL core.
  tso_mesh: Option<MeshInstaller>,
  /// Node-level region route mesh endpoint installer for this SQL core.
  region_mesh: Option<MeshInstaller>,
  /// Shutdown receiver observed by the core's background advisory renewal.
  stop: &'a StopRx,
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
  tso_service: &'a MeshStarterSlot,
  region_service: &'a MeshStarterSlot,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
}

/// RAII guard clearing this SQL core's installed node mesh endpoints.
pub(super) struct NodeMeshGuard {
  active: bool,
}

impl Drop for NodeMeshGuard {
  fn drop(&mut self) {
    if self.active {
      TiKvTransport::clear_node_meshes();
    }
  }
}

/// Installs both node mesh endpoints on the current SQL core before boot.
pub(super) fn install_node_mesh(
  tso: Option<MeshInstaller>,
  region: Option<MeshInstaller>,
) -> NodeMeshGuard {
  let mut active = false;
  for install in [tso, region].into_iter().flatten() {
    install();
    active = true;
  }
  NodeMeshGuard { active }
}

/// Routes a service starter into a single-slot handoff receiver.
fn route_starter(starter: MeshStarter, label: &'static str) -> Result<MeshStarterSlot> {
  let (tx, rx) = mpmc::one_async::<MeshStarter>();
  tx.try_send(starter)
    .map_err(|_| Error::Runtime(Box::new(format!("{label} service routing failed"))))?;
  Ok(rx)
}

/// Routes one installer slot per SQL worker core.
fn route_installers(
  installer_li: Vec<MeshInstaller>,
  label: &'static str,
) -> Result<Vec<MeshInstallerSlot>> {
  let mut slot_li = Vec::with_capacity(installer_li.len());
  for installer in installer_li {
    let (tx, rx) = mpmc::one_async::<MeshInstaller>();
    tx.try_send(installer)
      .map_err(|_| Error::Runtime(Box::new(format!("{label} installer routing failed"))))?;
    slot_li.push(rx);
  }
  Ok(slot_li)
}

/// Runs a real `worker_core_cnt + 1` pinned topology on `hio::run_each_with` with default plugins.
///
/// Core zero owns the Infra loop: it drains invalidations and usage slices,
/// wakes the SQL gates built from each worker's live [`CoreState`], and advances
/// the GC safe point when the engine targets a real PD cluster. Cores
/// `1..=N` build their own engine and hand it to `worker`. `pin_verify` runs on
/// the pinned OS thread, never on the unpinned caller.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology<W, Fut>(
  cfg: AnyDbConfig,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugins = anydb_plugin::builtin_plugin_set();
  run_topology_with_plugin_set(cfg, &plugins, stop, source, worker)
}

/// Runs the `worker_core_cnt + 1` pinned topology applying `plugin_set` to every SQL worker core.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_plugin_set<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_with_boot::<TiKvClient, GrpcFeed, _, _, _, _>(
    cfg,
    TopologyRuntime {
      plugin_set,
      boot: |cfg, core| async move { EngineCtx::new_real_for_core(&cfg, core).await },
    },
    stop,
    source,
    worker,
  )
}

/// Boots the pinned topology with an injected per-core engine factory.
///
/// The factory owns every connection detail, so an embedded or test caller can
/// hand in a static backend while the Infra core, invalidation watcher and usage
/// ring keep their production behaviour.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_boot<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvClient,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let cfg = cfg.validate()?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let topo =
    probe().map_err(|err| Error::Runtime(Box::new(format!("topology probe failed: {err}"))))?;
  let core_cnt = topo.select_core_li(cfg.core_cnt(), place.clone()).len();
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
  let (usage_batch_mux_rx, usage_batch_slot_li) =
    spsc_batch_mux_slots(worker_cnt, LOCAL_USAGE_BATCH_RING_CAP, "usage_batch")?;
  let copr_slot_li = super::copr_cache::prepare_slots(cfg.copr_cache_cfg(), worker_cnt)?;
  let (tso_starter, tso_installer_li) =
    TiKvTransport::build_tso_mesh(worker_cnt, TiKvTransport::tso_mesh_ring_cap())
      .map_err(|err| Error::Runtime(Box::new(format!("tso mesh init failed: {err}"))))?;
  let (region_starter, region_installer_li) = TiKvTransport::build_region_mesh(worker_cnt)
    .map_err(|err| Error::Runtime(Box::new(format!("region mesh init failed: {err}"))))?;
  let tso_service_rx = route_starter(tso_starter, "tso mesh")?;
  let region_service_rx = route_starter(region_starter, "region mesh")?;
  let tso_slot_li = route_installers(tso_installer_li, "tso mesh")?;
  let region_slot_li = route_installers(region_installer_li, "region mesh")?;
  let sql_poll_mode = sql_poll_mode_from_env();
  let sql_buf_cfg = sql_worker_net_buf_pool_cfg();
  let result = hio::run_each_with(
    core_cnt,
    place,
    |core_idx, _cpu, builder| {
      if core_idx == 0 {
        builder.poll_mode(PollMode::Interrupt)
      } else {
        builder
          .numa_local(true)
          .net_buf_pool_cfg(sql_buf_cfg)
          .poll_mode(sql_poll_mode)
      }
    },
    |ctx| {
      let cfg = &cfg;
      let worker = &worker;
      let runtime = &runtime;
      let boot_engine = &runtime.boot;
      let usage_sender = &usage_sender;
      let report_tx = &report_tx;
      let wake_slot_li = &wake_slot_li;
      let done_slot_li = &done_slot_li;
      let copr_slot_li = &copr_slot_li;
      let tso_slot_li = &tso_slot_li;
      let region_slot_li = &region_slot_li;
      let tso_service_rx = &tso_service_rx;
      let region_service_rx = &region_service_rx;
      let wake_mux_rx = &wake_mux_rx;
      let done_mux_rx = &done_mux_rx;
      let usage_recv_rx = &usage_recv_rx;
      let usage_batch_mux_rx = &usage_batch_mux_rx;
      let usage_batch_slot_li = &usage_batch_slot_li;
      let report_recv_rx = &report_recv_rx;
      async move {
        let core_pinned = pin_verify(ctx.cpu.id);
        let role = if ctx.core_idx == 0 {
          CoreRole::Infra
        } else {
          CoreRole::Sql
        };
        let boot = CoreBoot {
          core_idx: ctx.core_idx,
          cpu_id: ctx.cpu.id,
          pinned: core_pinned,
          role,
        };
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
                tso_service: tso_service_rx,
                region_service: region_service_rx,
                origin_wake: &origin_wake,
                origin_state: &origin_state,
              };
              pinned(|| infra_core::<B, S, _, _>(cfg, &mut input, boot_engine)).await
            }
            (Err(err), _) | (_, Err(err)) => Err(err),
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
                copr_cache: copr_slot_li.get(slot_idx).and_then(|rx| rx.try_recv().ok()),
                tso_mesh: tso_slot_li.get(slot_idx).and_then(|rx| rx.try_recv().ok()),
                region_mesh: region_slot_li
                  .get(slot_idx)
                  .and_then(|rx| rx.try_recv().ok()),
                stop,
              };
              pinned(|| {
                sql_core(
                  cfg,
                  runtime.plugin_set,
                  &ctx,
                  worker,
                  &mut channel,
                  boot_engine,
                )
              })
              .await
            }
            (Err(err), _) | (_, Err(err)) => Err(err),
          }
        };
        (boot, outcome)
      }
    },
  )
  .map_err(|err| Error::Runtime(Box::new(format!("topology boot failed: {err}"))))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(Box::new(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    ))));
  }
  let mut boot_li = Vec::with_capacity(result.len());
  let mut failure = None;
  for (boot, outcome) in result {
    boot_li.push(boot);
    if let Err(err) = outcome
      && (failure.is_none() || boot.role == CoreRole::Sql)
    {
      failure = Some(err);
    }
  }
  match failure {
    Some(err) => Err(Error::Runtime(Box::new(err))),
    None => Ok(boot_li),
  }
}
