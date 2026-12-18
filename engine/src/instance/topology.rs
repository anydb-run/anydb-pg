//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, pending},
  result::Result as CoreResult,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{EngineKind, LeaseOwnerId, TimeoutBudget, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchWorker};
use anydb_ddl::{GcAdvance, GcQueue, GcRun};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{GcCoordinator, KvClient, TiKvClient};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_usage::{
  DAY_MS, DEFAULT_FLUSH_DRAIN_LIMIT, HOUR_MS, UsageReceiver, UsageSender, channel_pair,
};
use hio::{
  CoreCtx, Either,
  chan::{MAsyncRx, MAsyncTx, RecvErr, TryRecvErr, mpmc},
  rt::{PlatWake, tuning::CoreState},
  select, spawn_local,
  time::{sleep, timeout},
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_sync::AbortSource;

use super::{
  CoreBoot, CoreRole, GC_ADVANCE_TTL_SEC, GC_LEASE_RENEW_INTERVAL_MS, GC_LEASE_TTL_MS,
  TopologyRuntime, USAGE_PRUNE_INTERVAL_MS, builder, cdc, infra_rpc_budget,
};
mod core_loop;

use core_loop::{infra_core, sql_core};

use crate::{
  cluster::NODE_LEASE_TTL_MS,
  engine::{
    EngineCtx, RuntimeInvalidation, StorageTransitionBatch, StorageTransitionRx,
    StorageTransitionTx,
  },
  sql::{pinned, util::unix_now_ms},
};

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 8192;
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
///
/// The catalog watch stream and the targeted user-revocation stream are merged
/// on receive, so a worker observes both cache invalidations and user session
/// terminations through one ordered endpoint.
pub struct InvalidationRx {
  watch: WatchWorker,
  user_rx: MAsyncRx<mpmc::Ring<RuntimeInvalidation>>,
}

impl InvalidationRx {
  /// Builds one worker endpoint over its watch stream and user-revoke stream.
  #[must_use]
  pub(crate) const fn new(
    watch: WatchWorker,
    user_rx: MAsyncRx<mpmc::Ring<RuntimeInvalidation>>,
  ) -> Self {
    Self { watch, user_rx }
  }

  /// Receives the next invalidation or targeted user revocation.
  ///
  /// # Errors
  ///
  /// Returns the receive error only once both streams are closed.
  pub async fn recv(&self) -> CoreResult<RuntimeInvalidation, RecvErr> {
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
type EndpointTx = MAsyncTx<mpmc::Ring<InvalidationRx>>;
/// Live wake handle, executor state and invalidation endpoint sender of one SQL core.
type WakePair = (usize, PlatWake, CoreState, EndpointTx);
/// Wake-pair receiver of the Infra core.
type WakeRx = MAsyncRx<mpmc::Ring<WakePair>>;
/// Single-slot channel routing the usage receiver to the Infra core.
type UsageRecvRx = MAsyncRx<mpmc::Ring<UsageReceiver>>;
/// Single-slot channel routing the exact storage transition receiver to the Infra core.
type StorageRecvRx = MAsyncRx<mpmc::Ring<StorageTransitionRx>>;
/// Completion sender of one SQL worker.
type DoneTx = MAsyncTx<mpmc::Ring<()>>;
/// Completion receiver of the Infra core.
type DoneRx = MAsyncRx<mpmc::Ring<()>>;
/// One worker core state reported to the Infra core, stored by dense core index.
type ReportedWake = Option<(PlatWake, CoreState, EndpointTx)>;
/// Shutdown receiver paired with a `CloseHandle`.
type StopRx = MAsyncRx<mpmc::Null>;

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  storage: &'a StorageTransitionTx,
  wake: &'a MAsyncTx<mpmc::Ring<WakePair>>,
  done: &'a DoneTx,
  /// Shutdown receiver observed by the core's background advisory renewal.
  stop: &'a StopRx,
}

/// Inputs of the dedicated Infra core.
struct InfraInput<'a> {
  stop: &'a StopRx,
  source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker_cnt: usize,
  wake_rx: &'a WakeRx,
  usage_recv: &'a UsageRecvRx,
  storage_recv: &'a StorageRecvRx,
  usage_mirror: Option<&'a UsageSender>,
  done_rx: &'a DoneRx,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
}

/// Runs a real `worker_core_cnt + 1` pinned topology on `hio::run_each` with default plugins.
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
  run_topology_with_plugin_set_and_usage(cfg, plugin_set, stop, source, None, worker)
}

/// Runs the pinned topology and mirrors every usage slice to `usage_mirror`.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_plugin_set_and_usage<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  usage_mirror: Option<UsageSender>,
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
      usage_mirror,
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
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  usage_recv_tx
    .try_send(usage_receiver)
    .map_err(|_| Error::Runtime(Box::new(String::from("usage receiver routing failed"))))?;
  let (storage_tx, storage_rx) = mpmc::bounded_async::<StorageTransitionBatch>(USAGE_RING_CAP);
  let (storage_recv_tx, storage_recv_rx) = mpmc::bounded_async::<StorageTransitionRx>(1);
  storage_recv_tx
    .try_send(storage_rx)
    .map_err(|_| Error::Runtime(Box::new(String::from("storage receiver routing failed"))))?;
  let (wake_tx, wake_rx) = mpmc::bounded_async::<WakePair>(core_cnt);
  let (done_tx, done_rx) = mpmc::bounded_async::<()>(core_cnt);
  let usage_mirror = runtime.usage_mirror.as_ref();
  let result = hio::run_each(core_cnt, place, |ctx| {
    let cfg = &cfg;
    let worker = &worker;
    let runtime = &runtime;
    let boot_engine = &runtime.boot;
    let usage_sender = &usage_sender;
    let storage_tx = &storage_tx;
    let wake_tx = &wake_tx;
    let done_tx = &done_tx;
    let done_rx = &done_rx;
    let wake_rx = &wake_rx;
    let usage_recv_rx = &usage_recv_rx;
    let storage_recv_rx = &storage_recv_rx;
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
        let origin_wake = ctx.local_wake();
        let origin_state = ctx.core_state().clone();
        let input = InfraInput {
          stop,
          source,
          worker_cnt,
          wake_rx,
          usage_recv: usage_recv_rx,
          storage_recv: storage_recv_rx,
          usage_mirror,
          done_rx,
          origin_wake: &origin_wake,
          origin_state: &origin_state,
        };
        pinned(|| infra_core::<B, S, _, _>(cfg, &input, boot_engine)).await
      } else {
        let channel = SqlChannel {
          usage: usage_sender,
          storage: storage_tx,
          wake: wake_tx,
          done: done_tx,
          stop,
        };
        pinned(|| sql_core(cfg, runtime.plugin_set, &ctx, worker, &channel, boot_engine)).await
      };
      (boot, outcome)
    }
  })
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
