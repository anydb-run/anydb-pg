//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, pending},
  result::Result as CoreResult,
  time::Duration,
};
use std::{env, rc::Rc, time::Instant};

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
  DAY_MS, HOUR_MS, UsageReceiver, UsageSender, channel_pair,
};
use hio::{
  CoreCtx, Either,
  chan::{
    AsyncRx, AsyncTx, MAsyncRx, MAsyncTx, Mux, OneshotTx, RecvErr, TryRecvErr, TrySendErr, mpmc,
    mpsc, spsc,
  },
  r#trait::PollMode,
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
pub(crate) const USAGE_RING_CAP: usize = 65_536;
/// Depth of the worker-to-Infra watermark/snapshot report ring.
pub(crate) const CORE_REPORT_CAP: usize = 256;
/// Depth of each Infra-to-worker watermark summary ring.
pub(crate) const WATERMARK_SUMMARY_CAP: usize = 64;
/// Bounded deadline granted to one usage flush pass.
pub(crate) const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;

/// Lightweight node-wide watermark summary broadcast by the Infra core.
///
/// Tracks the minimum applied control watermark across all active cores and,
/// when exactly one active core holds that minimum, its core index and the
/// second smallest watermark so it can prove its own commit fence in O(1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeWatermarkSummary {
  /// Smallest applied control watermark across all active cores.
  pub min1: u64,
  /// `(core_idx, min2)` when a single active core equals `min1`.
  pub sole_min: Option<(usize, u64)>,
  /// Oldest active serializable snapshot timestamp across all cores (`0` = none).
  pub oldest_snapshot_ts: u64,
  /// Authoritative node incarnation generation held by the Infra core.
  pub generation: Option<u64>,
}

impl NodeWatermarkSummary {
  /// Computes the node minimum when `core_idx` may prove `commit_ts`.
  #[inline]
  #[must_use]
  pub const fn min_with_commit(
    self,
    core_idx: usize,
    self_applied: u64,
    commit_ts: Option<u64>,
  ) -> u64 {
    let Some(commit) = commit_ts else {
      return self.min1;
    };
    let raised = if self_applied >= commit {
      self_applied
    } else {
      commit
    };
    match self.sole_min {
      Some((sole_idx, min2)) if sole_idx == core_idx => {
        if min2 <= raised {
          min2
        } else {
          raised
        }
      }
      _ => self.min1,
    }
  }
}

/// Worker-to-Infra report carrying watermark, snapshot, lifecycle or generation events.
pub enum CoreReport {
  /// Consumed control-plane watermark update of one core.
  Watermark { core_idx: usize, ts: u64 },
  /// Oldest active serializable snapshot start timestamp of one core (`0` = none).
  SnapshotMin { core_idx: usize, min_ts: u64 },
  /// Synchronous snapshot publication barrier executed by the Infra core.
  PublishSnapshot {
    core_idx: usize,
    min_ts: u64,
    budget: TimeoutBudget,
    ack_tx: OneshotTx<Result<Option<NodeWatermarkSummary>>>,
  },
  /// Worker core exit notification.
  CoreExit { core_idx: usize },
  /// Reads the authoritative node incarnation generation held by the Infra core.
  GetGeneration { ack_tx: OneshotTx<Option<u64>> },
  /// Reconciles a bumped node incarnation generation with the Infra core.
  SetGeneration {
    generation: u64,
    ack_tx: OneshotTx<u64>,
  },
}

/// Worker report sender type.
pub type CoreReportTx = MAsyncTx<mpsc::Ring<CoreReport>>;
/// Infra report receiver type.
pub type CoreReportRx = AsyncRx<mpsc::Ring<CoreReport>>;
/// Infra summary sender type.
pub type SummaryTx = AsyncTx<spsc::Ring<NodeWatermarkSummary>>;
/// Worker summary receiver type.
pub type SummaryRx = AsyncRx<spsc::Ring<NodeWatermarkSummary>>;

/// Per-instance coordinator state owned exclusively by the Infra core.
///
/// Maintains dense per-core watermark, liveness and snapshot tables without
/// locks or global registries.
pub struct NodeCoordinator {
  watermark_li: Vec<u64>,
  active_li: Vec<bool>,
  snapshot_li: Vec<u64>,
  generation: Option<u64>,
  summary_tx_li: Vec<Option<SummaryTx>>,
  summary_dirty_li: Vec<bool>,
  last_summary: Option<NodeWatermarkSummary>,
}

impl NodeCoordinator {
  /// Builds one coordinator for `core_cnt` cores (`0` is Infra, `1..core_cnt` are workers).
  #[must_use]
  pub fn new(core_cnt: usize, mut worker_tx_li: Vec<SummaryTx>) -> Self {
    let mut summary_tx_li = Vec::with_capacity(core_cnt);
    summary_tx_li.push(None);
    for tx in worker_tx_li.drain(..) {
      summary_tx_li.push(Some(tx));
    }
    while summary_tx_li.len() < core_cnt {
      summary_tx_li.push(None);
    }
    let mut coord = Self {
      watermark_li: vec![0; core_cnt],
      active_li: vec![true; core_cnt],
      snapshot_li: vec![0; core_cnt],
      generation: None,
      summary_tx_li,
      summary_dirty_li: vec![false; core_cnt],
      last_summary: None,
    };
    coord.recompute_and_mark();
    coord
  }

  /// Applies one worker report and schedules summary rebroadcast when changed.
  pub fn apply_report(&mut self, report: CoreReport) {
    match report {
      CoreReport::Watermark { core_idx, ts } => {
        self.advance_watermark(core_idx, ts);
      }
      CoreReport::SnapshotMin { core_idx, min_ts } => {
        self.set_snapshot_min(core_idx, min_ts);
      }
      CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        ack_tx,
        ..
      } => {
        self.set_snapshot_min(core_idx, min_ts);
        let _ = ack_tx.send(Err(Error::runtime(
          "PublishSnapshot requires the Infra core publisher",
        )));
      }
      CoreReport::CoreExit { core_idx } => {
        self.mark_inactive(core_idx);
      }
      CoreReport::GetGeneration { ack_tx } => {
        let _ = ack_tx.send(self.generation);
      }
      CoreReport::SetGeneration { generation, ack_tx } => {
        let value = self.record_generation(generation);
        let _ = ack_tx.send(value);
      }
    }
  }

  /// Advances one core's consumed watermark monotonically.
  pub fn advance_watermark(&mut self, core_idx: usize, ts: u64) -> bool {
    let Some(slot) = self.watermark_li.get_mut(core_idx) else {
      return false;
    };
    if ts > *slot {
      *slot = ts;
      self.recompute_and_mark();
      return true;
    }
    false
  }

  /// Updates one core's oldest active serializable snapshot (`0` = none).
  pub fn set_snapshot_min(&mut self, core_idx: usize, min_ts: u64) -> bool {
    let Some(slot) = self.snapshot_li.get_mut(core_idx) else {
      return false;
    };
    if *slot != min_ts {
      *slot = min_ts;
      self.recompute_and_mark();
      return true;
    }
    false
  }

  /// Marks one core inactive and clears its snapshot contribution.
  pub fn mark_inactive(&mut self, core_idx: usize) {
    let mut changed = false;
    if let Some(active) = self.active_li.get_mut(core_idx)
      && *active
    {
      *active = false;
      changed = true;
    }
    if let Some(snapshot) = self.snapshot_li.get_mut(core_idx)
      && *snapshot != 0
    {
      *snapshot = 0;
      changed = true;
    }
    if let Some(dirty) = self.summary_dirty_li.get_mut(core_idx) {
      *dirty = false;
    }
    if changed {
      self.recompute_and_mark();
    }
  }

  /// Records the node incarnation generation, retaining the highest durable value.
  pub fn record_generation(&mut self, generation: u64) -> u64 {
    let next = self
      .generation
      .map_or(generation, |current| current.max(generation));
    if self.generation != Some(next) {
      self.generation = Some(next);
      self.recompute_and_mark();
    }
    next
  }

  /// Current authoritative node incarnation generation.
  #[inline]
  #[must_use]
  pub const fn generation(&self) -> Option<u64> {
    self.generation
  }

  /// Latest computed watermark summary across active cores.
  #[inline]
  #[must_use]
  pub const fn summary(&self) -> Option<NodeWatermarkSummary> {
    self.last_summary
  }

  /// Oldest active serializable snapshot timestamp across all active cores.
  #[inline]
  #[must_use]
  pub fn oldest_snapshot_ts(&self) -> Option<u64> {
    self
      .last_summary
      .map(|summary| summary.oldest_snapshot_ts)
      .filter(|&ts| ts != 0)
  }

  /// Whether at least one worker still owes a summary delivery retry.
  #[must_use]
  pub fn has_pending_summaries(&self) -> bool {
    self.summary_dirty_li.iter().any(|&dirty| dirty)
  }

  /// Recomputes the summary and flags all active workers when it changed.
  fn recompute_and_mark(&mut self) {
    let next = compute_watermark_summary(
      &self.watermark_li,
      &self.active_li,
      &self.snapshot_li,
      self.generation,
    );
    if next != self.last_summary {
      self.last_summary = next;
      if next.is_some() {
        for (idx, dirty) in self.summary_dirty_li.iter_mut().enumerate() {
          if self.active_li.get(idx).copied().unwrap_or(false)
            && self.summary_tx_li.get(idx).and_then(Option::as_ref).is_some()
          {
            *dirty = true;
          }
        }
      }
    }
  }

  /// Flushes the latest summary to every dirty worker without dropping on backpressure.
  pub fn flush_summaries(&mut self) {
    let Some(summary) = self.last_summary else {
      return;
    };
    for (idx, dirty) in self.summary_dirty_li.iter_mut().enumerate() {
      if !*dirty {
        continue;
      }
      let Some(tx_slot) = self.summary_tx_li.get_mut(idx) else {
        *dirty = false;
        continue;
      };
      let Some(tx) = tx_slot.as_ref() else {
        *dirty = false;
        continue;
      };
      match tx.try_send(summary) {
        Ok(()) => *dirty = false,
        Err(TrySendErr::Full(_)) => {}
        Err(TrySendErr::Closed(_)) => {
          *dirty = false;
          *tx_slot = None;
        }
      }
    }
  }
}

/// Computes the global minimum, sole slowest core and oldest snapshot in one pass.
fn compute_watermark_summary(
  watermark_li: &[u64],
  active_li: &[bool],
  snapshot_li: &[u64],
  generation: Option<u64>,
) -> Option<NodeWatermarkSummary> {
  let mut min1: Option<u64> = None;
  let mut min1_idx = 0_usize;
  let mut min1_cnt = 0_usize;
  let mut min2: Option<u64> = None;
  let mut oldest_snapshot: Option<u64> = None;
  for (idx, (&ts, &active)) in watermark_li.iter().zip(active_li.iter()).enumerate() {
    if !active {
      continue;
    }
    match min1 {
      None => {
        min1 = Some(ts);
        min1_idx = idx;
        min1_cnt = 1;
      }
      Some(cur) if ts < cur => {
        min2 = Some(cur);
        min1 = Some(ts);
        min1_idx = idx;
        min1_cnt = 1;
      }
      Some(cur) if ts == cur => {
        min1_cnt = min1_cnt.saturating_add(1);
      }
      Some(_) => {
        if min2.is_none_or(|second| ts < second) {
          min2 = Some(ts);
        }
      }
    }
    if let Some(&snap) = snapshot_li.get(idx)
      && snap != 0
      && oldest_snapshot.is_none_or(|cur| snap < cur)
    {
      oldest_snapshot = Some(snap);
    }
  }
  let min1 = min1?;
  let sole_min = if min1_cnt == 1 {
    Some((min1_idx, min2.unwrap_or(u64::MAX)))
  } else {
    None
  };
  Some(NodeWatermarkSummary {
    min1,
    sole_min,
    oldest_snapshot_ts: oldest_snapshot.unwrap_or(0),
    generation,
  })
}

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
  user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>,
}

impl InvalidationRx {
  /// Builds one worker endpoint over its watch stream and user-revoke stream.
  #[must_use]
  pub(crate) const fn new(
    watch: WatchWorker,
    user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>,
  ) -> Self {
    Self { watch, user_rx }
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
/// Single-slot handoff routing the exact storage transition receiver to the Infra core.
type StorageRecvRx = MAsyncRx<mpmc::One<StorageTransitionRx>>;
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

type MuxSlotRx<T> = MAsyncRx<mpmc::One<Mux<spsc::Ring<T>>>>;
type ChanSlotRx<T> = MAsyncRx<mpmc::One<AsyncTx<spsc::Ring<T>>>>;
type MuxSlotPair<T> = (MuxSlotRx<T>, Vec<ChanSlotRx<T>>);

fn handoff_one<T: Send>(val: T, err_msg: &'static str) -> Result<MAsyncRx<mpmc::One<T>>> {
  let (tx, rx) = mpmc::one_async::<T>();
  tx.try_send(val)
    .map_err(|_| Error::Runtime(Box::new(String::from(err_msg))))?;
  Ok(rx)
}

fn spsc_mux_slots<T: Send>(worker_cnt: usize, label: &str) -> Result<MuxSlotPair<T>> {
  let mut mux = Mux::<spsc::Ring<T>>::new();
  let mut slot_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (slot_tx, slot_rx) = mpmc::one_async::<AsyncTx<spsc::Ring<T>>>();
    slot_tx
      .try_send(mux.bounded_async_tx(1))
      .map_err(|_| Error::Runtime(Box::new(format!("{label} sender routing failed"))))?;
    slot_li.push(slot_rx);
  }
  Ok((handoff_one(mux, "mux routing failed")?, slot_li))
}

/// Resolves the optional SQL-core busy-poll budget from `ANYDB_BUSY_POLL_US`.
fn sql_poll_mode_from_env() -> PollMode {
  env::var("ANYDB_BUSY_POLL_US")
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok())
    .filter(|&us| us > 0)
    .map_or(PollMode::Interrupt, |us| PollMode::BusyPoll { us })
}

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  storage: &'a StorageTransitionTx,
  report: &'a CoreReportTx,
  wake: WakeTx,
  done: DoneTx,
  copr_cache: Option<super::copr_cache::Installer>,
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
  storage_recv: &'a StorageRecvRx,
  report_recv: &'a ReportRecvRx,
  usage_mirror: Option<&'a UsageSender>,
  done_mux: DoneMux,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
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
  let usage_recv_rx = handoff_one(usage_receiver, "usage receiver routing failed")?;
  // Retained on `mpmc::bounded_async`: `StorageTransitionTx` is defined in
  // `engine/storage_usage.rs`, outside this change scope.
  let (storage_tx, storage_rx) = mpmc::bounded_async::<StorageTransitionBatch>(USAGE_RING_CAP);
  let storage_recv_rx = handoff_one(storage_rx, "storage receiver routing failed")?;
  // Retained on `mpsc::bounded_async`: `CoreReportTx` is cloned across tasks in
  // `cluster/lease.rs`, outside this change scope.
  let (report_tx, report_rx) = mpsc::bounded_async::<CoreReport>(CORE_REPORT_CAP);
  let report_recv_rx = handoff_one(report_rx, "node report receiver routing failed")?;
  let (wake_mux_rx, wake_slot_li) = spsc_mux_slots::<WakePair>(worker_cnt, "wake")?;
  let (done_mux_rx, done_slot_li) = spsc_mux_slots::<()>(worker_cnt, "done")?;
  let copr_slot_li = super::copr_cache::prepare_slots(cfg.copr_cache_cfg(), worker_cnt)?;
  let usage_mirror = runtime.usage_mirror.as_ref();
  let sql_poll_mode = sql_poll_mode_from_env();
  let result = hio::run_each_with(
    core_cnt,
    place,
    |core_idx, _cpu, builder| {
      if core_idx == 0 {
        builder.poll_mode(PollMode::Interrupt)
      } else {
        builder.numa_local(true).poll_mode(sql_poll_mode)
      }
    },
    |ctx| {
      let cfg = &cfg;
      let worker = &worker;
      let runtime = &runtime;
      let boot_engine = &runtime.boot;
      let usage_sender = &usage_sender;
      let storage_tx = &storage_tx;
      let report_tx = &report_tx;
      let wake_slot_li = &wake_slot_li;
      let done_slot_li = &done_slot_li;
      let copr_slot_li = &copr_slot_li;
      let wake_mux_rx = &wake_mux_rx;
      let done_mux_rx = &done_mux_rx;
      let usage_recv_rx = &usage_recv_rx;
      let storage_recv_rx = &storage_recv_rx;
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
                storage_recv: storage_recv_rx,
                report_recv: report_recv_rx,
                usage_mirror,
                done_mux,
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
                storage: storage_tx,
                report: report_tx,
                wake,
                done,
                copr_cache: copr_slot_li.get(slot_idx).and_then(|rx| rx.try_recv().ok()),
                stop,
              };
              pinned(|| sql_core(cfg, runtime.plugin_set, &ctx, worker, &mut channel, boot_engine))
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
