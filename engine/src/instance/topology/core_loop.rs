use std::cell::RefCell;

use anydb_cdc::{DEFAULT_PENDING_CAP, InvalidationKey, WatchRouter};
use anydb_ddl::GcLeaseStamp;
use anydb_exec::parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker};
use anydb_plugin_core::PluginSet;
use anydb_usage::{
  HOUR_MS, SETTLE_GRACE_MS, UsageReceiver, UsageSender, UsageTarget, channel_pair,
  settleable_hour_from_ms,
};
use hio::{
  rt::{PlatWake, tuning::CoreState},
  spawn_local,
  topo::pin_verify,
};
use hio_chan::{
  AsyncTx, CloseHandle, MAsyncRx, MAsyncTx, Mux, mpmc, mpsc, oneshot::OneshotTx, spsc,
};
use hio_exec::timeout;
use hio_sync::AbortSource;

use super::{usage_batch::*, *};
use crate::{
  engine::{LOCAL_USAGE_BATCH_RING_CAP, LOCAL_USAGE_FLUSH_INTERVAL_MS, LocalUsageTx},
  instance::{
    CoreRole, builder, cdc, engine_key_of,
    gc_maint::{GcLeaseReq, MaintCursorState, ensure_gc_lease, run_holder_sweeps},
    index_recovery,
    infra::{CoreClient, SsiGcCursor, finish_node_shutdown, gc_ssi_epoch_tick},
    renew, with_core_client_mut,
  },
  sql::{flush_engine_table_locks, pinned, util::unix_now_ms},
};

mod infra;
mod report;

use self::{
  infra::infra_core,
  report::{LeasePublishStamp, drain_report_li},
};

/// Depth of the worker-to-Infra watermark/snapshot report ring.
const CORE_REPORT_CAP: usize = 256;
/// Depth of each Infra-to-worker watermark summary ring.
const WATERMARK_SUMMARY_CAP: usize = 64;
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

/// Cross-core channel bus allocated once per topology run.
pub(super) struct TopologyBus {
  usage_sender: UsageSender,
  usage_recv_rx: UsageRecvRx,
  report_tx: CoreReportTx,
  report_recv_rx: ReportRecvRx,
  wake_mux_rx: MuxSlotRx<WakePair>,
  wake_slot_li: Vec<ChanSlotRx<WakePair>>,
  done_mux_rx: MuxSlotRx<()>,
  done_slot_li: Vec<ChanSlotRx<()>>,
  infra_flushed_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  infra_flushed_rx: StopRx,
  usage_batch_mux_rx: UsageBatchMuxRx,
  usage_batch_slot_li: Vec<UsageBatchSlotRx>,
}

impl TopologyBus {
  pub(super) fn new(worker_cnt: usize) -> Result<Self> {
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
    Ok(Self {
      usage_sender,
      usage_recv_rx,
      report_tx,
      report_recv_rx,
      wake_mux_rx,
      wake_slot_li,
      done_mux_rx,
      done_slot_li,
      infra_flushed_slot,
      infra_flushed_rx,
      usage_batch_mux_rx,
      usage_batch_slot_li,
    })
  }
}

/// Shared read-only run configuration passed to each pinned or unpinned core.
pub(super) struct CoreRunCtx<'a, Boot, W, PostStop> {
  pub(super) cfg: &'a AnyDbConfig,
  pub(super) plugin_set: &'a PluginSet,
  pub(super) boot: &'a Boot,
  pub(super) worker: &'a W,
  pub(super) post_flush_stop: Option<&'a PostStop>,
  pub(super) stop: &'a StopRx,
  pub(super) source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) worker_cnt: usize,
  pub(super) require_pin: bool,
  pub(super) seed: bool,
}

/// Executes one core (Infra or SQL) and returns its boot record paired with its outcome.
pub(super) async fn run_core_task<B, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  ctx: CoreCtx,
  bus: &TopologyBus,
  run: &CoreRunCtx<'_, Boot, W, PostStop>,
) -> CoreBootOutcome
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
  let core_pinned = pin_verify(ctx.cpu.id);
  let role = if ctx.core_idx == 0 {
    CoreRole::Infra
  } else {
    CoreRole::Sql
  };
  let mut infra_flushed_tx = if role == CoreRole::Infra {
    bus.infra_flushed_slot.try_recv().ok()
  } else {
    None
  };
  let boot = CoreBoot {
    core_idx: ctx.core_idx,
    cpu_id: ctx.cpu.id,
    pinned: core_pinned,
    role,
  };
  if run.require_pin && !core_pinned {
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
    run_infra_core_entry::<B, S, _, _, _, _>(
      run.cfg,
      InfraRoute {
        stop: run.stop,
        source: run.source,
        worker_cnt: run.worker_cnt,
        wake_mux_rx: &bus.wake_mux_rx,
        done_mux_rx: &bus.done_mux_rx,
        usage_recv_rx: &bus.usage_recv_rx,
        usage_batch_mux_rx: &bus.usage_batch_mux_rx,
        report_recv_rx: &bus.report_recv_rx,
        infra_flushed_tx: infra_flushed_tx.take(),
        ctx: &ctx,
      },
      run.boot,
      run.post_flush_stop,
    )
    .await
  } else {
    run_sql_core_entry(
      run.cfg,
      run.plugin_set,
      (run.worker, run.post_flush_stop),
      SqlRoute {
        usage: &bus.usage_sender,
        usage_batch_slot_li: &bus.usage_batch_slot_li,
        report: &bus.report_tx,
        wake_slot_li: &bus.wake_slot_li,
        done_slot_li: &bus.done_slot_li,
        stop: run.stop,
        infra_flushed: &bus.infra_flushed_rx,
        seed: run.seed,
        ctx: &ctx,
      },
      run.boot,
    )
    .await
  };
  (boot, outcome)
}

/// Routed Infra-core channels handed from `run_topology_with_mode`.
struct InfraRoute<'a> {
  pub(super) stop: &'a StopRx,
  pub(super) source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) worker_cnt: usize,
  pub(super) wake_mux_rx: &'a MuxSlotRx<WakePair>,
  pub(super) done_mux_rx: &'a MuxSlotRx<()>,
  pub(super) usage_recv_rx: &'a UsageRecvRx,
  pub(super) usage_batch_mux_rx: &'a UsageBatchMuxRx,
  pub(super) report_recv_rx: &'a ReportRecvRx,
  pub(super) infra_flushed_tx: Option<CloseHandle<mpmc::Null>>,
  pub(super) ctx: &'a CoreCtx,
}

/// Routed SQL-core channels handed from `run_topology_with_mode`.
struct SqlRoute<'a> {
  pub(super) usage: &'a UsageSender,
  pub(super) usage_batch_slot_li: &'a [UsageBatchSlotRx],
  pub(super) report: &'a CoreReportTx,
  pub(super) wake_slot_li: &'a [ChanSlotRx<WakePair>],
  pub(super) done_slot_li: &'a [ChanSlotRx<()>],
  pub(super) stop: &'a StopRx,
  pub(super) infra_flushed: &'a StopRx,
  pub(super) seed: bool,
  pub(super) ctx: &'a CoreCtx,
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Latest GC lease leadership published by the Infra core.
  ///
  /// Returns `Some` for a multi-core worker or Infra engine, and `None` for a
  /// single-core local engine that has no cross-core summary ring.
  #[must_use]
  pub fn gc_lease_held_summary(&self) -> Option<bool> {
    with_core_client_mut(engine_key_of(self), |slot| match slot {
      Some(CoreClient::Worker(worker)) => {
        worker.drain_summary();
        Some(
          worker
            .last_summary
            .is_some_and(|summary| summary.gc_lease_held),
        )
      }
      Some(CoreClient::Infra(infra)) => Some(
        infra
          .coord
          .borrow()
          .summary()
          .is_some_and(|summary| summary.gc_lease_held),
      ),
      Some(CoreClient::Local(_)) | None => None,
    })
  }
}

/// Disk retention moves once per hour, so one sweep per hour is sufficient.
const USAGE_SWEEP_INTERVAL_MS: u64 = HOUR_MS;
/// Maximum time an idle catalog CDC feed may stay parked under heavy usage traffic.
const CDC_IDLE_POLL_MS: u64 = 50;
/// Minimum interval between lease writes triggered solely by `active_oldest` drift.
const ACTIVE_OLDEST_SYNC_MS: u64 = 1_000;

/// Records one published invalidation against the cores it was routed to.
fn record_published_invalidation(
  coordinator: &RefCell<NodeCoordinator>,
  key: InvalidationKey,
  ts: u64,
) {
  let mut coord = coordinator.borrow_mut();
  if let Some(org_id) = key.routing_org_id() {
    coord.advance_filtered_org_watermark(org_id, ts);
  } else {
    coord.record_broadcast_dispatched(ts);
  }
}

/// Drains locally submitted invalidations and records their routed targets.
fn drain_source_invalidation<B: KvStore + Clone + 'static>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B>,
  watch: &mut WatchRouter<PlatWake>,
  coordinator: &RefCell<NodeCoordinator>,
) -> CoreResult<(), String> {
  let mut processed = false;
  while let Ok(msg) = source.try_recv() {
    processed = true;
    let invalidation = RuntimeInvalidation::from(msg);
    engine.apply_invalidation(invalidation);
    cdc::publish_invalidation(watch, invalidation.key, invalidation.commit_ts)?;
    record_published_invalidation(coordinator, invalidation.key, invalidation.commit_ts.get());
  }
  if !processed {
    return cdc::drain_source_invalidation(source, engine, watch);
  }
  if watch.has_pending() {
    watch
      .pump(DEFAULT_PENDING_CAP)
      .map_err(|err| format!("invalidation pump failed: {err}"))?;
  }
  Ok(())
}

/// Flushes local usage, node core state, and signals completion on exit.
async fn finish_sql_core<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  core_slot: impl Sized,
  done: &mut DoneTx,
) {
  engine.flush_local_usage_shutdown().await;
  if let Err(err) = flush_engine_table_locks(engine, TimeoutBudget::empty()).await {
    log::warn!(
      "anydb: worker table lock shutdown cleanup failed: {}",
      err.message
    );
  }
  engine.flush_core_exit().await;
  drop(core_slot);
  send_done(done).await;
}

/// Notifies the Infra core that this SQL worker finished.
async fn send_done(done: &mut DoneTx) {
  if done.send(()).await.is_err() {
    log::warn!("anydb: Infra core closed the done channel before worker completion");
  }
}

/// Bounded fallback wait for Infra flush after `stop` has already closed.
const INFRA_FLUSH_WAIT_TIMEOUT_MS: u64 =
  USAGE_FLUSH_TIMEOUT_MS * 2 + USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS + 2_000;

/// One core boot record paired with its execution outcome.
type CoreBootOutcome = (CoreBoot, CoreResult<(), String>);

fn is_infra_symptom(err: &str) -> bool {
  err.contains("SQL worker did not report")
    || err.contains("dropped its invalidation endpoint")
    || err.contains("aborted on stop")
}

fn is_sql_symptom(err: &str) -> bool {
  err.contains("Infra core closed")
    || err.contains("Infra core did not publish")
    || (err.contains("org cache interest ") && err.contains(" closed"))
    || err.contains("aborted on stop")
}

fn failure_priority(role: CoreRole, err: &str) -> u8 {
  match role {
    CoreRole::Infra if !is_infra_symptom(err) => 0,
    CoreRole::Sql if !is_sql_symptom(err) => 1,
    CoreRole::Sql => 2,
    CoreRole::Infra => 3,
  }
}

/// Selects the highest-priority root failure across all topology cores.
pub(super) fn pick_root_failure(result: Vec<CoreBootOutcome>) -> (Vec<CoreBoot>, Option<String>) {
  let mut boot_li = Vec::with_capacity(result.len());
  let mut failure: Option<(u8, String)> = None;
  for (boot, outcome) in result {
    let role = boot.role;
    let core_idx = boot.core_idx;
    boot_li.push(boot);
    if let Err(err) = outcome {
      log::error!("anydb: {role:?} core {core_idx} failed: {err}");
      let prio = failure_priority(role, &err);
      if failure
        .as_ref()
        .is_none_or(|(best_prio, _)| prio < *best_prio)
      {
        failure = Some((prio, err));
      }
    }
  }
  (boot_li, failure.map(|(_, err)| err))
}

/// Merges a core loop outcome with its post-flush backend shutdown outcome.
fn merge_core_outcome(
  primary: CoreResult<(), String>,
  post_flush: CoreResult<(), String>,
) -> CoreResult<(), String> {
  match (primary, post_flush) {
    (Ok(()), Ok(())) => Ok(()),
    (Err(err), Ok(())) | (Ok(()), Err(err)) => Err(err),
    (Err(primary_err), Err(post_err)) => {
      log::error!("anydb: core post-flush backend shutdown also failed: {post_err}");
      Err(primary_err)
    }
  }
}

/// Runs the optional post-flush shutdown hook and merges its outcome with `primary`.
pub(super) async fn finish_with_post_stop<PostStop, Pfut>(
  core_idx: usize,
  primary: CoreResult<(), String>,
  post_flush_stop: Option<&PostStop>,
) -> CoreResult<(), String>
where
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let post_outcome = match post_flush_stop {
    Some(hook) => pinned(|| hook(core_idx)).await,
    None => Ok(()),
  };
  merge_core_outcome(primary, post_outcome)
}

/// Waits until Infra closes `infra_flushed` after `collector.flush`.
///
/// While `stop` remains open (sibling workers are still draining under
/// `shutdown_grace_ms`), this waits without a short wall-clock timeout so early
/// exiting workers never close shared backends ahead of Infra's final flush.
/// Once `stop` closes, a bounded fallback guards against core 0 exiting without
/// dropping `infra_flushed_tx`.
async fn wait_infra_usage_flushed(core_idx: usize, stop: &StopRx, infra_flushed: &StopRx) {
  if matches!(
    select(infra_flushed.recv(), stop.recv()).await,
    Either::Left(_)
  ) {
    return;
  }
  if timeout(
    Duration::from_millis(INFRA_FLUSH_WAIT_TIMEOUT_MS),
    infra_flushed.recv(),
  )
  .await
  .is_err()
  {
    log::warn!(
      "anydb: SQL core {core_idx} timed out waiting for Infra usage flush after stop; closing backend"
    );
  }
}

/// Resolves routed Infra channels and runs the Infra core (or post-flush stop on routing failure).
async fn run_infra_core_entry<B, S, Boot, Bf, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  mut route: InfraRoute<'_>,
  boot: &Boot,
  post_flush_stop: Option<&PostStop>,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let wake_mux = route
    .wake_mux_rx
    .try_recv()
    .map_err(|_| String::from("wake mux was not routed to the Infra core"));
  let done_mux = route
    .done_mux_rx
    .try_recv()
    .map_err(|_| String::from("done mux was not routed to the Infra core"));
  match (wake_mux, done_mux) {
    (Ok(wake_mux), Ok(done_mux)) => {
      let origin_wake = route.ctx.local_wake();
      let origin_state = route.ctx.core_state().clone();
      let mut input = InfraInput {
        stop: route.stop,
        source: route.source,
        worker_cnt: route.worker_cnt,
        wake_mux,
        usage_recv: route.usage_recv_rx,
        usage_batch_recv: route.usage_batch_mux_rx,
        report_recv: route.report_recv_rx,
        done_mux,
        infra_flushed_tx: route.infra_flushed_tx.take(),
        origin_wake: &origin_wake,
        origin_state: &origin_state,
      };
      pinned(|| infra_core::<B, S, _, _, _, _>(cfg, &mut input, boot, post_flush_stop)).await
    }
    (Err(err), _) | (_, Err(err)) => {
      drop(route.infra_flushed_tx.take());
      finish_with_post_stop(0, Err(err), post_flush_stop).await
    }
  }
}

/// Resolves routed SQL channels and runs one SQL core (or waits for Infra flush on routing failure).
async fn run_sql_core_entry<B, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  hooks: (&W, Option<&PostStop>),
  route: SqlRoute<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (_, post_flush_stop) = hooks;
  let slot_idx = route.ctx.core_idx.saturating_sub(1);
  let wake = route
    .wake_slot_li
    .get(slot_idx)
    .and_then(|rx| rx.try_recv().ok())
    .ok_or_else(|| String::from("wake sender was not routed to the SQL core"));
  let done = route
    .done_slot_li
    .get(slot_idx)
    .and_then(|rx| rx.try_recv().ok())
    .ok_or_else(|| String::from("done sender was not routed to the SQL core"));
  match (wake, done) {
    (Ok(wake), Ok(done)) => {
      let mut channel = SqlChannel {
        usage: route.usage,
        usage_batch: route
          .usage_batch_slot_li
          .get(slot_idx)
          .and_then(|rx| rx.try_recv().ok()),
        report: route.report,
        wake,
        done,
        stop: route.stop,
        infra_flushed: route.infra_flushed,
        seed: route.seed,
      };
      pinned(|| sql_core(cfg, plugin_set, route.ctx, hooks, &mut channel, boot)).await
    }
    (Err(err), _) | (_, Err(err)) => {
      wait_infra_usage_flushed(route.ctx.core_idx, route.stop, route.infra_flushed).await;
      finish_with_post_stop(route.ctx.core_idx, Err(err), post_flush_stop).await
    }
  }
}

/// Runs one SQL worker core and waits for Infra's post-usage-flush signal before closing backends.
async fn sql_core<B, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  hooks: (&W, Option<&PostStop>),
  channel: &mut SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (worker, post_flush_stop) = hooks;
  let outcome = run_sql_core_inner(cfg, plugin_set, ctx, worker, channel, boot).await;
  wait_infra_usage_flushed(ctx.core_idx, channel.stop, channel.infra_flushed).await;
  finish_with_post_stop(ctx.core_idx, outcome, post_flush_stop).await
}

async fn run_sql_core_inner<B, Boot, Bf, W, Fut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  worker: &W,
  channel: &mut SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (endpoint_tx, endpoint_rx) = mpmc::one_async::<InvalidationRx>();
  let (summary_tx, summary_rx) = spsc::bounded_async::<NodeWatermarkSummary>(WATERMARK_SUMMARY_CAP);
  if channel
    .wake
    .send((
      ctx.core_idx,
      ctx.local_wake(),
      ctx.core_state().clone(),
      endpoint_tx,
      summary_tx,
    ))
    .await
    .is_err()
  {
    send_done(&mut channel.done).await;
    return Err(String::from("Infra core closed the wake channel"));
  }
  let engine = match boot(cfg.clone(), ctx.core_idx).await {
    Ok(engine) => {
      if let Err(err) = engine.apply_plugin_set(plugin_set) {
        send_done(&mut channel.done).await;
        return Err(err.to_string());
      }
      if let Err(err) = engine.set_core_id(ctx.core_idx) {
        send_done(&mut channel.done).await;
        return Err(err.to_string());
      }
      Rc::new(engine)
    }
    Err(err) => {
      send_done(&mut channel.done).await;
      return Err(err.to_string());
    }
  };
  let core_slot =
    engine.register_worker_node_core(ctx.core_idx, channel.report.clone(), summary_rx);
  engine.set_org_interest_tx(ctx.core_idx, channel.report.clone());
  engine.set_usage_sink(channel.usage.sink());
  if let Some(batch_tx) = channel.usage_batch.take() {
    engine.set_local_usage_tx(batch_tx);
  }
  if channel.seed
    && let Err(err) = pinned(|| builder::bootstrap_default_catalog(&engine)).await
  {
    finish_sql_core(&engine, core_slot, &mut channel.done).await;
    return Err(err.to_string());
  }
  {
    let renew_engine = Rc::clone(&engine);
    let renew_stop = channel.stop.clone();
    spawn_local(renew::run_advisory_renewal(renew_engine, async move {
      let _ = renew_stop.recv().await;
    }));
  }
  let mut invalidation = match timeout(Duration::from_secs(5), endpoint_rx.recv()).await {
    Ok(Ok(endpoint)) => endpoint,
    Ok(Err(err)) => {
      finish_sql_core(&engine, core_slot, &mut channel.done).await;
      return Err(format!(
        "Infra core closed the invalidation endpoint: {err}"
      ));
    }
    Err(_) => {
      finish_sql_core(&engine, core_slot, &mut channel.done).await;
      return Err(String::from(
        "Infra core did not publish the invalidation endpoint",
      ));
    }
  };
  if let Some(endpoint) = invalidation.take_parallel_endpoint() {
    let (client, worker_service) = endpoint.split();
    engine.install_parallel_client(Rc::new(client));
    spawn_worker(worker_service);
  }
  // Databases are loaded lazily by the first session that names them, at a TSO
  // at or after the feed's start timestamp, so no eager cluster scan is needed.
  let report_abort = AbortSource::new();
  let report_token = report_abort.token();
  spawn_local_usage_flusher(Rc::clone(&engine), report_token.clone());
  // Mirror initial control watermark once; subsequent updates are pushed
  // event-driven after applying catalog invalidations.
  engine.report_applied_control_ts();
  let exit_engine = Rc::clone(&engine);
  let outcome = worker(ctx.core_idx, engine, invalidation).await;
  report_abort.abort();
  finish_sql_core(&exit_engine, core_slot, &mut channel.done).await;
  outcome
}
