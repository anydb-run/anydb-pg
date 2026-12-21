use std::cell::RefCell;

use anydb_base::OrgId;
use anydb_cdc::WatchRouter;
use anydb_exec::parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker};
use anydb_kv::GcLeaseStamp;
use anydb_usage::{
  SETTLE_GRACE_MS, UsageStore, UsageTarget, meta_retention_range, raw_retention_range,
  settleable_hour_from_ms,
};
use hio::rt::PlatWake;

use super::{usage_batch::*, *};
use crate::{
  engine::LOCAL_USAGE_FLUSH_INTERVAL_MS,
  instance::{
    copr_cache,
    gc_maint::{GcLeaseReq, MaintCursorState, ensure_gc_lease, run_holder_sweeps},
    infra::{SsiGcCursor, gc_ssi_epoch_tick},
    renew,
  },
};

/// Disk retention moves once per hour, so one sweep per hour is sufficient.
const USAGE_SWEEP_INTERVAL_MS: u64 = HOUR_MS;
/// Maximum time an idle catalog CDC feed may stay parked under heavy usage traffic.
const CDC_IDLE_POLL_MS: u64 = 50;
/// Minimum interval between lease writes triggered solely by `active_oldest` drift.
const ACTIVE_OLDEST_SYNC_MS: u64 = 1_000;

/// Flushes local usage, node core state, and signals completion on exit.
async fn finish_sql_core<B: KvClient>(
  engine: &Rc<EngineCtx<B>>,
  core_slot: impl Sized,
  done: &mut DoneTx,
) {
  engine.flush_local_usage_shutdown().await;
  if let Err(err) =
    crate::sql::flush_engine_table_locks(engine, TimeoutBudget::empty()).await
  {
    log::warn!("anydb: worker table lock shutdown cleanup failed: {}", err.message);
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

/// Runs one SQL worker core.
pub(super) async fn sql_core<B, Boot, Bf, W, Fut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  worker: &W,
  channel: &mut SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvClient,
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
  let _copr_guard = copr_cache::install(channel.copr_cache.take());
  let _mesh_guard = install_node_mesh(channel.tso_mesh.take(), channel.region_mesh.take());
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
  engine.install_meta_usage_sink();
  let core_slot =
    engine.register_worker_node_core(ctx.core_idx, channel.report.clone(), summary_rx);
  engine.set_org_interest_tx(ctx.core_idx, channel.report.clone());
  engine.set_usage_sink(channel.usage.sink());
  if let Some(batch_tx) = channel.usage_batch.take() {
    engine.set_local_usage_tx(batch_tx);
  }
  if let Err(err) = pinned(|| builder::bootstrap_default_catalog(&engine)).await {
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

/// PostgreSQL org-destroy hook owned by the Infra core thread.
///
/// Worker threads install their own hook for interactive `DROP ORG`; recovery
/// runs on the Infra core, so the same idempotent teardown must be registered
/// on this thread before the GC lease holder scans durable tasks.
struct InfraPgOrgDestroy<B: KvClient> {
  engine: Rc<EngineCtx<B>>,
  store: anydb_org::TiKvOrgStore<B>,
}

impl<B: KvClient> InfraPgOrgDestroy<B> {
  async fn finish_db_teardown(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> core::result::Result<(), anydb_org::OrgDestroyError> {
    let task = self
      .store
      .get_org_destroy_task(org_id, budget)
      .await
      .map_err(anydb_org::OrgDestroyError::new)?
      .ok_or_else(|| anydb_org::OrgDestroyError::new("pg org destroy task is missing"))?;
    self
      .engine
      .admin_plane()
      .purge_org_admin_rows(org_id, budget)
      .await
      .map_err(anydb_org::OrgDestroyError::new)?;
    if task.dbs_cleared {
      return Ok(());
    }
    self
      .engine
      .recover_org_destroy(org_id, budget)
      .await
      .map_err(|err| {
        anydb_org::OrgDestroyError::new(format!("{} ({})", err.message, err.sqlstate))
      })?;
    self
      .store
      .mark_org_destroy_dbs_cleared(org_id, budget)
      .await
      .map_err(anydb_org::OrgDestroyError::new)
  }
}

impl<B: KvClient> anydb_org::OrgDestroySpi for InfraPgOrgDestroy<B> {
  type Error = anydb_org::OrgDestroyError;

  async fn prepare_org_destroy(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> core::result::Result<u64, Self::Error> {
    self.finish_db_teardown(org_id, budget).await?;
    Ok(0)
  }

  async fn finish_org_destroy(
    &self,
    org_id: OrgId,
    _reclaim_token: u64,
    budget: TimeoutBudget,
  ) -> core::result::Result<(), Self::Error> {
    self.finish_db_teardown(org_id, budget).await
  }
}

/// Last published node-lease stamp tracked by the Infra core.
struct LeasePublishStamp {
  ms: u64,
  ver: u64,
  oldest: u64,
}

type PublishWaiter = (TimeoutBudget, OneshotTx<Result<SnapshotPublishAck>>);

/// Drains queued reports and group-commits pending `PublishSnapshot` waiters.
async fn drain_report_li<B: KvClient>(
  report_rx: &CoreReportRx,
  engine: &EngineCtx<B>,
  coordinator: &RefCell<NodeCoordinator>,
  watch: &mut WatchRouter<PlatWake>,
  lease_stamp: &mut LeasePublishStamp,
  initial: Option<CoreReport>,
) {
  let mut publish_li: Vec<PublishWaiter> = Vec::new();
  let mut pending_report = initial;
  while let Some(report) = pending_report.take().or_else(|| report_rx.try_recv().ok()) {
    match report {
      CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        budget,
        ack_tx,
      } => {
        coordinator.borrow_mut().set_snapshot_min(core_idx, min_ts);
        publish_li.push((budget, ack_tx));
      }
      CoreReport::OrgCacheInterest {
        core_idx,
        org_id,
        active,
      } => {
        coordinator
          .borrow_mut()
          .set_org_interest(core_idx, org_id, active);
        watch.set_org_interest(core_idx, org_id, active);
      }
      CoreReport::OrgCacheInterestSync { ack_tx } => {
        let _ = ack_tx.send(());
      }
      other => coordinator.borrow_mut().apply_report(other),
    }
  }
  coordinator.borrow_mut().flush_summaries();
  if publish_li.is_empty() {
    return;
  }
  let mut budget = publish_li[0].0;
  for &(next, _) in &publish_li[1..] {
    if next.effective_deadline().is_none()
      || matches!((budget.effective_deadline(), next.effective_deadline()), (Some(c), Some(n)) if n > c)
    {
      budget = next;
    }
  }
  match engine.publish_node_lease_returning(budget).await {
    Ok((lease, generation)) => {
      lease_stamp.ms = unix_now_ms();
      lease_stamp.ver = engine.node_applied_control_ts();
      lease_stamp.oldest = engine.oldest_active_start_ts();
      let lease_pair = lease.map(|l| (l, engine.lease.tso_wall_offset_ms.get()));
      let summary = {
        let mut coord = coordinator.borrow_mut();
        coord.record_generation(generation);
        coord.record_lease(lease_pair);
        coord.flush_summaries();
        coord.summary()
      };
      let ack = SnapshotPublishAck {
        summary,
        lease,
        generation,
      };
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Ok(ack));
      }
    }
    Err(err) => {
      let msg = err.to_string();
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Err(Error::runtime(msg.clone())));
      }
    }
  }
}

/// Runs the dedicated Infra core until the stop channel closes.
pub(super) async fn infra_core<B, S, Boot, Bf>(
  cfg: &AnyDbConfig,
  input: &mut InfraInput<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvClient,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
{
  let engine = Rc::new(boot(cfg.clone(), 0).await.map_err(|err| err.to_string())?);
  let mesh_abort = AbortSource::new();
  match (
    input.tso_service.try_recv(),
    input.region_service.try_recv(),
    engine.runtime.gc.as_ref().map(Rc::clone),
  ) {
    (Ok(tso), Ok(region), Some(pd)) => {
      let tok = mesh_abort.token();
      tso(Rc::clone(&pd), tok.clone());
      region(pd, tok);
    }
    // A simulated engine has no PD client; drop the starters so worker rings
    // close immediately instead of parking on an absent service.
    (tso, region, _) => {
      drop(tso);
      drop(region);
    }
  }
  let recovery_store = engine.org_store().map_err(|err| err.to_string())?;
  anydb_org::register_org_destroy_handler(
    EngineKind::Pg,
    Rc::new(InfraPgOrgDestroy {
      engine: Rc::clone(&engine),
      store: recovery_store,
    }),
  );
  let mut reported_li: Vec<ReportedWake> = (0..input.worker_cnt).map(|_| None).collect();
  let mut reported_cnt = 0_usize;
  while reported_cnt < input.worker_cnt {
    let (core, wake, state, endpoint_tx, summary_tx) =
      timeout(Duration::from_secs(5), input.wake_mux.recv_async())
        .await
        .map_err(|_| {
          format!(
            "SQL worker did not report its core state ({}/{})",
            reported_cnt, input.worker_cnt
          )
        })?
        .map_err(|err| err.to_string())?;
    let slot = core
      .checked_sub(1)
      .and_then(|index| reported_li.get_mut(index))
      .ok_or_else(|| format!("SQL core {core} reported an out-of-range index"))?;
    if slot.is_some() {
      return Err(format!("SQL core {core} reported its core state twice"));
    }
    *slot = Some((wake, state, endpoint_tx, summary_tx));
    reported_cnt = reported_cnt.saturating_add(1);
  }
  let mut endpoint_tx_li: Vec<EndpointTx> = Vec::with_capacity(input.worker_cnt);
  let mut summary_tx_li: Vec<SummaryTx> = Vec::with_capacity(input.worker_cnt);
  let mut wake_state_li = Vec::with_capacity(input.worker_cnt + 1);
  wake_state_li.push((input.origin_wake.clone(), input.origin_state.clone()));
  for pair in reported_li {
    let (wake, state, endpoint_tx, summary_tx) =
      pair.ok_or_else(|| String::from("missing SQL worker core state"))?;
    wake_state_li.push((wake, state));
    endpoint_tx_li.push(endpoint_tx);
    summary_tx_li.push(summary_tx);
  }
  let mut report_rx = input
    .report_recv
    .try_recv()
    .map_err(|_| String::from("node report receiver was not routed to the Infra core"))?;
  let coordinator = Rc::new(RefCell::new(NodeCoordinator::new(
    input.worker_cnt + 1,
    summary_tx_li,
  )));
  let _core_slot = engine.register_infra_node_core(Rc::clone(&coordinator));
  engine.report_applied_control_ts();
  coordinator.borrow_mut().flush_summaries();
  let watcher = ChangeWatcher::new_with_state(0, wake_state_li, MESH_RING_CAP)
    .map_err(|err| format!("invalidation watcher: {err}"))?;
  let (mut watch, worker_li) = watcher
    .split()
    .map_err(|err| format!("invalidation watcher split: {err}"))?;
  for worker in &worker_li {
    watch
      .watch_sys_meta(worker.core(), Vec::new())
      .map_err(|err| format!("invalidation watcher subscription: {err}"))?;
  }
  watch.enable_org_routing();
  // Capture the feed start before publishing worker endpoints, so the SQL
  // workers' initial catalog snapshots never precede the CDC replay window.
  let start_ts = Tso::new(
    engine
      .store
      .tso
      .tso()
      .await
      .map_err(|err| format!("infra feed start timestamp: {err}"))?,
  );
  let backend = engine.kv_backend();
  let keyspace_id = engine.store.keyspace.id().get();
  let mut cdc =
    cdc::CatalogFeed::<S>::open(&engine, start_ts, start_ts).map_err(|err| err.to_string())?;
  let receiver = input
    .usage_recv
    .try_recv()
    .map_err(|_| String::from("usage receiver was not routed to the Infra core"))?;
  let mut usage_batch_mux = input
    .usage_batch_recv
    .try_recv()
    .map_err(|_| String::from("usage batch mux was not routed to the Infra core"))?;
  let usage_store = engine.usage_store().map_err(|err| err.to_string())?;
  let usage_abort = AbortSource::new();
  let usage_abort_tok = usage_abort.token();
  let mut collector = receiver
    .into_collector(engine.node_id.get())
    .with_engine(EngineKind::Pg);
  let mut user_tx_li: Vec<Option<AsyncTx<spsc::Ring<RuntimeInvalidation>>>> =
    (0..input.worker_cnt).map(|_| None).collect();
  let mut signal_tx_li: Vec<Option<NodeSignalTx>> = (0..input.worker_cnt).map(|_| None).collect();
  let mut parallel_ep_li: Vec<Option<ParallelEndpoint>> =
    ParallelEndpoint::build(input.worker_cnt, PARALLEL_QUEUE_CAP)
      .into_iter()
      .map(Some)
      .collect();
  for worker in worker_li {
    let core = worker.core();
    let tx = endpoint_tx_li
      .get_mut(core.saturating_sub(1))
      .ok_or_else(|| format!("missing invalidation endpoint for core {core}"))?;
    let (user_tx, user_rx) = spsc::bounded_async::<RuntimeInvalidation>(MESH_RING_CAP);
    let (signal_tx, signal_rx) = signal_fanout_pair();
    *user_tx_li
      .get_mut(core.saturating_sub(1))
      .ok_or_else(|| format!("missing user invalidation slot for core {core}"))? = Some(user_tx);
    *signal_tx_li
      .get_mut(core.saturating_sub(1))
      .ok_or_else(|| format!("missing signal fanout slot for core {core}"))? = Some(signal_tx);
    let mut endpoint = InvalidationRx::new(worker, user_rx).with_signal_rx(signal_rx);
    if let Some(parallel) = core
      .checked_sub(1)
      .and_then(|index| parallel_ep_li.get_mut(index))
      .and_then(Option::take)
    {
      endpoint = endpoint.with_parallel_endpoint(parallel);
    }
    tx.send(endpoint)
      .await
      .map_err(|_| format!("SQL core {core} dropped its invalidation endpoint"))?;
  }
  let stop_rx = input.stop.clone();
  spawn_local(async move {
    // A closed sender is the normal graceful-stop signal of the stop bus, so
    // the abort must fire without reporting a spurious warning.
    if let Err(err) = stop_rx.recv().await {
      log::debug!("anydb: infra usage abort wait closed before shutdown: {err}");
    }
    usage_abort.abort();
  });
  let mut done_cnt = 0_usize;
  let mut gc_epoch = 1_u64;
  let mut gc_maint = MaintCursorState::default();
  let mut ssi_gc_cursor = SsiGcCursor::default();
  let gc_owner_id = engine.gc_lease_owner_id();
  let usage_interval = Duration::from_millis(cfg.usage_flush_interval_ms.max(1));
  let mut last_gc_ms = 0_u64;
  let mut last_usage_sweep_ms = 0_u64;
  let mut lease_stamp = LeasePublishStamp {
    ms: 0,
    ver: 0,
    oldest: 0,
  };
  let mut cdc_backoff_ms = 0_u64;
  let mut cdc_retry_at_ms = 0_u64;
  let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
  // An injected static backend owns its GC control plane; a real cluster always
  // installs a PD source. Report the absent source once instead of silently
  // disabling every GC tick.
  let gc_pd = engine.runtime.gc.as_deref();
  if gc_pd.is_none() {
    log::warn!("anydb: infra GC control plane is unavailable; GC advance stays disabled");
  }
  // A dropped source or report channel wakes the loop once; pending keeps the
  // core from busy-spinning on a permanently closed receiver.
  let mut source_open = true;
  let mut report_open = true;
  // A feed body that reports nothing ready returns immediately, so only that
  // case caps the wait window; a parking feed wakes on its own branch.
  let mut cdc_idle = false;
  let mut cdc_idle_until_ms = 0_u64;
  loop {
    if matches!(input.stop.try_recv(), Err(TryRecvErr::Closed)) {
      break;
    }
    while input.done_mux.try_recv().is_ok() {
      done_cnt = done_cnt.saturating_add(1);
    }
    if done_cnt >= input.worker_cnt {
      break;
    }
    drain_report_li(
      &report_rx,
      &engine,
      &coordinator,
      &mut watch,
      &mut lease_stamp,
      None,
    )
    .await;
    // One select drives CDC, local DDL wakeups, worker reports, shutdown,
    // worker completion and the nearest lease/usage/GC deadline, so the core
    // never runs two independent timers with their own jitter.
    let now_ms = unix_now_ms();
    if cdc_idle && now_ms >= cdc_idle_until_ms {
      cdc_idle = false;
      cdc_idle_until_ms = 0;
    }
    let usage_wait = collector
      .flush_in(Instant::now(), usage_interval)
      .unwrap_or(Duration::from_millis(LOCAL_USAGE_FLUSH_INTERVAL_MS));
    let lease_due = if lease_stamp.ms == 0 {
      now_ms
    } else {
      lease_stamp.ms.saturating_add(NODE_LEASE_TTL_MS / 3)
    };
    let gc_due = if last_gc_ms == 0 {
      now_ms
    } else {
      last_gc_ms.saturating_add(GC_LEASE_RENEW_INTERVAL_MS)
    };
    let mut wait_ms = lease_due.min(gc_due).saturating_sub(now_ms);
    if cdc_idle {
      wait_ms = wait_ms.min(cdc_idle_until_ms.saturating_sub(now_ms));
    }
    if coordinator.borrow().has_pending_summaries() {
      wait_ms = wait_ms.min(1);
    }
    // A saturated router ring must never park the core long enough to serve a
    // stale descriptor: keep pumping the pending mesh before the deadline.
    if watch.has_pending() {
      wait_ms = 0;
    }
    // A failed feed is retried after an exponential backoff instead of
    // spinning on the same terminal error, but the periodic control block
    // below still runs on every wake-up.
    if cdc_retry_at_ms > now_ms {
      wait_ms = wait_ms.min(cdc_retry_at_ms.saturating_sub(now_ms));
    }
    let source_next = async {
      if source_open {
        input.source.recv().await
      } else {
        pending().await
      }
    };
    let report_next = async {
      if report_open {
        report_rx.recv().await
      } else {
        pending().await
      }
    };
    // A feed body that already reported "nothing ready" is parked for the
    // bounded window instead of being polled again immediately.
    let cdc_next = async {
      if cdc_idle || unix_now_ms() < cdc_retry_at_ms {
        pending().await
      } else {
        cdc.next().await
      }
    };
    let event = select(
      select(
        select(cdc_next, source_next),
        select(
          input.stop.recv(),
          select(input.done_mux.recv_async(), report_next),
        ),
      ),
      select(
        sleep(usage_wait.min(Duration::from_millis(wait_ms))),
        pending::<()>(),
      ),
    )
    .await;
    match event {
      // Only clear `cdc_idle` once the idle backoff window has actually elapsed.
      Either::Right(Either::Left(())) => {
        if unix_now_ms() >= cdc_idle_until_ms {
          cdc_idle = false;
          cdc_idle_until_ms = 0;
        }
      }
      Either::Right(Either::Right(())) => {}
      Either::Left(Either::Left(Either::Left(batch))) => match batch {
        Ok(Some(batch)) => {
          // The feed delivered committed rows again, so the reconnect gap is
          // re-confirmed before the next status query observes it.
          engine.end_cdc_gap();
          coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
          for &(key, commit_ts) in &coalesced_li {
            engine.apply_cdc_invalidation(key, commit_ts);
            cdc::publish_invalidation(&mut watch, key, commit_ts)?;
            if let Some(org_id) = key.routing_org_id() {
              coordinator
                .borrow_mut()
                .advance_filtered_org_watermark(org_id, commit_ts.get());
            }
          }
          cdc::extract_control_invalidation_li(&batch.change_li, &mut coalesced_li);
          for &(key, commit_ts) in &coalesced_li {
            engine.apply_cdc_invalidation(key, commit_ts);
            cdc::publish_invalidation(&mut watch, key, commit_ts)?;
            if let Some(org_id) = key.routing_org_id() {
              coordinator
                .borrow_mut()
                .advance_filtered_org_watermark(org_id, commit_ts.get());
            }
          }
          for (revoke, commit_ts) in engine.apply_user_change_li(&batch.change_li) {
            let invalidation = RuntimeInvalidation::for_user_revoke(revoke, commit_ts);
            for tx in user_tx_li.iter_mut().flatten() {
              tx.send(invalidation)
                .await
                .map_err(|_| String::from("SQL core dropped its user invalidation endpoint"))?;
            }
          }
          cdc::apply_node_lease_change_li(&engine, &batch.change_li);
          dispatch_infra_signal_li(
            &engine,
            &batch.change_li,
            batch.resolved_ts,
            &mut signal_tx_li,
          )
          .await;
          engine.report_applied_control_ts();
          cdc_idle = batch.change_li.is_empty();
          cdc_idle_until_ms = if cdc_idle {
            unix_now_ms().saturating_add(CDC_IDLE_POLL_MS)
          } else {
            0
          };
          cdc_backoff_ms = 0;
          cdc_retry_at_ms = 0;
        }
        Ok(None) => {
          cdc_idle = true;
          cdc_idle_until_ms = unix_now_ms().saturating_add(CDC_IDLE_POLL_MS);
        }
        Err(err) => {
          let ts = cdc.checkpoint();
          cdc.restart(&engine).map_err(|err| err.to_string())?;
          log::warn!("anydb: infra catalog CDC feed failed, rebuilding from {ts}: {err}");
          let ts = Tso::new(ts);
          engine.begin_cdc_gap(ts);
          engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
          cdc::publish_invalidation(&mut watch, InvalidationKey::All, ts)?;
          engine.report_applied_control_ts();
          cdc_idle = false;
          cdc_backoff_ms = cdc::next_backoff(cdc_backoff_ms);
          cdc_retry_at_ms = unix_now_ms().saturating_add(cdc_backoff_ms);
        }
      },
      Either::Left(Either::Left(Either::Right(src))) => match src {
        Ok(msg) => {
          let invalidation = RuntimeInvalidation::from(msg);
          engine.apply_invalidation(invalidation);
          cdc::publish_invalidation(&mut watch, invalidation.key, invalidation.commit_ts)?;
          if let Some(org_id) = invalidation.key.routing_org_id() {
            coordinator
              .borrow_mut()
              .advance_filtered_org_watermark(org_id, invalidation.commit_ts.get());
          }
          engine.report_applied_control_ts();
        }
        Err(_) => source_open = false,
      },
      // A shutdown notice or a closed stop channel ends the loop.
      Either::Left(Either::Right(Either::Left(_))) => break,
      Either::Left(Either::Right(Either::Right(Either::Left(done)))) => match done {
        Ok(()) => done_cnt = done_cnt.saturating_add(1),
        // No sender remains, so no further completion can arrive.
        Err(_) => break,
      },
      Either::Left(Either::Right(Either::Right(Either::Right(report)))) => match report {
        Ok(report) => {
          drain_report_li(
            &report_rx,
            &engine,
            &coordinator,
            &mut watch,
            &mut lease_stamp,
            Some(report),
          )
          .await;
        }
        Err(_) => report_open = false,
      },
    }
    cdc::drain_source_invalidation(input.source, &engine, &mut watch)?;
    engine.report_applied_control_ts();
    drain_report_li(
      &report_rx,
      &engine,
      &coordinator,
      &mut watch,
      &mut lease_stamp,
      None,
    )
    .await;
    collector.drain_limit(USAGE_RING_CAP);
    drain_usage_batch_mux(&mut usage_batch_mux, &mut collector);
    let now_ms = unix_now_ms();
    // A busy usage ring may win the select on every tick. The feed must
    // still resume when a periodic deadline passes.
    if now_ms >= lease_due.min(gc_due) {
      cdc_idle = false;
      cdc_idle_until_ms = 0;
    }
    // A slow RPC below must not hold a local DDL wakeup back, so the source is
    // drained again once the periodic block finishes.
    let mut ran_rpc = false;
    if collector.flush_in(Instant::now(), usage_interval) == Some(Duration::ZERO) {
      if let Err(err) = collector
        .flush(&usage_store, usage_flush_budget(), &usage_abort_tok)
        .await
      {
        log::debug!("anydb: infra periodic usage flush failed: {err}");
      }
      collector.drain_limit(USAGE_RING_CAP);
    }
    // Publish as soon as the applied catalog version advances: schema
    // convergence barriers poll the lease row, so waiting for the periodic
    // heartbeat would stall every local DDL for up to a third of the TTL.
    let applied_ver = engine.node_applied_control_ts();
    let active_oldest = engine.oldest_active_start_ts();
    if lease_stamp.ms == 0
      || applied_ver > lease_stamp.ver
      || (active_oldest != lease_stamp.oldest
        && now_ms.saturating_sub(lease_stamp.ms) >= ACTIVE_OLDEST_SYNC_MS)
      || now_ms.saturating_sub(lease_stamp.ms) >= NODE_LEASE_TTL_MS / 3
    {
      lease_stamp.ms = now_ms;
      lease_stamp.ver = applied_ver;
      lease_stamp.oldest = active_oldest;
      ran_rpc = true;
      match engine
        .publish_node_lease_returning(infra_rpc_budget())
        .await
      {
        Ok((lease, generation)) => {
          let lease_pair = lease.map(|l| (l, engine.lease.tso_wall_offset_ms.get()));
          let mut coord = coordinator.borrow_mut();
          coord.record_generation(generation);
          coord.record_lease(lease_pair);
          coord.flush_summaries();
        }
        Err(err) => {
          log::warn!("anydb: infra node lease heartbeat failed: {err}");
        }
      }
      collector.drain_limit(USAGE_RING_CAP);
    }
    if last_gc_ms == 0 || now_ms.saturating_sub(last_gc_ms) >= GC_LEASE_RENEW_INTERVAL_MS {
      last_gc_ms = now_ms;
      ran_rpc = true;
      let lease = match ensure_gc_lease(
        &engine.catalog.kv,
        &mut gc_maint,
        GcLeaseReq {
          keyspace_id,
          owner_id: gc_owner_id,
          lease_epoch: &mut gc_epoch,
          ttl_ms: GC_LEASE_TTL_MS,
          budget: infra_rpc_budget(),
        },
      )
      .await
      {
        Ok(lease) => lease,
        Err(err) => {
          log::warn!("anydb: infra GC lease renewal failed: {err}");
          None
        }
      };
      if let Some(lease) = lease {
        collector.drain_limit(USAGE_RING_CAP);
        let ts = match engine.store.tso.tso().await {
          Ok(ts) => Some(ts),
          Err(err) => {
            log::warn!("anydb: infra GC advance timestamp failed: {err}");
            None
          }
        };
        let gc_budget = infra_rpc_budget();
        if let Some(ts) = ts
          && let Some(pd) = gc_pd
        {
          let policy = GcAdvance {
            stamp: GcLeaseStamp {
              keyspace_id,
              owner_id: lease.owner_id.get(),
              lease_epoch: lease.lease_epoch,
            },
            candidate: ts,
            ttl: GC_ADVANCE_TTL_SEC,
          };
          let coord = GcCoordinator::new(&engine.store.keyspace, anydb_catalog::SYS_GC_LEASE_TABLE);
          let run = GcRun {
            policy,
            budget: gc_budget,
            abort: &usage_abort_tok,
          };
          if let Err(err) =
            pinned(|| advance_gc_with_pd(engine.gc_queue(), &coord, pd, &backend, run)).await
          {
            log::warn!("anydb: infra GC advance failed: {err}");
          }
          collector.drain_limit(USAGE_RING_CAP);
        }
        let stamp = GcLeaseStamp {
          keyspace_id,
          owner_id: lease.owner_id.get(),
          lease_epoch: lease.lease_epoch,
        };
        if ts.is_some()
          && let Err(err) =
            pinned(|| gc_ssi_epoch_tick(&engine, stamp, gc_budget, &mut ssi_gc_cursor)).await
        {
          log::warn!("anydb: infra SSI epoch GC failed: {err}");
        }
        pinned(|| run_holder_sweeps(&engine, now_ms, &mut gc_maint, gc_budget)).await;
        collector.drain_limit(USAGE_RING_CAP);
        // Only the lease holder prunes durable usage ledgers, so a follower
        // core never races the leader's checkpoints and range deletes.
        if last_usage_sweep_ms == 0
          || now_ms.saturating_sub(last_usage_sweep_ms) >= USAGE_SWEEP_INTERVAL_MS
        {
          last_usage_sweep_ms = now_ms;
          let min_hour = (now_ms / HOUR_MS)
            .saturating_sub(u64::from(cfg.usage_hourly_retention_day).saturating_mul(24));
          let target = UsageTarget::Engine(EngineKind::Pg);
          let budget = usage_flush_budget();
          let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
          if let Err(err) = usage_store
            .fold_sealed_hours([target], sealed_hour, budget, &usage_abort_tok)
            .await
          {
            log::warn!("anydb: infra usage fold failed: {err}");
          }
          for range in [
            raw_retention_range(min_hour),
            meta_retention_range(min_hour),
          ] {
            if let Err(err) = usage_store
              .delete_range(target, &range, budget, &usage_abort_tok)
              .await
            {
              log::warn!("anydb: infra usage retention sweep failed: {err}");
            }
          }
        }
      }
      collector.drain_limit(USAGE_RING_CAP);
    }
    if ran_rpc {
      cdc::drain_source_invalidation(input.source, &engine, &mut watch)?;
    }
  }
  // Release `report_rx` immediately so workers blocked on `ack_rx.await` or a
  // full `report_tx.send().await` wake up instead of stalling until timeout.
  drop(report_rx);
  cdc.abort();
  let shutdown_abort = AbortSource::new();
  let shutdown_tok = shutdown_abort.token();
  // The stop signal can precede the last worker handoff. Drain while waiting
  // so a full ring cannot prevent the workers from completing.
  let drain = drain_shutdown_workers(ShutdownDrain {
    done_mux: &mut input.done_mux,
    usage_batch_mux: &mut usage_batch_mux,
    collector: &mut collector,
    done_cnt: &mut done_cnt,
    worker_cnt: input.worker_cnt,
  });
  if matches!(
    timeout(Duration::from_millis(USAGE_FLUSH_TIMEOUT_MS), drain).await,
    Ok(true)
  ) {
    drain_usage_batch_mux_shutdown(&mut usage_batch_mux, &mut collector);
    collector.finish_input();
  } else {
    log::warn!("anydb: incomplete worker drain; flushing collected tail");
    collector.finish_input();
  }
  // Wait for worker exit and session table-lock releases before deleting the
  // node heartbeat, so an in-flight holder cannot commit after the lease is
  // already gone.
  crate::instance::infra::finish_node_shutdown(&engine).await;
  let shutdown_res = collector
    .flush(&usage_store, usage_flush_budget(), &shutdown_tok)
    .await
    .map_err(|err| format!("infra shutdown usage flush failed: {err}"));
  shutdown_abort.abort();
  mesh_abort.abort();
  shutdown_res?;
  Ok(())
}
