//! Dedicated Infra core scheduling loop.

use core::future::pending;

use anydb_base::Tso;
use anydb_cdc::ChangeWatcher;
use anydb_ddl::{GcAdvance, GcRun};
use anydb_spi_type::EngineId;
use anydb_usage::HOUR_MS;
use hio_chan::TryRecvErr;
use hio_exec::sleep;

use super::*;
use crate::{
  cdc_feed::{advance_gc, coalesce_batch_invalidation_li},
  cluster::{NODE_LEASE_TTL_MS, NodeSignalTx, dispatch_infra_signal_li, signal_fanout_pair},
  instance::{GC_ADVANCE_TTL_SEC, GC_LEASE_RENEW_INTERVAL_MS, GC_LEASE_TTL_MS, infra_rpc_budget},
};

struct InfraCdcRetry<'a> {
  idle: &'a mut bool,
  backoff_ms: &'a mut u64,
  retry_at_ms: &'a mut u64,
}

fn apply_infra_cdc_recovery<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>>(
  engine: &Rc<EngineCtx<B>>,
  cdc: &mut cdc::CatalogFeed<S>,
  watch: &mut anydb_cdc::WatchRouter<PlatWake>,
  coordinator: &Rc<RefCell<NodeCoordinator>>,
  reason: &str,
  retry: InfraCdcRetry<'_>,
) -> CoreResult<(), String> {
  let ts = cdc.checkpoint();
  cdc.restart(engine).map_err(|err| err.to_string())?;
  log::warn!("anydb: infra catalog CDC feed failed, rebuilding from {ts}: {reason}");
  let ts = Tso::new(ts);
  engine.begin_cdc_gap(ts);
  engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
  cdc::publish_invalidation(watch, InvalidationKey::All, ts)?;
  record_published_invalidation(coordinator, InvalidationKey::All, ts.get());
  engine.report_applied_control_ts();
  *retry.idle = false;
  *retry.backoff_ms = cdc::next_backoff(*retry.backoff_ms);
  *retry.retry_at_ms = unix_now_ms().saturating_add(*retry.backoff_ms);
  Ok(())
}

/// Releases the `infra_flushed` broadcast handle even if `infra_core` returns early.
struct InfraFlushedGuard(Option<CloseHandle<mpmc::Null>>);

impl InfraFlushedGuard {
  fn release(&mut self) {
    drop(self.0.take());
  }
}

impl Drop for InfraFlushedGuard {
  fn drop(&mut self) {
    drop(self.0.take());
  }
}

/// Runs the dedicated Infra core until the stop channel closes, then releases workers and closes core 0 backends.
pub(super) async fn infra_core<B, S, Boot, Bf, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  input: &mut InfraInput<'_>,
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
  let mut flushed_guard = InfraFlushedGuard(input.infra_flushed_tx.take());
  let outcome = run_infra_core_inner::<B, S, Boot, Bf>(cfg, input, boot).await;
  // Notify waiting SQL cores as soon as `collector.flush` finishes (or on early
  // exit) so worker backends stay live during final usage commits and tear
  // down concurrently once usage has settled.
  flushed_guard.release();
  super::finish_with_post_stop(0, outcome, post_flush_stop).await
}

async fn run_infra_core_inner<B, S, Boot, Bf>(
  cfg: &AnyDbConfig,
  input: &mut InfraInput<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
{
  let engine = Rc::new(boot(cfg.clone(), 0).await.map_err(|err| err.to_string())?);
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
    .with_engine(EngineId::PG);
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
  // Recovery runs only on the GC lease holder; the task is started after the
  // first successful acquisition so a follower core never polls DDL rows.
  let mut recovery_abort: Option<AbortSource> = None;
  // Publish GC lease leadership changes through the worker summary ring so a
  // follower worker never probes SYS_GC_LEASE on its own.
  let mut gc_lease_published = false;
  let mut lease_stamp = LeasePublishStamp {
    ms: 0,
    ver: 0,
    oldest: 0,
  };
  let mut cdc_backoff_ms = 0_u64;
  let mut cdc_retry_at_ms = 0_u64;
  let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
  let mut control_li: Vec<(InvalidationKey, Tso)> = Vec::new();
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
      if (cdc_idle && !cdc.has_tenant_cdc_gap()) || unix_now_ms() < cdc_retry_at_ms {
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
          if let Err(gap_ts) = cdc.replay_failed_tenant_cdc(&engine).await {
            apply_infra_cdc_recovery(
              &engine,
              &mut cdc,
              &mut watch,
              &coordinator,
              &format!("tenant CDC replay failed at ts {}", gap_ts.get()),
              InfraCdcRetry {
                idle: &mut cdc_idle,
                backoff_ms: &mut cdc_backoff_ms,
                retry_at_ms: &mut cdc_retry_at_ms,
              },
            )?;
          } else {
            // The feed delivered committed rows again, so the reconnect gap is
            // re-confirmed before the next status query observes it.
            engine.end_cdc_gap();
            coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
            cdc::extract_control_invalidation_li(&batch.change_li, &mut control_li);
            coalesced_li.append(&mut control_li);
            coalesced_li.sort_by_key(|&(_, commit_ts)| commit_ts);
            for &(key, commit_ts) in &coalesced_li {
              engine.apply_cdc_invalidation(key, commit_ts);
              cdc::publish_invalidation(&mut watch, key, commit_ts)?;
              record_published_invalidation(&coordinator, key, commit_ts.get());
            }
            for (revoke, commit_ts) in engine.apply_user_change_li(&batch.change_li) {
              let invalidation = RuntimeInvalidation::for_user_revoke(revoke, commit_ts);
              for tx in user_tx_li.iter_mut().flatten() {
                tx.send(invalidation)
                  .await
                  .map_err(|_| String::from("SQL core dropped its user invalidation endpoint"))?;
              }
            }
            if let Err(gap_ts) =
              cdc::apply_node_lease_change_li(&engine, &mut cdc, &batch.change_li)
            {
              apply_infra_cdc_recovery(
                &engine,
                &mut cdc,
                &mut watch,
                &coordinator,
                &format!("tenant CDC enqueue failed at ts {}", gap_ts.get()),
                InfraCdcRetry {
                  idle: &mut cdc_idle,
                  backoff_ms: &mut cdc_backoff_ms,
                  retry_at_ms: &mut cdc_retry_at_ms,
                },
              )?;
            } else {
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
          }
        }
        Ok(None) => {
          cdc_idle = true;
          cdc_idle_until_ms = unix_now_ms().saturating_add(CDC_IDLE_POLL_MS);
        }
        Err(err) => {
          apply_infra_cdc_recovery(
            &engine,
            &mut cdc,
            &mut watch,
            &coordinator,
            &err.to_string(),
            InfraCdcRetry {
              idle: &mut cdc_idle,
              backoff_ms: &mut cdc_backoff_ms,
              retry_at_ms: &mut cdc_retry_at_ms,
            },
          )?;
        }
      },
      Either::Left(Either::Left(Either::Right(src))) => match src {
        Ok(msg) => {
          let invalidation = RuntimeInvalidation::from(msg);
          engine.apply_invalidation(invalidation);
          cdc::publish_invalidation(&mut watch, invalidation.key, invalidation.commit_ts)?;
          record_published_invalidation(
            &coordinator,
            invalidation.key,
            invalidation.commit_ts.get(),
          );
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
    drain_source_invalidation(input.source, &engine, &mut watch, &coordinator)?;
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
    engine.safe_point().sync_expired(Instant::now());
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
      let gc_lease_held = gc_maint.gc_lease_held;
      if gc_lease_held != gc_lease_published {
        gc_lease_published = gc_lease_held;
        let mut coord = coordinator.borrow_mut();
        coord.record_gc_lease_held(gc_lease_held);
        coord.flush_summaries();
      }
      if !gc_lease_held && let Some(abort) = recovery_abort.take() {
        abort.abort();
      }
      if let Some(lease) = lease {
        if recovery_abort.is_none() {
          let abort = AbortSource::new();
          let recovery_stop = abort.token();
          let recovery_engine = Rc::clone(&engine);
          spawn_local(pinned(|| {
            index_recovery::run(recovery_engine, recovery_stop)
          }));
          recovery_abort = Some(abort);
        }
        collector.drain_limit(USAGE_RING_CAP);
        let ts = match engine.store.tso.tso().await {
          Ok(ts) => Some(ts),
          Err(err) => {
            log::warn!("anydb: infra GC advance timestamp failed: {err}");
            None
          }
        };
        let gc_budget = infra_rpc_budget();
        if let Some(ts) = ts {
          let policy = GcAdvance {
            stamp: GcLeaseStamp {
              keyspace_id,
              owner_id: lease.owner_id.get(),
              lease_epoch: lease.lease_epoch,
            },
            candidate: ts,
            ttl: GC_ADVANCE_TTL_SEC,
          };
          let run = GcRun {
            policy,
            budget: gc_budget,
            abort: &usage_abort_tok,
          };
          if let Err(err) = pinned(|| {
            advance_gc(
              engine.gc_queue(),
              &engine.store.keyspace,
              engine.runtime.safe_point.as_ref(),
              &backend,
              run,
            )
          })
          .await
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
          let target = UsageTarget::Engine(EngineId::PG);
          let budget = usage_flush_budget();
          let sealed_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS);
          if let Err(err) = usage_store
            .fold_sealed_hours([target], sealed_hour, budget, &usage_abort_tok)
            .await
          {
            log::warn!("anydb: infra usage fold failed: {err}");
          }
          let _ = min_hour;
        }
      }
      collector.drain_limit(USAGE_RING_CAP);
    }
    if ran_rpc {
      drain_source_invalidation(input.source, &engine, &mut watch, &coordinator)?;
    }
  }
  if let Some(abort) = recovery_abort.take() {
    abort.abort();
  }
  cdc.abort();
  let shutdown_abort = AbortSource::new();
  let shutdown_tok = shutdown_abort.token();
  // Keep `report_rx` draining until every worker exits (or drain times out):
  // dropping the receiver while workers still hold `report_tx` would leave
  // queued `PublishSnapshot` oneshots stranded in the ring if a send raced
  // with shutdown.
  let drain = drain_shutdown_workers(ShutdownDrain {
    done_mux: &mut input.done_mux,
    usage_batch_mux: &mut usage_batch_mux,
    report_rx: &mut report_rx,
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
  drain_report_rx_shutdown(&report_rx);
  drop(report_rx);
  // Wait for worker exit and session table-lock releases before deleting the
  // node heartbeat, so an in-flight holder cannot commit after the lease is
  // already gone.
  finish_node_shutdown(&engine).await;
  let shutdown_res = collector
    .flush(&usage_store, usage_shutdown_flush_budget(), &shutdown_tok)
    .await
    .map_err(|err| format!("infra shutdown usage flush failed: {err}"));
  shutdown_abort.abort();
  shutdown_res?;
  Ok(())
}
