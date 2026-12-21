use std::cell::RefCell;

use anydb_cdc::{DEFAULT_PENDING_CAP, WatchRouter};
use anydb_exec::parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker};
use anydb_kv::GcLeaseStamp;
use anydb_usage::{
  SETTLE_GRACE_MS, UsageStore, UsageTarget, meta_retention_range, raw_retention_range,
  settleable_hour_from_ms,
};

use super::{usage_batch::*, *};
use crate::{
  engine::LOCAL_USAGE_FLUSH_INTERVAL_MS,
  instance::{
    copr_cache, engine_key_of,
    gc_maint::{GcLeaseReq, MaintCursorState, ensure_gc_lease, run_holder_sweeps},
    index_recovery,
    infra::{CoreClient, SsiGcCursor, finish_node_shutdown, gc_ssi_epoch_tick},
    renew, with_core_client_mut,
  },
  sql::flush_engine_table_locks,
};

mod infra;
mod report;

pub(super) use self::infra::infra_core;
use self::report::{LeasePublishStamp, drain_report_li};

impl<B: KvClient> EngineCtx<B> {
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
fn drain_source_invalidation<B: KvClient>(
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
async fn finish_sql_core<B: KvClient>(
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
