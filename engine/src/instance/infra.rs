//! Infra-core tick, usage flushing and shutdown.

use super::*;
use std::time::Instant;

use anydb_base::{next_key, strinc};
use anydb_catalog::{SYS_META_OBJ, TableMeta, table_boundary};
use anydb_kv::{GcLeaseStamp, ReadMode, ScanReq};
use anydb_store::{SqlTxn, SqlTxnCfg};

/// Upper bound of ready CDC batches drained by one infrastructure tick.
const CDC_TICK_BATCH_CAP: usize = 64;
/// Table descriptor rows read per catalog page of one SSI GC tick.
const SSI_GC_TABLE_PAGE: u32 = 256;
/// Maximum SSI epoch pages reclaimed by one infra GC tick.
///
/// The tick also stops at the shared GC budget deadline, so one lease period
/// never spends an unbounded time or transaction span deleting epoch keys.
const SSI_GC_TICK_PAGE_MAX: usize = 256;

/// Lists every physical table descriptor in the catalog within `budget`.
async fn ssi_gc_table_li<B: KvClient>(
  backend: &B,
  budget: TimeoutBudget,
) -> Result<Vec<i64>> {
  let begin = table_boundary(SYS_META_OBJ);
  let end = strinc(&begin).unwrap_or_else(|| vec![b'u']);
  let ts = backend.tso().await?;
  let mut cursor = begin;
  let mut phys_li = Vec::new();
  loop {
    if budget.expired_kind(Instant::now()).is_some() {
      break;
    }
    let pair_li = backend
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: SSI_GC_TABLE_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_ssi_gc".into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == SSI_GC_TABLE_PAGE as usize;
    for (_, raw) in pair_li {
      match TableMeta::decode(&raw) {
        Ok(meta) => phys_li.push(meta.phys_table_id),
        Err(err) => log::debug!("anydb: skipping non-table meta row in SSI GC: {err}"),
      }
    }
    if !full_page {
      break;
    }
    let next = next_key(&last);
    if next <= cursor || (!end.is_empty() && next.as_slice() >= end.as_slice()) {
      break;
    }
    cursor = next;
  }
  phys_li.sort_unstable();
  phys_li.dedup();
  Ok(phys_li)
}

/// Reclaims historical SSI epoch keys of every catalog table within budget.
///
/// The caller must already hold the keyspace GC lease. The watermark is the
/// fixed safety bound proven by one round: the round ceiling is captured before
/// reading node leases, every live node incarnation generation is collected,
/// and the bound is published and re-verified before any page deletes.
pub(super) async fn gc_ssi_epoch_tick<B: KvClient>(
  engine: &EngineCtx<B>,
  stamp: GcLeaseStamp,
  budget: TimeoutBudget,
) -> Result<usize> {
  let backend = engine.kv_backend();
  let table_li = ssi_gc_table_li(&backend, budget).await?;
  if table_li.is_empty() {
    return Ok(0);
  }
  let Some(watermark) = GcQueue::new()
    .ssi_gc_bound(&engine.catalog.kv, &backend, stamp, budget)
    .await?
  else {
    return Ok(0);
  };
  let cfg = SqlTxnCfg::new()
    .with_budget(budget)
    .with_request_source("internal_ssi_gc");
  let txn = SqlTxn::begin(backend, cfg).await?;
  let mut page_left = SSI_GC_TICK_PAGE_MAX;
  let mut deleted = 0_usize;
  for phys_table_id in table_li {
    if page_left == 0 || budget.expired_kind(Instant::now()).is_some() {
      break;
    }
    let mut cursor = Vec::new();
    loop {
      let (page_deleted, next) = txn
        .gc_ssi_epoch_page(phys_table_id, None, Some(watermark), &cursor)
        .await?;
      deleted = deleted.saturating_add(page_deleted);
      page_left = page_left.saturating_sub(1);
      if page_left == 0 || budget.expired_kind(Instant::now()).is_some() {
        return Ok(deleted);
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
    }
  }
  Ok(deleted)
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> AnyDbInstance<B, S, G> {
  /// Whether a slow worker still owes an organization revocation.
  fn org_revocation_blocked(&self) -> bool {
    self
      .watch_dirty_li
      .iter()
      .flatten()
      .any(|(key, _)| matches!(key, InvalidationKey::OrgRevoked { .. }))
  }

  /// Moves committed exact storage transitions into the collector batch.
  fn drain_storage_transitions(&mut self) {
    drain_storage_rx(&mut self.storage_rx, &mut self.usage_collector.storage);
  }

  pub fn flush_usage(&self, slice: UsageSlice) -> bool {
    self.usage_sink.record_slice(slice)
  }

  /// Drains the usage ring and mirrors every slice into the observable rollup.
  ///
  /// The return value counts billable slices; a non-billable internal delta is
  /// observed but never consumes the drain quota.
  pub fn compact_usage(&mut self) -> u64 {
    self.drain_storage_transitions();
    let engine = Rc::clone(&self.engine);
    let rollup = Rc::clone(&self.usage_rollup);
    let cnt = self.usage_collector.drain_limit_with(usize::MAX, |slice| {
      if slice.org_id != 0 && !slice.is_internal() {
        engine.record_usage_compaction(slice);
      }
      rollup.borrow_mut().ingest(slice);
    });
    u64::try_from(cnt).unwrap_or(u64::MAX)
  }

  /// Shared cross-engine usage rollup served by the admin endpoint.
  #[inline]
  pub fn usage_rollup(&self) -> Rc<RefCell<UsageRollup>> {
    Rc::clone(&self.usage_rollup)
  }

  /// TiKV-backed usage store of this instance.
  #[inline]
  #[must_use]
  pub const fn usage_store(&self) -> &TiKvUsageStore<B> {
    &self.usage_store
  }

  /// Persists every pending usage bucket while mirroring each freshly drained
  /// slice into the observable rollup and the per-core committed map.
  async fn flush_usage_store(&mut self, force: bool) -> Result<usize> {
    self.drain_storage_transitions();
    let engine = Rc::clone(&self.engine);
    let rollup = Rc::clone(&self.usage_rollup);
    let abort = self.usage_abort.token();
    let mut on_slice = |slice: UsageSlice| {
      if slice.org_id != 0 && !slice.is_internal() {
        engine.record_usage_compaction(slice);
      }
      rollup.borrow_mut().ingest(slice);
    };
    if force {
      self.usage_collector.finish_input(&mut on_slice);
    } else {
      self
        .usage_collector
        .drain_limit_with(usize::MAX, &mut on_slice);
      let interval = Duration::from_millis(self.cfg.usage_flush_interval_ms.max(1));
      if self.usage_collector.flush_in(Instant::now(), interval) != Some(Duration::ZERO) {
        return Ok(0);
      }
    }
    let cnt = pinned(|| {
      self.usage_collector.flush_metered(
        &self.usage_store,
        usage_flush_budget(),
        &abort,
        &mut on_slice,
      )
    })
    .await?;
    Ok(cnt)
  }
  /// Whether [`Self::shutdown`] has completed.
  #[inline]
  pub const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  /// One tick of the Infra core: ordered catalog CDC invalidation broadcast,
  /// billing compaction, `SYS_GC_LEASE` acquisition + safe-point drain and
  /// worker control requests.
  ///
  /// # Errors
  ///
  /// Returns the CDC, catalog lease or GC failure.
  pub async fn infra_tick(&mut self) -> Result<usize>
  where
    S: CdcOpen<B>,
  {
    if self.shutdown {
      return Ok(0);
    }
    let mut sent = 0_usize;
    let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
    // A slow worker must drain its revocations before we read another batch.
    let mut batch_cnt = 0_usize;
    while batch_cnt < CDC_TICK_BATCH_CAP && !self.org_revocation_blocked() {
      match cdc::next_ready(&mut self.cdc).await {
        Ok(None) => break,
        Ok(Some(batch)) => {
          batch_cnt = batch_cnt.saturating_add(1);
          // The feed delivered committed rows again, so the reconnect gap is
          // re-confirmed before the next status query observes it.
          self.engine.end_cdc_gap();
          coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
          for &(key, commit_ts) in &coalesced_li {
            self.engine.apply_cdc_invalidation(key, commit_ts);
            sent = sent.saturating_add(self.publish_key(key, commit_ts));
          }
          let _ = self.engine.apply_user_change_li(&batch.change_li);
          cdc::apply_node_lease_change_li(&self.engine, &batch.change_li);
          self.engine.report_applied_control_ts();
          // Injected simulator feeds report an empty batch when idle, so an
          // empty result ends this tick without waiting for the heartbeat.
          if batch.change_li.is_empty() {
            break;
          }
        }
        Err(err) => return Err(self.recover_cdc(err)),
      }
    }
    // More ready batches remain when the cap stopped the loop. Re-arm the
    // shared wake so the next tick runs immediately instead of at the
    // heartbeat, unless a slow worker still owes revocations.
    if batch_cnt >= CDC_TICK_BATCH_CAP && !self.org_revocation_blocked() {
      self.cdc.ready_wake().notify_one();
    }
    let pumped = self.pump_watch();
    sent = sent.saturating_add(pumped);
    self.invalidation_cnt = self
      .invalidation_cnt
      .saturating_add(u64::try_from(pumped).unwrap_or(u64::MAX));
    self.flush_usage_store(false).await?;
    // Worker requests are drained on every tick so a producer never blocks on a
    // full ring; queued GC work is folded into the periodic lease renewal below.
    self.drain_worker_req();
    let keyspace_id = self.engine.store.keyspace.id().get();
    let now_ms = unix_now_ms();
    self
      .engine
      .heartbeat_node_lease(now_ms, TimeoutBudget::empty())
      .await?;
    if self.last_gc_ms == 0 || now_ms.saturating_sub(self.last_gc_ms) >= GC_LEASE_RENEW_INTERVAL_MS
    {
      self.last_gc_ms = now_ms;
      let lease = GcQueue::acquire_lease(
        &self.engine.catalog.kv,
        keyspace_id,
        self.gc_owner_id,
        self.gc_lease_epoch,
        GC_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await?;
      if let Some(lease) = lease {
        self.gc_lease_epoch = lease.lease_epoch;
        let ts = self.engine.store.tso.tso().await?;
        let backend = self.engine.kv_backend();
        let coord = GcCoordinator::new(
          &self.engine.store.keyspace,
          anydb_catalog::SYS_GC_LEASE_TABLE,
        );
        let policy = GcAdvance {
          stamp: GcLeaseStamp {
            keyspace_id,
            owner_id: lease.owner_id.get(),
            lease_epoch: lease.lease_epoch,
          },
          candidate: ts,
          ttl: GC_ADVANCE_TTL_SEC,
        };
        let abort = self.usage_abort.token();
        let gc_budget = infra_rpc_budget();
        let run = GcRun {
          policy,
          budget: gc_budget,
          abort: &abort,
        };
        pinned(|| {
          advance_gc_with_pd(
            self.engine.gc_queue(),
            &coord,
            self.gc.as_ref(),
            &backend,
            run,
          )
        })
        .await?;
        let stamp = GcLeaseStamp {
          keyspace_id,
          owner_id: lease.owner_id.get(),
          lease_epoch: lease.lease_epoch,
        };
        if let Err(err) = pinned(|| gc_ssi_epoch_tick(&self.engine, stamp, gc_budget)).await {
          log::warn!("anydb: infra SSI epoch GC failed: {err}");
        }
      }
    }
    Ok(sent)
  }

  /// Flushes remaining usage slices, drains pending worker control work and marks shutdown.
  pub(super) async fn flush_shutdown(&mut self) -> Result<()> {
    if self.shutdown {
      return Ok(());
    }
    self.flush_usage_store(true).await?;
    self.usage_abort.abort();
    self.advisory_abort.abort();
    self.ddl_abort.abort();
    self.cdc.abort();
    self.drain_worker_req();
    self.engine.stop_all_subscription();
    // A clean shutdown removes this node from `pg_stat_activity` immediately
    // instead of waiting for the lease TTL; a failed release is reported because
    // the row then lingers until it expires.
    if let Err(err) = self.engine.release_node_lease(TimeoutBudget::empty()).await {
      log::warn!("anydb: node lease release failed during shutdown: {err}");
    }
    self.shutdown = true;
    Ok(())
  }

  /// Last commit timestamp already broadcast by the Infra core.
  #[inline]
  pub fn cdc_checkpoint(&self) -> u64 {
    self.cdc.checkpoint()
  }

  /// Queues one worker-to-Infra control request.
  pub fn submit_worker_req(&self, req: WorkerReq) -> bool {
    self.control_tx.try_send(req).is_ok()
  }

  /// Drains worker requests on the Infra core.
  pub fn drain_worker_req(&self) -> Vec<WorkerReq> {
    let mut out_li = Vec::new();
    while let Ok(req) = self.control_rx.try_recv() {
      out_li.push(req);
    }
    out_li
  }
}
