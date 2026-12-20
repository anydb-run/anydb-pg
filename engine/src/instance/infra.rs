//! Infra-core tick, usage flushing and shutdown.

use super::*;
use std::{collections::BTreeMap, time::Instant};

use anydb_base::{next_key, strinc};
use anydb_catalog::{ObjHeader, NodeLease, SYS_META_OBJ, TableMeta, parse_obj_key, table_boundary};
use anydb_kv::{GcLeaseStamp, GetReq, ReadMode, ScanReq};
use anydb_store::{SqlTxn, SqlTxnCfg};

/// Upper bound of ready CDC batches drained by one infrastructure tick.
const CDC_TICK_BATCH_CAP: usize = 64;
/// Table descriptor rows read per catalog page of one SSI GC tick.
pub const SSI_GC_TABLE_PAGE: u32 = 256;
/// Maximum combined catalog and SSI epoch pages processed by one infra GC tick.
///
/// The tick also stops at the shared GC budget deadline, so one lease period
/// never spends an unbounded time or transaction span scanning or deleting keys.
pub const SSI_GC_TICK_PAGE_MAX: usize = 256;

/// In-progress table sweep retained across budgeted SSI GC ticks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsiGcTableCursor {
  /// Catalog key (`SYS_META_OBJ`) of the table currently being swept.
  pub table_key: Vec<u8>,
  /// Physical table identifier decoded from the catalog descriptor.
  pub phys_table_id: i64,
  /// Schema version recorded when this table sweep began.
  pub table_version: u64,
  /// Catalog epoch recorded when this table sweep began.
  pub catalog_epoch: u64,
  /// Next SSI epoch key cursor inside `phys_table_id` (`Vec::new()` at table head).
  pub epoch_cursor: Vec<u8>,
}

/// Cross-tick streaming cursor of the Infra-core SSI epoch GC loop.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SsiGcCursor {
  /// GC lease epoch owning this cursor; any change resets the entire cursor.
  pub lease_epoch: u64,
  /// Next `SYS_META_OBJ` key to scan (`Vec::new()` at catalog head).
  pub catalog_cursor: Vec<u8>,
  /// Active table sweep paused at a tick boundary, if any.
  pub active: Option<SsiGcTableCursor>,
}

impl SsiGcCursor {
  /// Clears all streaming progress and binds the cursor to `lease_epoch`.
  pub fn reset(&mut self, lease_epoch: u64) {
    self.lease_epoch = lease_epoch;
    self.catalog_cursor.clear();
    self.active = None;
  }
}

/// Encodes a raw KV key as lowercase hex for diagnostic error messages.
pub(crate) fn format_key_hex(key: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(key.len().saturating_mul(2));
  for &byte in key {
    out.push(HEX[usize::from(byte >> 4)] as char);
    out.push(HEX[usize::from(byte & 0x0f)] as char);
  }
  out
}

/// Validates a `SYS_META_OBJ` entry key and decodes its descriptor and epoch.
///
/// Any malformed catalog key or truncated/corrupt `TableMeta` aborts the tick
/// with the offending key identity instead of silently skipping the entry.
fn decode_obj_entry(key: &[u8], raw: &[u8]) -> Result<(TableMeta, u64)> {
  let Some((org_id, db_id, schema_id, table_id)) = parse_obj_key(key) else {
    return Err(Error::runtime(format!(
      "malformed SYS_META_OBJ key in SSI GC: key={}",
      format_key_hex(key)
    )));
  };
  let meta = TableMeta::decode(raw).map_err(|err| {
    Error::runtime(format!(
      "corrupt TableMeta in SSI GC for obj=({org_id},{db_id},{schema_id},{table_id}) key={}: {err}",
      format_key_hex(key)
    ))
  })?;
  let header = ObjHeader::decode(raw).map_err(|err| {
    Error::runtime(format!(
      "corrupt ObjHeader in SSI GC for obj=({org_id},{db_id},{schema_id},{table_id}) key={}: {err}",
      format_key_hex(key)
    ))
  })?;
  Ok((meta, header.catalog_epoch))
}

/// Reclaims budgeted SSI epoch pages for `active`, updating `cursor.active`.
///
/// Returns `(deleted, completed)` where `completed` is `true` only after the
/// entire epoch range of `active.phys_table_id` reached end-of-range.
async fn sweep_active_table<B: KvClient>(
  txn: &SqlTxn<B>,
  watermark: u64,
  budget: TimeoutBudget,
  page_left: &mut usize,
  cursor: &mut SsiGcCursor,
  active: &mut SsiGcTableCursor,
) -> Result<(usize, bool)> {
  let mut deleted = 0_usize;
  while *page_left > 0 && budget.expired_kind(Instant::now()).is_none() {
    let (page_deleted, next) = txn
      .gc_ssi_epoch_page(
        active.phys_table_id,
        None,
        Some(watermark),
        &active.epoch_cursor,
      )
      .await?;
    deleted = deleted.saturating_add(page_deleted);
    *page_left = page_left.saturating_sub(1);
    match next {
      Some(next_cursor) => {
        active.epoch_cursor = next_cursor;
        cursor.active = Some(active.clone());
      }
      None => {
        cursor.active = None;
        return Ok((deleted, true));
      }
    }
  }
  Ok((deleted, false))
}

/// Validates and refreshes the paused `active` table descriptor before resuming.
///
/// Returns `Ok(None)` when the table no longer exists so the caller moves on
/// to `cursor.catalog_cursor`. A corrupt descriptor returns `Err` without
/// mutating `cursor`.
async fn refresh_active_table<B: KvClient>(
  backend: &B,
  budget: TimeoutBudget,
  cursor: &mut SsiGcCursor,
  active: &SsiGcTableCursor,
) -> Result<Option<SsiGcTableCursor>> {
  let ts = backend.tso().await?;
  let value_li = backend
    .get(GetReq {
      key_li: vec![active.table_key.clone()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_ssi_gc".into()),
    })
    .await?;
  let Some(raw) = value_li.into_iter().next().flatten() else {
    cursor.active = None;
    return Ok(None);
  };
  let (meta, catalog_epoch) = decode_obj_entry(&active.table_key, &raw)?;
  if meta.phys_table_id == active.phys_table_id
    && meta.table_version == active.table_version
    && catalog_epoch == active.catalog_epoch
  {
    return Ok(Some(active.clone()));
  }
  let refreshed = SsiGcTableCursor {
    table_key: active.table_key.clone(),
    phys_table_id: meta.phys_table_id,
    table_version: meta.table_version,
    catalog_epoch,
    epoch_cursor: Vec::new(),
  };
  cursor.active = Some(refreshed.clone());
  Ok(Some(refreshed))
}

/// Reclaims historical SSI epoch keys across catalog tables within budget.
///
/// The caller must already hold the keyspace GC lease. The watermark is the
/// fixed safety bound proven by one round: the round ceiling is captured before
/// reading node leases, every live node incarnation generation is collected,
/// and the bound is published and re-verified before any page deletes.
pub async fn gc_ssi_epoch_tick<B: KvClient>(
  engine: &EngineCtx<B>,
  stamp: GcLeaseStamp,
  budget: TimeoutBudget,
  cursor: &mut SsiGcCursor,
) -> Result<usize> {
  gc_ssi_epoch_tick_with_page_max(engine, stamp, budget, SSI_GC_TICK_PAGE_MAX, cursor).await
}

/// Reclaims historical SSI epoch keys using an explicit shared page budget.
///
/// Catalog page scans and SSI epoch page sweeps share `page_max`. When the
/// budget or deadline is reached, `cursor` is preserved at the exact next
/// catalog key or table epoch page so the following round continues without
/// rescanning the catalog head.
pub async fn gc_ssi_epoch_tick_with_page_max<B: KvClient>(
  engine: &EngineCtx<B>,
  stamp: GcLeaseStamp,
  budget: TimeoutBudget,
  page_max: usize,
  cursor: &mut SsiGcCursor,
) -> Result<usize> {
  // Never reuse a streaming cursor across a GC lease epoch transition: a new
  // coordinator must rescan from the catalog head instead of acting on stale
  // table identities left by the previous holder.
  if cursor.lease_epoch != stamp.lease_epoch {
    cursor.reset(stamp.lease_epoch);
  }
  let backend = engine.kv_backend();
  let Some(watermark) = GcQueue::new()
    .ssi_gc_bound(&engine.catalog.kv, &backend, stamp, budget)
    .await?
  else {
    return Ok(0);
  };
  let mut page_left = page_max;
  if page_left == 0 || budget.expired_kind(Instant::now()).is_some() {
    return Ok(0);
  }
  let cfg = SqlTxnCfg::new()
    .with_budget(budget)
    .with_request_source("internal_ssi_gc");
  let txn = SqlTxn::begin(backend.clone(), cfg).await?;
  let mut deleted = 0_usize;

  if let Some(prev_active) = cursor.active.clone()
    && let Some(mut active) = refresh_active_table(&backend, budget, cursor, &prev_active).await?
  {
    let (swept, completed) =
      sweep_active_table(&txn, watermark, budget, &mut page_left, cursor, &mut active).await?;
    deleted = deleted.saturating_add(swept);
    if !completed {
      return Ok(deleted);
    }
  }

  let catalog_begin = table_boundary(SYS_META_OBJ);
  let catalog_end = strinc(&catalog_begin).unwrap_or_else(|| vec![b'u']);
  while page_left > 0 && budget.expired_kind(Instant::now()).is_none() {
    let scan_begin = if cursor.catalog_cursor.is_empty() {
      catalog_begin.clone()
    } else {
      cursor.catalog_cursor.clone()
    };
    if !catalog_end.is_empty() && scan_begin.as_slice() >= catalog_end.as_slice() {
      cursor.catalog_cursor.clear();
      cursor.active = None;
      break;
    }
    let meta_ts = backend.tso().await?;
    let pair_li = backend
      .scan(ScanReq {
        begin: scan_begin.clone(),
        end: catalog_end.clone(),
        limit: SSI_GC_TABLE_PAGE,
        ts: meta_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_ssi_gc".into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    page_left = page_left.saturating_sub(1);
    if pair_li.is_empty() {
      cursor.catalog_cursor.clear();
      cursor.active = None;
      break;
    }
    let full_page = pair_li.len() == SSI_GC_TABLE_PAGE as usize;
    for (key, raw) in pair_li {
      if budget.expired_kind(Instant::now()).is_some() {
        return Ok(deleted);
      }
      // Validate key format and descriptor before advancing the cursor so a
      // corrupt row aborts at its exact position and retries after repair.
      let (meta, catalog_epoch) = decode_obj_entry(&key, &raw)?;
      cursor.catalog_cursor = next_key(&key);
      let mut active = SsiGcTableCursor {
        table_key: key,
        phys_table_id: meta.phys_table_id,
        table_version: meta.table_version,
        catalog_epoch,
        epoch_cursor: Vec::new(),
      };
      cursor.active = Some(active.clone());
      if page_left == 0 {
        return Ok(deleted);
      }
      let (swept, completed) =
        sweep_active_table(&txn, watermark, budget, &mut page_left, cursor, &mut active).await?;
      deleted = deleted.saturating_add(swept);
      if !completed {
        return Ok(deleted);
      }
      if page_left == 0 || budget.expired_kind(Instant::now()).is_some() {
        return Ok(deleted);
      }
    }
    if !full_page
      || cursor.catalog_cursor <= scan_begin
      || (!catalog_end.is_empty() && cursor.catalog_cursor.as_slice() >= catalog_end.as_slice())
    {
      cursor.catalog_cursor.clear();
      cursor.active = None;
      break;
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
    self.engine.flush_local_usage();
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
    self.engine.flush_local_usage();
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
          cdc::extract_control_invalidation_li(&batch.change_li, &mut coalesced_li);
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
      let lease = gc_maint::ensure_gc_lease(
        &self.engine.catalog.kv,
        &mut self.gc_maint,
        gc_maint::GcLeaseReq {
          keyspace_id,
          owner_id: self.gc_owner_id,
          lease_epoch: &mut self.gc_lease_epoch,
          ttl_ms: GC_LEASE_TTL_MS,
          budget: TimeoutBudget::empty(),
        },
      )
      .await?;
      if let Some(lease) = lease {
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
        if let Err(err) = pinned(|| {
          gc_ssi_epoch_tick(&self.engine, stamp, gc_budget, &mut self.gc_ssi_cursor)
        })
        .await
        {
          log::warn!("anydb: infra SSI epoch GC failed: {err}");
        }
        pinned(|| {
          gc_maint::run_holder_sweeps(&self.engine, now_ms, &mut self.gc_maint, gc_budget)
        })
        .await;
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

/// Active snapshot registrations of one engine client on a reactor thread.
pub(crate) struct CoreSnapshotState {
  /// `reg_id -> start_ts` entries owned by this engine client.
  pub(crate) entry_map: HashMap<u64, u64>,
  /// Reference-counted active `start_ts` multiset for O(1) minimum queries.
  pub(crate) ts_cnt_map: BTreeMap<u64, u32>,
  /// Whether this slot is bound to a live `CoreClient`.
  pub(crate) bound: bool,
}

impl CoreSnapshotState {
  pub(crate) fn new(bound: bool) -> Self {
    Self {
      entry_map: HashMap::default(),
      ts_cnt_map: BTreeMap::new(),
      bound,
    }
  }

  pub(crate) fn insert(&mut self, reg_id: u64, start_ts: u64) -> u64 {
    if let Some(prev) = self.entry_map.insert(reg_id, start_ts) {
      if prev == start_ts {
        return self.min_ts();
      }
      self.dec_ts(prev);
    }
    let cnt = self.ts_cnt_map.entry(start_ts).or_insert(0);
    *cnt = cnt.saturating_add(1);
    self.min_ts()
  }

  pub(crate) fn remove(&mut self, reg_id: u64) -> Option<u64> {
    let prev = self.entry_map.remove(&reg_id)?;
    self.dec_ts(prev);
    Some(self.min_ts())
  }

  fn dec_ts(&mut self, ts: u64) {
    let empty = match self.ts_cnt_map.get_mut(&ts) {
      Some(cnt) => {
        *cnt = cnt.saturating_sub(1);
        *cnt == 0
      }
      None => false,
    };
    if empty {
      self.ts_cnt_map.remove(&ts);
    }
  }

  #[inline]
  pub(crate) fn min_ts(&self) -> u64 {
    self.ts_cnt_map.first_key_value().map_or(0, |(&ts, _)| ts)
  }

  #[inline]
  pub(crate) fn min_ts_opt(&self) -> Option<u64> {
    self.ts_cnt_map.first_key_value().map(|(&ts, _)| ts)
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }
}

/// Worker-side lock-free channel client to the Infra core.
pub(crate) struct WorkerClient {
  pub(crate) core_idx: usize,
  pub(crate) last_applied: u64,
  pub(crate) pending_watermark: Option<u64>,
  pub(crate) pending_snapshot: bool,
  pub(crate) pending_exit: bool,
  pub(crate) snapshot_seq: u64,
  pub(crate) local_snapshot_min: u64,
  pub(crate) last_summary: Option<topology::NodeWatermarkSummary>,
  pub(crate) last_lease: Option<NodeLease>,
  pub(crate) last_synced_lease: Option<(NodeLease, i64)>,
  pub(crate) report_tx: topology::CoreReportTx,
  pub(crate) summary_rx: topology::SummaryRx,
}

impl WorkerClient {
  /// Non-blockingly drains the summary inbox, retaining the newest snapshot.
  pub(crate) fn drain_summary(&mut self) {
    while let Ok(summary) = self.summary_rx.try_recv() {
      self.last_summary = Some(summary);
    }
  }

  /// Drains summary updates and returns the new lease when Infra published one.
  pub(crate) fn take_updated_lease(&mut self) -> Option<Option<(NodeLease, i64)>> {
    self.drain_summary();
    let next = self.last_summary.and_then(|summary| summary.lease);
    if next != self.last_synced_lease {
      self.last_synced_lease = next;
      return Some(next);
    }
    None
  }

  /// Updates the local consumed watermark and enqueues delivery to Infra.
  pub(crate) fn set_applied(&mut self, ts: u64) {
    if ts > self.last_applied {
      self.last_applied = ts;
      self.pending_watermark = Some(self.pending_watermark.map_or(ts, |old| old.max(ts)));
    }
    self.flush_pending();
  }

  /// Records the latest snapshot minimum of this core and enqueues delivery.
  pub(crate) fn set_snapshot_min(&mut self, min_ts: u64) {
    self.snapshot_seq = self.snapshot_seq.saturating_add(1);
    if self.local_snapshot_min != min_ts {
      self.local_snapshot_min = min_ts;
      self.pending_snapshot = true;
    }
    self.flush_pending();
  }

  /// Flushes pending watermark, snapshot and exit events without dropping on full rings.
  pub(crate) fn flush_pending(&mut self) {
    use hio::chan::TrySendErr;
    use topology::CoreReport;
    self.drain_summary();
    if let Some(ts) = self.pending_watermark {
      match self.report_tx.try_send(CoreReport::Watermark {
        core_idx: self.core_idx,
        ts,
      }) {
        Ok(()) | Err(TrySendErr::Closed(_)) => self.pending_watermark = None,
        Err(TrySendErr::Full(_)) => return,
      }
    }
    if self.pending_snapshot {
      match self.report_tx.try_send(CoreReport::SnapshotMin {
        core_idx: self.core_idx,
        min_ts: self.local_snapshot_min,
      }) {
        Ok(()) | Err(TrySendErr::Closed(_)) => self.pending_snapshot = false,
        Err(TrySendErr::Full(_)) => return,
      }
    }
    if self.pending_exit {
      match self.report_tx.try_send(CoreReport::CoreExit {
        core_idx: self.core_idx,
      }) {
        Ok(()) | Err(TrySendErr::Closed(_)) => self.pending_exit = false,
        Err(TrySendErr::Full(_)) => {}
      }
    }
  }
}

/// Infra-core handle reading and updating its owned coordinator directly.
pub(crate) struct InfraClient {
  pub(crate) last_applied: u64,
  pub(crate) last_lease: Option<NodeLease>,
  pub(crate) coord: Rc<RefCell<topology::NodeCoordinator>>,
}

/// Single-core embedded client registered without a cross-core topology.
pub(crate) struct LocalClient {
  pub(crate) last_applied: u64,
  pub(crate) local_snapshot_min: u64,
  pub(crate) generation: Option<u64>,
  pub(crate) last_lease: Option<NodeLease>,
}

/// Per-engine client state owned by one reactor thread.
pub(crate) enum CoreClient {
  Worker(Box<WorkerClient>),
  Infra(InfraClient),
  Local(LocalClient),
}

impl CoreClient {
  /// Records a monotonically advanced consumed control watermark.
  pub(crate) fn set_applied(&mut self, ts: u64) {
    match self {
      Self::Worker(client) => client.set_applied(ts),
      Self::Infra(client) => {
        if ts > client.last_applied {
          client.last_applied = ts;
        }
        let mut coord = client.coord.borrow_mut();
        coord.advance_watermark(0, ts);
        coord.flush_summaries();
      }
      Self::Local(client) => {
        if ts > client.last_applied {
          client.last_applied = ts;
        }
      }
    }
  }

  /// Records this core's latest active snapshot minimum (`0` = none).
  pub(crate) fn set_snapshot_min(&mut self, min_ts: u64) {
    match self {
      Self::Worker(client) => client.set_snapshot_min(min_ts),
      Self::Infra(client) => {
        let mut coord = client.coord.borrow_mut();
        coord.set_snapshot_min(0, min_ts);
        coord.flush_summaries();
      }
      Self::Local(client) => client.local_snapshot_min = min_ts,
    }
  }
}
