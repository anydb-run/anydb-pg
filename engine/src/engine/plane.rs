//! Cohesive state planes of one engine core.
//!
//! [`EngineCtx`](super::EngineCtx) groups its ~40 fields into these seven
//! planes so every handle has one owner: the resident catalog and its
//! allocators, the storage wiring, the cluster and session coordination, the
//! runtime knobs and billing, the node lease proofs, the invalidation plumbing
//! and the plugin registry.

use core::{any::Any, cell::Cell, result::Result as CoreResult, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  BoundedLru, DatabaseId, MetaUsageCtx, MetaUsageDelta, OrgId, RawUsageDelta, UserId, now_ms,
};
use anydb_plan::plan_cache::SharedPlanCache;
use anydb_usage::{HOUR_MS, LocalMetaUsageBatch, LocalMetaUsageMap, LocalUsageBatch};
use hio::{
  chan::{AsyncTx, TrySendErr, spsc},
  time::{sleep, timeout},
};

pub(crate) use super::{
  catalog_view::{CatalogSnapCache, StatsTableCache},
  runtime::{TxIdAllocCache, TxIdScopeGen},
};

/// Snapshot of bounded per-core metadata cache occupancy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataCacheStats {
  /// Strong entries resident in `txid_alloc_map`.
  pub txid_strong_len: usize,
  /// Weak entries still referenced by live transactions.
  pub txid_weak_len: usize,
  /// Cached table statistics entries.
  pub stats_len: usize,
  /// Estimated bytes occupied by cached table statistics.
  pub stats_bytes: usize,
  /// Shared base catalog snapshots resident on this core.
  pub catalog_snap_len: usize,
  /// Estimated bytes occupied by shared base catalog snapshots.
  pub catalog_snap_bytes: usize,
  /// Unpinned idle databases currently tracked by the LRU.
  pub idle_db_len: usize,
  /// Committed usage mirror entries on this core.
  pub usage_committed_len: usize,
}
use super::*;
use crate::{sql::CachedPlanEntry, tier2::view_trigger_rel_id};

/// Depth of each worker-to-Infra local usage batch SPSC ring.
pub(crate) const LOCAL_USAGE_BATCH_RING_CAP: usize = 64;
/// Periodic local usage flush interval in milliseconds.
pub(crate) const LOCAL_USAGE_FLUSH_INTERVAL_MS: u64 = 15_000;
/// Maximum idle databases kept warm per core before LRU eviction reclaims them.
pub(crate) const IDLE_DB_CACHE_CAP: usize = 1_024;
/// Maximum entries kept in the committed usage mirror per core.
pub(crate) const USAGE_COMMITTED_CAP: usize = 16_384;
/// Maximum entries kept in the revocation watermark maps per core.
pub(crate) const REVOKE_COMMITTED_CAP: usize = 16_384;
/// Byte budget of the per-core shared plan cache (32 MiB).
pub(crate) const PLAN_CACHE_BYTE_CAP: usize = 32 * 1024 * 1024;
/// Per-worker SPSC sender carrying aggregated usage batches to the Infra core.
pub(crate) type LocalUsageTx = AsyncTx<spsc::Ring<LocalUsageBatch>>;

/// Retries one metadata batch until the shared ring accepts it or the bounded
/// shutdown wait expires.
async fn send_meta_batch_backpressure(
  sink: &UsageSink,
  batch: LocalMetaUsageBatch,
  wait: Duration,
) -> CoreResult<(), LocalMetaUsageBatch> {
  let start = Instant::now();
  let mut pending = batch;
  loop {
    match sink.try_send_meta_batch(pending) {
      Ok(()) => return Ok(()),
      Err(batch) => pending = batch,
    }
    if sink.is_closed() || start.elapsed() >= wait {
      return Err(pending);
    }
    sleep(Duration::from_millis(1)).await;
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Whether any worker-to-Infra usage output channel is installed.
  #[inline]
  pub(crate) fn has_usage_output(&self) -> bool {
    self.runtime.local_usage_tx.borrow().is_some() || self.runtime.usage_sink.borrow().is_some()
  }

  /// Installs the per-worker SPSC sender for aggregated usage batches.
  pub(crate) fn set_local_usage_tx(&self, tx: LocalUsageTx) {
    *self.runtime.local_usage_tx.borrow_mut() = Some(tx);
  }

  /// Drains explicit metadata deltas from this core's writers into the local map.
  fn drain_local_meta_usage(&self) {
    for (org_id, db_id, delta) in self.runtime.meta_usage.take() {
      self.record_local_meta_delta(org_id, db_id, delta);
    }
  }

  /// Folds one committed metadata delta into the worker-local metadata map.
  pub(crate) fn record_local_meta_delta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    delta: MetaUsageDelta,
  ) {
    if delta.is_zero() {
      return;
    }
    let hour = now_ms() / HOUR_MS;
    let (accepted, should_flush, dropped_cnt) = {
      let mut map = self.runtime.local_meta.borrow_mut();
      let accepted = map.record(org_id, db_id, hour, delta);
      let dropped = (!accepted).then(|| map.dropped_cnt());
      (accepted, map.len() >= map.flush_threshold(), dropped)
    };
    if let Some(dropped) = dropped_cnt
      && (dropped == 1 || dropped.is_multiple_of(1_024))
    {
      log::warn!("anydb: local metadata usage map reached hard cap; dropped_cnt={dropped}");
    }
    if accepted && should_flush {
      self.flush_local_meta_usage();
    }
  }

  /// Folds one raw scalar delta attributed to `user` into the local map.
  pub(crate) fn record_local_usage_delta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    user: UserId,
    hour: u64,
    delta: RawUsageDelta,
  ) {
    if delta.is_zero() {
      return;
    }
    let (accepted, should_flush, dropped_cnt) = {
      let mut map = self.runtime.local_usage.borrow_mut();
      let accepted = map.record(org_id, db_id, user, hour, delta);
      let dropped = (!accepted).then(|| map.dropped_cnt());
      (accepted, map.len() >= map.flush_threshold(), dropped)
    };
    if let Some(dropped) = dropped_cnt
      && (dropped == 1 || dropped.is_multiple_of(1_024))
    {
      log::warn!("anydb: local usage map reached hard cap; dropped_cnt={dropped}");
    }
    if accepted {
      let mut mirror = self.runtime.usage_committed.borrow_mut();
      mirror
        .entry((org_id.get(), db_id.get()))
        .and_modify(|prev| prev.add(delta))
        .or_insert(delta);
    }
    if should_flush {
      self.flush_local_usage();
    }
  }

  /// Reads and clears the backend core's raw read counters.
  ///
  /// The real TiKV client records both processed rows and processed version
  /// bytes. Injected test clients without the concrete counter surface fall
  /// back to the injected read-row hook and report zero read bytes.
  #[inline]
  pub(crate) fn take_read_usage(&self) -> (u64, u64) {
    if let Some(client) = (&self.backend as &dyn Any).downcast_ref::<TiKvClient>() {
      return client.take_read_usage();
    }
    ((self.read_row_take_fn)(&self.backend), 0)
  }

  /// Swaps out and attempts one non-blocking batch send to the Infra core.
  pub fn flush_local_usage(&self) {
    self.flush_local_meta_usage();
    let batch = self.runtime.local_usage.borrow_mut().take_batch();
    if batch.is_empty() {
      return;
    }
    let unsent = if let Some(tx) = self.runtime.local_usage_tx.borrow().as_ref() {
      match tx.try_send(batch) {
        Ok(()) => return,
        Err(TrySendErr::Full(batch) | TrySendErr::Closed(batch)) => batch,
      }
    } else if let Some(sink) = self.runtime.usage_sink.borrow().as_ref() {
      match sink.try_send_batch(batch) {
        Ok(()) => return,
        Err(batch) => batch,
      }
    } else {
      batch
    };
    self.restore_local_usage(unsent);
  }

  /// Drains pending local usage on graceful worker shutdown without hanging.
  pub(crate) async fn flush_local_usage_shutdown(&self) {
    self.flush_local_meta_usage_shutdown().await;
    let batch = self.runtime.local_usage.borrow_mut().take_batch();
    if batch.is_empty() {
      return;
    }
    let tx = self.runtime.local_usage_tx.borrow_mut().take();
    if let Some(mut tx) = tx {
      let wait = Duration::from_millis(LOCAL_USAGE_FLUSH_INTERVAL_MS * 2);
      if !matches!(timeout(wait, tx.send(batch)).await, Ok(Ok(()))) {
        log::warn!("anydb: shutdown local usage batch flush timed out or closed");
      }
      *self.runtime.local_usage_tx.borrow_mut() = Some(tx);
      return;
    }
    if let Some(sink) = self.runtime.usage_sink.borrow().as_ref()
      && let Err(unsent) = sink.try_send_batch(batch)
    {
      self.restore_local_usage(unsent);
    }
  }

  fn restore_local_usage(&self, unsent: LocalUsageBatch) {
    let (before, after) = {
      let mut map = self.runtime.local_usage.borrow_mut();
      let before = map.dropped_cnt();
      map.restore_batch(unsent);
      (before, map.dropped_cnt())
    };
    if after > before && (after == 1 || after.is_multiple_of(1_024)) {
      log::warn!("anydb: local usage map reached hard cap during retry; dropped_cnt={after}");
    }
  }

  /// Swaps out and waits for one pending metadata batch to drain into the
  /// Infra core during graceful shutdown.
  ///
  /// The data path already awaits a bounded send. Metadata shares the same
  /// global sink ring, so shutdown must apply the same backpressure instead
  /// of restoring the batch onto a core that is about to be destroyed.
  async fn flush_local_meta_usage_shutdown(&self) {
    self.drain_local_meta_usage();
    let batch = self.runtime.local_meta.borrow_mut().take_batch();
    if batch.is_empty() {
      return;
    }
    let sink = self
      .runtime
      .usage_sink
      .borrow()
      .as_ref()
      .map(UsageSink::clone_sink);
    let wait = Duration::from_millis(LOCAL_USAGE_FLUSH_INTERVAL_MS * 2);
    if let Some(sink) = sink.as_ref() {
      match send_meta_batch_backpressure(sink, batch, wait).await {
        Ok(()) => return,
        Err(batch) => {
          log::warn!("anydb: shutdown local metadata batch flush timed out or closed");
          self.restore_local_meta(batch);
          return;
        }
      }
    }
    self.restore_local_meta(batch);
  }

  /// Swaps out and sends one pending metadata batch to the Infra core.
  pub fn flush_local_meta_usage(&self) {
    self.drain_local_meta_usage();
    let batch = self.runtime.local_meta.borrow_mut().take_batch();
    if batch.is_empty() {
      return;
    }
    let unsent = if let Some(sink) = self.runtime.usage_sink.borrow().as_ref() {
      match sink.try_send_meta_batch(batch) {
        Ok(()) => return,
        Err(batch) => batch,
      }
    } else {
      batch
    };
    self.restore_local_meta(unsent);
  }

  fn restore_local_meta(&self, unsent: LocalMetaUsageBatch) {
    let (before, after) = {
      let mut map = self.runtime.local_meta.borrow_mut();
      let before = map.dropped_cnt();
      map.restore_batch(unsent);
      (before, map.dropped_cnt())
    };
    if after > before && (after == 1 || after.is_multiple_of(1_024)) {
      log::warn!(
        "anydb: local metadata usage map reached hard cap during retry; dropped_cnt={after}"
      );
    }
  }

  /// Number of distinct aggregated buckets currently buffered on this core.
  #[inline]
  #[must_use]
  pub fn local_usage_len(&self) -> usize {
    self.runtime.local_usage.borrow().len()
  }

  /// Number of local usage deltas dropped at the hard memory cap.
  #[inline]
  #[must_use]
  pub fn local_usage_dropped_cnt(&self) -> u64 {
    self.runtime.local_usage.borrow().dropped_cnt()
  }

  /// Number of distinct metadata buckets currently buffered on this core.
  #[inline]
  #[must_use]
  pub fn local_meta_len(&self) -> usize {
    self.runtime.local_meta.borrow().len()
  }

  /// Number of local metadata deltas dropped at the hard memory cap.
  #[inline]
  #[must_use]
  pub fn local_meta_dropped_cnt(&self) -> u64 {
    self.runtime.local_meta.borrow().dropped_cnt()
  }
}

/// Reference-counted idle database LRU tracker.
///
/// Pinned databases stay out of the eviction queue until their last holder
/// unpins them; unpinned databases compete in a bounded LRU whose overflow
/// triggers immediate per-DB cache reclamation.
pub(crate) struct IdleDbTracker {
  idle: BoundedLru<(OrgId, DatabaseId), ()>,
  pin_map: HashMap<(OrgId, DatabaseId), u32>,
}

impl IdleDbTracker {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      idle: BoundedLru::with_capacity_clamped(cap),
      pin_map: HashMap::default(),
    }
  }

  pub(crate) fn pin(&mut self, org_id: OrgId, db_id: DatabaseId) {
    let key = (org_id, db_id);
    self.idle.remove(&key);
    let slot = self.pin_map.entry(key).or_insert(0);
    *slot = slot.saturating_add(1);
  }

  pub(crate) fn unpin(&mut self, org_id: OrgId, db_id: DatabaseId) -> Option<(OrgId, DatabaseId)> {
    let key = (org_id, db_id);
    let cnt = self.pin_map.get_mut(&key)?;
    *cnt = cnt.saturating_sub(1);
    if *cnt > 0 {
      return None;
    }
    self.pin_map.remove(&key);
    self.idle.insert(key, ()).map(|(evicted, ())| evicted)
  }

  pub(crate) fn touch(&mut self, org_id: OrgId, db_id: DatabaseId) -> Option<(OrgId, DatabaseId)> {
    let key = (org_id, db_id);
    if self.pin_map.contains_key(&key) {
      return None;
    }
    self.idle.insert(key, ()).map(|(evicted, ())| evicted)
  }

  pub(crate) fn remove(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.idle.remove(&(org_id, db_id));
  }

  pub(crate) fn pop_idle(&mut self) -> Option<(OrgId, DatabaseId)> {
    self.idle.pop_tail().map(|(key, ())| key)
  }

  #[inline]
  pub(crate) fn is_pinned(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    self.pin_map.contains_key(&(org_id, db_id))
  }

  #[inline]
  pub(crate) fn has_pinned_org(&self, org_id: OrgId) -> bool {
    self.pin_map.keys().any(|(org, _)| *org == org_id)
  }

  #[inline]
  pub(crate) fn idle_len(&self) -> usize {
    self.idle.len()
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Captures the current drop/eviction generation of `(org_id, db_id)`.
  pub(crate) fn txid_scope_gen(&self, org_id: OrgId, db_id: DatabaseId) -> TxIdScopeGen {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .map_or_else(TxIdScopeGen::default, |state| TxIdScopeGen {
        evicted_inv_gen: state.evicted_inv_gen,
        dropped_ts: state.dropped_ts,
      })
  }

  /// Core-local byte-weighted statistics cache.
  #[inline]
  pub(crate) fn stats_cache(&self) -> &StatsTableCache {
    &self.catalog.stats_cache
  }

  /// Looks up a shared base catalog snapshot for `(org_id, db_id, epoch)`.
  #[inline]
  pub(crate) fn shared_catalog_snapshot(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
  ) -> Option<Rc<EmbedCatalog>> {
    self.catalog.catalog_snap_cache.get(org_id, db_id, epoch)
  }

  /// Publishes a shared base catalog snapshot for `(org_id, db_id, epoch)`.
  #[inline]
  pub(crate) fn cache_catalog_snapshot(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    epoch: u64,
    catalog: Rc<EmbedCatalog>,
  ) {
    self
      .catalog
      .catalog_snap_cache
      .insert(org_id, db_id, epoch, catalog);
  }

  /// Pins `(org_id, db_id)` so idle LRU eviction skips it while active.
  pub fn pin_db(&self, org_id: OrgId, db_id: DatabaseId) {
    self.inval.idle_db.borrow_mut().pin(org_id, db_id);
  }

  /// Releases one pin on `(org_id, db_id)`, reclaiming any evicted cold DB.
  pub fn unpin_db(&self, org_id: OrgId, db_id: DatabaseId) -> Option<(OrgId, DatabaseId)> {
    let evicted = self.inval.idle_db.borrow_mut().unpin(org_id, db_id);
    if let Some((ev_org, ev_db)) = evicted {
      self.reclaim_idle_db(ev_org, ev_db);
    }
    evicted
  }

  /// Marks an unpinned database recently used, reclaiming any LRU overflow.
  pub fn touch_idle_db(&self, org_id: OrgId, db_id: DatabaseId) -> Option<(OrgId, DatabaseId)> {
    let evicted = self.inval.idle_db.borrow_mut().touch(org_id, db_id);
    if let Some((ev_org, ev_db)) = evicted {
      self.reclaim_idle_db(ev_org, ev_db);
    }
    evicted
  }

  /// Reclaims every resident per-database cache for an unpinned database.
  pub fn reclaim_idle_db(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    if self.inval.idle_db.borrow().is_pinned(org_id, db_id) {
      return false;
    }
    self.inval.idle_db.borrow_mut().remove(org_id, db_id);
    self.catalog.kv.cache().remove_db(org_id.get(), db_id.get());
    let (table_id_li, view_rel_id_li) = {
      let dir = self.catalog.dir.borrow();
      let table_id_li = dir.table_id_li(org_id, db_id);
      let view_rel_id_li: Vec<u64> = dir
        .view_li(org_id, db_id)
        .map(|view| view_trigger_rel_id(org_id, db_id, view.meta.view_id))
        .collect();
      (table_id_li, view_rel_id_li)
    };
    self.catalog.dir.borrow_mut().evict_db(org_id, db_id);
    self.catalog.acl.borrow_mut().clear_db(org_id, db_id);
    self.invalidate_pg_db_cache(org_id, db_id);
    {
      let mut store = self.catalog.table_store.borrow_mut();
      for table_id in &table_id_li {
        store.remove(table_id);
      }
    }
    self.catalog.sequence.borrow_mut().clear_db(org_id, db_id);
    self.tier2.evict_db_scope(org_id, db_id);
    for table_id in &table_id_li {
      self.tier2.evict_table(org_id, db_id, table_id.get());
    }
    for rel_id in &view_rel_id_li {
      self.tier2.evict_table(org_id, db_id, *rel_id);
    }
    {
      let mut reg = self.plugin.reg.borrow_mut();
      self.plugin.host.clear_db_ext_scope(org_id, db_id, &mut reg);
    }
    self.plugin.host.clear_db_gen(org_id, db_id);
    self
      .catalog
      .txid_alloc_map
      .borrow_mut()
      .evict_db(org_id, db_id);
    self.catalog.stats_cache.evict_db(org_id, db_id);
    self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
    self
      .catalog
      .auto_id
      .0
      .invalidate_db(org_id.get(), db_id.get());
    let _ = self.catalog.sys_id.invalidate_db(org_id.get(), db_id.get());
    {
      let mut state = self.inval.db_state.borrow_mut();
      let keep_tombstone = state
        .get(&(org_id, db_id))
        .is_some_and(|s| !s.loaded && s.exist_ts == Tso::ZERO && s.dropped_ts > Tso::ZERO);
      if !keep_tombstone {
        state.remove(&(org_id, db_id));
      }
    }
    self.maybe_release_org_interest(org_id);
    true
  }

  /// Evicts idle databases until at most `target_idle` remain warm.
  pub fn evict_idle_dbs_to(&self, target_idle: usize) -> usize {
    let mut evicted = 0_usize;
    while self.inval.idle_db.borrow().idle_len() > target_idle {
      let Some((org_id, db_id)) = self.inval.idle_db.borrow_mut().pop_idle() else {
        break;
      };
      if self.reclaim_idle_db(org_id, db_id) {
        evicted = evicted.saturating_add(1);
      }
    }
    evicted
  }

  /// Bounds auxiliary per-core maps (`usage_committed`, `revoke_*_tso`).
  pub fn trim_auxiliary_maps(&self) {
    {
      let mut usage = self.runtime.usage_committed.borrow_mut();
      while usage.len() > USAGE_COMMITTED_CAP {
        if usage.pop_first().is_none() {
          break;
        }
      }
    }
    trim_tso_map(
      &mut self.cluster.revoke_committed_tso.borrow_mut(),
      REVOKE_COMMITTED_CAP,
    );
    trim_tso_map(
      &mut self.cluster.revoke_disconnected_tso.borrow_mut(),
      REVOKE_COMMITTED_CAP,
    );
  }

  /// Snapshot of bounded per-core metadata cache occupancy.
  #[must_use]
  pub fn metadata_cache_stats(&self) -> MetadataCacheStats {
    let txid = self.catalog.txid_alloc_map.borrow();
    MetadataCacheStats {
      txid_strong_len: txid.strong_len(),
      txid_weak_len: txid.weak_len(),
      stats_len: self.catalog.stats_cache.len(),
      stats_bytes: self.catalog.stats_cache.size_bytes(),
      catalog_snap_len: self.catalog.catalog_snap_cache.len(),
      catalog_snap_bytes: self.catalog.catalog_snap_cache.size_bytes(),
      idle_db_len: self.inval.idle_db.borrow().idle_len(),
      usage_committed_len: self.runtime.usage_committed.borrow().len(),
    }
  }
}

/// Drops the oldest-timestamp entries once an org revocation map exceeds `cap`.
fn trim_tso_map(map: &mut HashMap<OrgId, Tso>, cap: usize) {
  if map.len() <= cap {
    return;
  }
  let mut entry_li: Vec<(OrgId, Tso)> = map.iter().map(|(&org, &ts)| (org, ts)).collect();
  entry_li.sort_unstable_by_key(|&(_, ts)| ts);
  let drop_cnt = map.len().saturating_sub(cap);
  for (org, _) in entry_li.into_iter().take(drop_cnt) {
    map.remove(&org);
  }
}

/// Resident catalog, allocators and open stores of one core.
pub(crate) struct CatalogPlane<B: KvClient> {
  /// Catalog bound to this core's TiKV client.
  pub(crate) kv: Rc<Catalog<B>>,
  /// Lazily loaded per-database catalog view of this core.
  pub(crate) dir: Rc<RefCell<OrgCatalog>>,
  /// Per-core PostgreSQL table ACL, default-privilege, and default-role table.
  pub(crate) acl: RefCell<PgAclState>,
  /// Per-core auto-increment windows.
  pub(crate) auto_id: Rc<AutoIdCache<B>>,
  /// Cluster-global identifier allocator over `SYS_AUTOID`.
  pub(crate) sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  /// Bounded strong+weak cache of per-database durable write-xid allocators.
  pub(crate) txid_alloc_map: RefCell<TxIdAllocCache<B>>,
  /// Byte-weighted SIEVE cache of decoded `SYS_STATS` catalogs.
  pub(crate) stats_cache: StatsTableCache,
  /// Byte-weighted SIEVE cache of shared base `EmbedCatalog` snapshots.
  pub(crate) catalog_snap_cache: CatalogSnapCache,
  /// Table stores opened by DDL and DML of this core.
  pub(crate) table_store: RefCell<HashMap<TableId, TableStore>>,
  /// Shared online DDL executor of this core, created on first use.
  pub(crate) ddl_exec: RefCell<Option<Rc<DdlExecutor<B>>>>,
  /// Per-core replay buffer shared by every session of this core.
  ///
  /// Values are reserved from the cluster-global `SYS_AUTOID` allocator; the
  /// buffer only replays values already reserved by a retryable evaluation and
  /// never mints an authoritative sequence value on its own.
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
}

/// Storage wiring of one core: backends, keyspaces and the timestamp source.
pub(crate) struct StorePlane<B: KvClient> {
  /// Control-plane backend bound to the `<prefix>_sys` keyspace.
  ///
  /// Orgs, roles, the catalog, auto-increment watermarks and coordination
  /// leases live here instead of competing with the user data plane.
  pub(crate) sys_backend: B,
  /// Shared per-core transport behind every real TiKV client.
  pub(crate) real_transport: Option<TiKvTransport>,
  /// Shared per-core coprocessor client (populated when targeting real TiKV).
  pub(crate) copr_client: Option<Rc<CoprClient<B>>>,
  /// Resolved keyspace.
  pub(crate) keyspace: KeyspaceCodec,
  /// Timestamp source of this core, backed by its static client.
  pub(crate) tso: EmbedTso<B>,
}

/// Cluster and session coordination of one core.
pub(crate) struct ClusterPlane<B: KvClient> {
  /// Worker core index of this engine inside its compute node.
  ///
  /// Sibling cores share `node_id` but differ here, so a cluster listener can
  /// suppress only the echo of its own core while still delivering a notice
  /// published on another core of the same node.
  pub(crate) core_id: Cell<usize>,
  /// Per-core advisory-lease manager for sessions of this core.
  ///
  /// The durable authority is `SYS_ADVISORY_LOCK` arbitrated through TiKV CAS;
  /// this handle only tracks the leases those sessions currently hold.
  pub(crate) advisory: Rc<AdvisoryLockManager<B>>,
  /// Local release signal woken by every advisory unlock of this process.
  pub(crate) lock_wake: Rc<MeshLockWake>,
  /// Local activity signal woken when this core first holds or releases an
  /// advisory lease, so the renewal loop only runs while leases are held.
  pub(crate) advisory_activity: Rc<Notify>,
  /// Local activity signal woken when a backend unregisters, so a drop waits on
  /// an event instead of polling the session count.
  pub(crate) session_drop_wake: Rc<Notify>,
  /// Cached cluster activity and replication rows.
  pub(crate) cluster_view: RefCell<ClusterViewState>,
  /// Backend signals staged for the asynchronous catalog writer.
  pub(crate) signal_li: Rc<RefCell<Vec<BackendSignal>>>,
  /// Local backend activity exposed by `pg_stat_activity`.
  pub(crate) activity_map: RefCell<HashMap<u32, SessionActivity>>,
  /// Local backends a cross-node cancel signal can abort.
  ///
  /// Secret verification lives in the protocol server's cancel registry, so an
  /// engine entry only carries the abort source of its session.
  pub(crate) cancel_map: RefCell<HashMap<u32, CancelReg>>,
  /// Reason of the latest cancel signal delivered to each local backend.
  pub(crate) cancel_reason_map: RefCell<HashMap<u32, CancelReason>>,
  /// Wire-level abort state of every worker core bound to this engine.
  ///
  /// Entries are keyed by worker core, so a sibling worker registering its
  /// listener state never replaces another worker's registration.
  pub(crate) local_abort_hook: RefCell<HashMap<usize, LocalAbortHook>>,
  /// Multi-core broadcast bus of this node.
  pub(crate) peer_db_hook: RefCell<Option<PeerDbHook>>,
  /// Active background inbound subscription abort handles keyed by `(org, db, name)`.
  pub(crate) sub_abort: Rc<RefCell<SubAbortMap>>,
  /// Latest committed organization revocation TSO observed by this core.
  pub(crate) revoke_committed_tso: RefCell<HashMap<OrgId, Tso>>,
  /// Latest committed revocation whose local sessions were disconnected.
  pub(crate) revoke_disconnected_tso: RefCell<HashMap<OrgId, Tso>>,
  /// Admission floor published by the latest feed reconnect gap.
  pub(crate) revoke_gap_floor: Cell<u64>,
  /// Whether the latest feed reconnect gap has not been re-confirmed yet.
  pub(crate) revoke_gap_open: Cell<bool>,
}

/// Runtime knobs, billing and GC control of one core.
pub(crate) struct RuntimePlane {
  /// Bound plans shared by every session of this core.
  ///
  /// Entries carry table-version metadata and are invalidated by targeted
  /// table version changes instead of database-wide epochs.
  pub(crate) plan_cache: SharedPlanCache<CachedPlanEntry>,
  /// Generation bumped whenever [`EngineCtx::clear_plan_cache`] clears the cache.
  pub(crate) plan_cache_gen: Cell<u64>,
  /// Per-operator memory budget in bytes.
  pub(crate) work_mem: usize,
  /// Creation-time template for `CREATE ORG`.
  pub(crate) default_org_timeout: TimeoutCeiling,
  /// Allocate a conflict identity only after the arbiter probe.
  pub(crate) on_conflict_defer_autoid: bool,
  /// Whether READ COMMITTED checks the commit timestamp of each read.
  pub(crate) enable_rc_check_ts: bool,
  /// Worker sink forwarding usage slices to the Infra core.
  pub(crate) usage_sink: RefCell<Option<UsageSink>>,
  /// Worker-core local usage aggregation table flushed in low-frequency batches.
  pub(crate) local_usage: RefCell<LocalUsageMap>,
  /// Worker-core local metadata aggregation table flushed independently.
  pub(crate) local_meta: RefCell<LocalMetaUsageMap>,
  /// Explicit metadata usage context shared by this core's catalog and org writers.
  pub(crate) meta_usage: MetaUsageCtx,
  /// Optional per-worker SPSC sender forwarding aggregated usage batches.
  pub(crate) local_usage_tx: RefCell<Option<LocalUsageTx>>,
  /// Compacted usage totals indexed by `(org_id, db_id)`.
  pub(crate) usage_committed: RefCell<UsageBucketMap>,
  /// Pending dropped table ranges queued for GC safe-point drain.
  pub(crate) gc_queue: RefCell<GcQueue>,
  /// GC control-plane source of this core, installed by the concrete boot path.
  ///
  /// A purely injected backend leaves it unset and owns its GC control plane.
  pub(crate) gc: Option<Rc<PdClient>>,
}

/// Node lease, schema proofs and transaction snapshot pins of one core.
pub(crate) struct LeasePlane {
  /// Zero-RPC, lease-backed descriptor version proof of this node.
  pub(crate) schema_validator: Rc<SchemaValidator>,
  /// Control-plane CDC watermark this core has applied, as a PD TSO.
  pub(crate) applied_control_ts: Cell<u64>,
  /// Last wall-clock millisecond when the node lease was published.
  pub(crate) last_node_lease_ms: Cell<u64>,
  /// Applied catalog epoch carried by the last published node lease.
  pub(crate) last_node_lease_ver: Cell<u64>,
  /// Oldest snapshot timestamp carried by the last published node lease.
  pub(crate) last_node_lease_oldest: Cell<u64>,
  /// Offset from the local wall clock to the PD TSO physical clock.
  ///
  /// Lease timestamps are TSO milliseconds while the rest of the session uses
  /// wall-clock milliseconds, so the synchronous proof checks translate through
  /// this observed offset instead of mixing the two clocks.
  pub(crate) tso_wall_offset_ms: Cell<i64>,
  /// Start timestamp of every live explicit transaction, keyed by backend pid.
  ///
  /// The GC safe point must never pass the oldest snapshot still in use, so
  /// the Infra core publishes the minimum of this map on every heartbeat.
  pub(crate) active_txn_ts: RefCell<HashMap<u32, u64>>,
}

/// Catalog invalidation and org snapshot plumbing of one core.
pub(crate) struct InvalPlane<B: KvClient> {
  /// Local DDL invalidations forwarded to the Infra core for cross-worker fan-out.
  pub(crate) inv_tx: RefCell<Option<InvalidationTx>>,
  /// Whether the last targeted forward dropped because the ring was full.
  ///
  /// The next forward then publishes a full invalidation first, so a saturated
  /// ring can never silently leave a sibling core with a stale descriptor.
  pub(crate) inv_overflow: Cell<bool>,
  /// Per-database lazy load state and invalidation epochs.
  pub(crate) db_state: RefCell<DbStateMap>,
  /// Reference-counted idle database LRU tracker.
  pub(crate) idle_db: RefCell<IdleDbTracker>,
  /// Bounded dual-limit cache for `_sys` role graphs and `_pg` single-database auth entries.
  pub(crate) org_cache: RefCell<org_cache::OrgAuthCache>,
  /// Weak handles of every org plane registered on this core.
  pub(crate) org_plane_li: RefCell<Vec<Weak<EmbedOrgPlane<B>>>>,
  /// Monotonic id generator for inbound subscription worker registrations.
  /// Cross-core organization cache interest registration state.
  pub(crate) org_interest: RefCell<org_interest::OrgInterestState>,
}

/// Plugin registry and native host of one core.
pub(crate) struct PluginPlane {
  /// Per-core PostgreSQL extension function, operator, type, and GUC registry.
  pub(crate) reg: Rc<RefCell<PluginRegistry>>,
  /// Per-core plugin lifecycle and optional native C-ABI host.
  pub(crate) host: Rc<EmbedPluginHost>,
}
