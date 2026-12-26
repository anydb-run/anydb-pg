//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body lives in [`anydb_runtime`]; this file binds it to the store,
//! restarts it after a terminal poll failure and fences tenant retry growth.

use core::{cell::RefCell, mem::take, result::Result as CoreResult};
use std::{
  collections::VecDeque,
  rc::{Rc, Weak},
};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_catalog::{
  CatalogInvalidation, SYS_AUTOID, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_STATS,
  decode_table_lock_guard_mask, parse_table_lock_guard_key, parse_table_lock_holder_key,
  table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, DEFAULT_PENDING_CAP, InvalidationKey, PipelineCfg, WatchRouter,
};
use anydb_rel_sys::PrincipalRow;
use anydb_spi_kv::{CdcEvent, CdcOp, KvStore};
use anydb_spi_rel::{RelRow, SpiRowCodec, StaticTable};
use anydb_spi_sql::ChangeOp;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{KeyspaceSlot, RowCodec, RowScratch};
use hio::{Either, rt::PlatWake, select, try_spawn_local, yield_now};
use hio_chan::{MAsyncRx, mpmc};
use hio_sync::{AbortSource, AbortToken, Notify};
use ihash::HashSet;

use super::AnyDbInstance;
use crate::{
  Error, Result,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed, sys_meta_cfg},
  engine::{EngineCtx, RuntimeInvalidation},
};

type CatalogFeedPair<S> = (RuntimeCdcFeed<S>, Option<RuntimeCdcFeed<S>>);
/// Poll each physical keyspace once, with independent replay checkpoints.
pub(super) struct CatalogFeed<S: CdcFeedSpi> {
  pg: RuntimeCdcFeed<S>,
  sys: Option<RuntimeCdcFeed<S>>,
  pg_ts: Tso,
  sys_ts: Tso,
  sys_first: bool,
  wake: Rc<Notify>,
  tenant_cdc: TenantCdcState,
}

impl<S: CdcFeedSpi> CatalogFeed<S> {
  pub(super) fn checkpoint(&self) -> u64 {
    if self.sys.is_some() {
      self.pg_ts.min(self.sys_ts).get()
    } else {
      self.pg_ts.get()
    }
  }

  /// Whether an ordered tenant CDC failure has raised an unconsumed gap.
  pub(super) fn has_tenant_cdc_gap(&self) -> bool {
    self.tenant_cdc.queue.borrow().gap_ts.is_some()
  }

  /// Replays any previously failed tenant CDC updates before clearing a feed gap.
  pub(super) async fn replay_failed_tenant_cdc<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &Rc<EngineCtx<B>>,
  ) -> CoreResult<(), Tso> {
    self.tenant_cdc.replay_failed(engine).await
  }

  pub(super) async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if let Some(gap_ts) = self.tenant_cdc.queue.borrow_mut().gap_ts.take() {
      log::warn!(
        "anydb: tenant CDC apply failed at ts {}, triggering feed recovery",
        gap_ts.get()
      );
      return Err(anydb_cdc::Error::Aborted);
    }
    if let Some(sys) = &mut self.sys {
      // A busy data feed must not starve access revocations.
      self.sys_first = !self.sys_first;
      let (left, right) = if self.sys_first {
        ((sys, &mut self.sys_ts), (&mut self.pg, &mut self.pg_ts))
      } else {
        ((&mut self.pg, &mut self.pg_ts), (sys, &mut self.sys_ts))
      };
      let (batch, primary_ts, other, other_ts) = match select(left.0.next(), right.0.next()).await {
        Either::Left(res) => (res?, left.1, right.0, right.1),
        Either::Right(res) => (res?, right.1, left.0, left.1),
      };
      *primary_ts = batch
        .as_ref()
        .map_or(*primary_ts, |b| (*primary_ts).max(b.resolved_ts));
      if batch.as_ref().is_some_and(CdcChangeBatch::is_empty) {
        for _ in 0..8 {
          if let Either::Left(other_res) = select(other.next(), yield_now()).await {
            let extra = other_res?;
            *other_ts = extra
              .as_ref()
              .map_or(*other_ts, |b| (*other_ts).max(b.resolved_ts));
            if extra.is_some() {
              return Ok(extra);
            }
            break;
          }
        }
      }
      Ok(batch)
    } else {
      let batch = self.pg.next().await?;
      if let Some(b) = &batch {
        self.pg_ts = self.pg_ts.max(b.resolved_ts);
      }
      Ok(batch)
    }
  }

  /// Readiness signal shared by every feed of this instance.
  pub(super) fn ready_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.wake)
  }

  pub(super) fn abort(&mut self) {
    self.pg.abort();
    if let Some(sys) = &mut self.sys {
      sys.abort();
    }
    self.tenant_cdc.shutdown();
  }

  pub(super) fn open<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pg_ts: Tso,
    sys_ts: Tso,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    let wake = Rc::new(Notify::new());
    let (pg, sys) = Self::open_feeds(engine, pg_ts, sys_ts, &wake)?;
    Ok(Self {
      pg,
      sys,
      pg_ts,
      sys_ts,
      sys_first: false,
      tenant_cdc: TenantCdcState::new(Rc::clone(&wake)),
      wake,
    })
  }

  fn open_feeds<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pg_ts: Tso,
    sys_ts: Tso,
    wake: &Rc<Notify>,
  ) -> Result<CatalogFeedPair<S>>
  where
    S: CdcOpen<B>,
  {
    let mut pg_cfg = sys_meta_cfg(pg_ts);
    pg_cfg = pg_cfg
      .with_key_range(
        table_boundary(SYS_STATS),
        table_boundary(SYS_STATS.saturating_add(1)),
      )
      .with_key_range(
        table_boundary(SYS_NOTIFY_LOG),
        table_boundary(SYS_NOTIFY_LOG.saturating_add(1)),
      );
    let single_keyspace = engine.store.sys_keyspace.id() == engine.store.keyspace.id();
    if single_keyspace {
      pg_cfg = pg_cfg.with_key_range(b"s".to_vec(), b"u".to_vec());
    }
    let pg = S::open_with_wake(
      &engine.backend,
      &engine.store.keyspace,
      pg_cfg,
      Rc::clone(wake),
    )?;
    let sys = if single_keyspace {
      None
    } else {
      let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, sys_ts)
        .with_key_range(b"s".to_vec(), b"u".to_vec())
        .with_key_range(
          table_boundary(SYS_AUTOID),
          table_boundary(SYS_AUTOID.saturating_add(1)),
        );
      cfg.filter_loop = false;
      cfg.old_value = false;
      Some(S::open_with_wake(
        &engine.store.sys_backend,
        &engine.store.sys_keyspace,
        cfg,
        Rc::clone(wake),
      )?)
    };
    Ok((pg, sys))
  }

  pub(super) fn restart<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &EngineCtx<B>,
  ) -> Result<()>
  where
    S: CdcOpen<B>,
  {
    let (pg, sys) = Self::open_feeds(engine, self.pg_ts, self.sys_ts, &self.wake)?;
    self.pg = pg;
    self.sys = sys;
    self.sys_first = false;
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> AnyDbInstance<B, S> {
  /// Hard cap of the tenant CDC retry buffer, in events and distinct tenants.
  pub const TENANT_CDC_RETRY_FENCE: usize = TENANT_CDC_RETRY_CAP;

  /// Readiness notification fired when the instance has a CDC batch to drain.
  #[must_use]
  pub fn infra_wake(&self) -> Rc<Notify> {
    self.cdc.ready_wake()
  }

  /// Occupancy of the tenant CDC retry buffer as `(events, distinct tenants)`.
  ///
  /// Neither value exceeds [`Self::TENANT_CDC_RETRY_FENCE`]: the buffer drops
  /// further events and falls back to checkpoint recovery.
  #[must_use]
  pub fn tenant_cdc_retry_len(&self) -> (usize, usize) {
    let st = self.cdc.tenant_cdc.queue.borrow();
    (st.retry_li.len(), st.retry_set.len())
  }

  /// Marks every catalog cache dirty and restarts the feed after a poll failure.
  pub(crate) fn recover_cdc(&mut self, err: anydb_cdc::Error) -> Error {
    let ts = Tso::new(self.cdc_checkpoint());
    log::warn!(
      "anydb: catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
      ts.get()
    );
    // A skipped revocation is possible until the rebuilt feed resumes, so
    // fence sessions admitted before the checkpoint and report the gap open.
    self.engine.begin_cdc_gap(ts);
    self
      .engine
      .apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
    self.publish_key(InvalidationKey::All, ts);
    if let Err(rebuild) = self.cdc.restart(&self.engine) {
      // Checkpoint restart failed: report so the Infra loop stops cleanly.
      log::error!("anydb: catalog CDC feed rebuild failed: {rebuild}");
      return rebuild;
    }
    Error::Cdc(Box::new(err))
  }
}

/// Initial reconnect delay after a catalog CDC poll failure, in milliseconds.
pub(crate) const RETRY_BASE_MS: u64 = 100;
/// Upper bound of the exponential catalog CDC reconnect delay, in milliseconds.
pub(crate) const RETRY_MAX_MS: u64 = 2_000;

/// Doubles one reconnect delay up to [`RETRY_MAX_MS`].
pub(crate) fn next_backoff(current: u64) -> u64 {
  if current == 0 {
    RETRY_BASE_MS
  } else {
    current.saturating_mul(2).min(RETRY_MAX_MS)
  }
}

/// Publishes one invalidation onto the worker mesh, stopping the Infra core on
/// failure because a worker could otherwise keep serving a stale descriptor.
pub(crate) fn publish_invalidation(
  watch: &mut WatchRouter<PlatWake>,
  key: InvalidationKey,
  resolved_ts: Tso,
) -> CoreResult<(), String> {
  watch
    .publish_invalidation(key, resolved_ts)
    .map(|_| ())
    .map_err(|err| format!("invalidation publish failed: {err}"))
}

/// Drains every locally submitted invalidation into the engine and the watcher
/// before every wait, so a local DDL skips the periodic RPC delay.
pub(crate) fn drain_source_invalidation<B: KvStore + Clone + 'static>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B>,
  watch: &mut WatchRouter<PlatWake>,
) -> CoreResult<(), String> {
  while let Ok(msg) = source.try_recv() {
    let invalidation = RuntimeInvalidation::from(msg);
    engine.apply_invalidation(invalidation);
    publish_invalidation(watch, invalidation.key, invalidation.commit_ts)?;
  }
  if watch.has_pending() {
    watch
      .pump(DEFAULT_PENDING_CAP)
      .map_err(|err| format!("invalidation pump failed: {err}"))?;
  }
  Ok(())
}

/// Parses one `SYS_STATS` key into `(org_id, db_id, phys_table_id)`.
fn parse_stats_key_table(key: &[u8]) -> Option<(OrgId, anydb_base::DatabaseId, i64)> {
  // Layout: b't' (1) || encode_i64(SYS_STATS) (8) || b"_r" (2) || org (8) || db (8) || table (8) || col (8)
  if key.len() != 43 || table_id_of(key) != Some(SYS_STATS) || key.get(9..11) != Some(b"_r") {
    return None;
  }
  let org_raw: [u8; 8] = key.get(11..19)?.try_into().ok()?;
  let db_raw: [u8; 8] = key.get(19..27)?.try_into().ok()?;
  let table_raw: [u8; 8] = key.get(27..35)?.try_into().ok()?;
  let phys_u64 = u64::from_be_bytes(table_raw);
  let phys_table_id = i64::try_from(phys_u64).ok()?;
  Some((
    OrgId::new(u64::from_be_bytes(org_raw)),
    DatabaseId::new(u64::from_be_bytes(db_raw)),
    phys_table_id,
  ))
}

/// Whether `key` is the table-lock invalidation of one physical table.
fn is_same_table_lock(key: &InvalidationKey, org_id: u64, db_id: u64, table_id: u64) -> bool {
  matches!(
    key,
    InvalidationKey::TableLock {
      org_id: s_org,
      db_id: s_db,
      table_id: s_tbl,
      ..
    } if s_org.get() == org_id && s_db.get() == db_id && *s_tbl == table_id
  )
}

/// Extracts `SYS_STATS`, table-lock and `SYS_NODE_LEASE` invalidations from one CDC batch.
///
/// Deduplicates within the batch so bulk `ANALYZE` or lease bursts emit a single
/// compact message per table or node-lease wake.
pub(crate) fn extract_control_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  let mut lease_ts: Option<Tso> = None;
  for change in change_li {
    if let Some((org_id, db_id, phys_table_id)) = parse_stats_key_table(&change.key) {
      let key = InvalidationKey::Stats {
        org_id,
        db_id,
        phys_table_id,
      };
      match out_li.iter_mut().find(|(seen, _)| *seen == key) {
        Some((_, ts)) => *ts = (*ts).max(change.commit_ts),
        None => out_li.push((key, change.commit_ts)),
      }
      continue;
    }
    if let Some((org_id, db_id, table_id)) = parse_table_lock_guard_key(&change.key) {
      let guard_mask = change.value().map_or(Some(0), decode_table_lock_guard_mask);
      let key = InvalidationKey::TableLock {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        table_id,
        guard_mask,
      };
      if let Some((seen, ts)) = out_li
        .iter_mut()
        .find(|(seen, _)| is_same_table_lock(seen, org_id, db_id, table_id))
      {
        *seen = key;
        *ts = (*ts).max(change.commit_ts);
      } else {
        out_li.push((key, change.commit_ts));
      }
      continue;
    }
    if let Some((org_id, db_id, table_id, ..)) = parse_table_lock_holder_key(&change.key) {
      // A holder Put without a guard row update in the same transaction
      // conservatively forces TiKV verification so no lock bit can be missed.
      if change.value().is_some() {
        let holder = InvalidationKey::TableLock {
          org_id: OrgId::new(org_id),
          db_id: DatabaseId::new(db_id),
          table_id,
          guard_mask: None,
        };
        let found = out_li
          .iter_mut()
          .find(|(seen, _)| is_same_table_lock(seen, org_id, db_id, table_id));
        match found {
          Some((
            InvalidationKey::TableLock {
              guard_mask: Some(_),
              ..
            },
            ts,
          )) if *ts >= change.commit_ts => {}
          Some((seen, ts)) => {
            *seen = holder;
            *ts = (*ts).max(change.commit_ts);
          }
          None => out_li.push((holder, change.commit_ts)),
        }
      }
      continue;
    }
    if table_id_of(&change.key) == Some(SYS_NODE_LEASE) {
      lease_ts = Some(lease_ts.map_or(change.commit_ts, |cur| cur.max(change.commit_ts)));
    }
  }
  if let Some(ts) = lease_ts {
    out_li.push((InvalidationKey::NodeLease, ts));
  }
}

/// Feeds committed node-lease and admin control-plane rows to local watchers
/// and frozen caches.
pub(crate) fn apply_node_lease_change_li<B: KvStore + Clone + 'static, S: CdcFeedSpi>(
  engine: &Rc<EngineCtx<B>>,
  feed: &mut CatalogFeed<S>,
  change_li: &[CdcChange],
) -> CoreResult<(), Tso> {
  apply_admin_change_li(engine, &mut feed.tenant_cdc, change_li)?;
  let Ok(executor) = engine.ddl_executor() else {
    return Ok(());
  };
  for change in change_li {
    if let Err(err) = executor.apply_node_lease_change(change) {
      log::warn!("anydb: node lease event apply failed: {err}");
    }
  }
  Ok(())
}

const TENANT_CDC_QUEUE_CAP: usize = 64;
const TENANT_CDC_TASK_TENANT_CAP: usize = 64;
/// Hard cap of the tenant CDC retry buffer, in events and distinct tenants.
const TENANT_CDC_RETRY_CAP: usize = TENANT_CDC_QUEUE_CAP * TENANT_CDC_TASK_TENANT_CAP;

struct TenantCdcTask {
  max_ts: Tso,
  tenant_set: HashSet<u64>,
  event_li: Vec<CdcEvent>,
}

#[derive(Default)]
struct TenantCdcQueue {
  pending: VecDeque<TenantCdcTask>,
  in_flight: bool,
  retry_set: HashSet<u64>,
  retry_li: Vec<CdcEvent>,
  retry_ts: Tso,
  gap_ts: Option<Tso>,
}

impl TenantCdcQueue {
  /// Appends retry events inside [`TENANT_CDC_RETRY_CAP`], dropping the rest
  /// and reporting saturation so the caller recovers from the CDC checkpoint.
  fn push_retry(&mut self, ts: Tso, event_li: Vec<CdcEvent>, set_gap: bool) -> bool {
    let mut saturated = false;
    for ev in event_li {
      let Some((org_id, ..)) = RuntimeInvalidation::parse_colocated_row_key(ev.key.as_slice())
      else {
        continue;
      };
      if self.retry_li.len() >= TENANT_CDC_RETRY_CAP && !self.retry_set.contains(&org_id.get()) {
        saturated = true;
        break;
      }
      if self.retry_set.insert(org_id.get()) {
        self.retry_li.push(ev);
      }
    }
    self.retry_ts = self.retry_ts.max(ts);
    if saturated {
      log::warn!(
        "anydb: tenant CDC retry buffer fenced at {} events, ts {}",
        TENANT_CDC_RETRY_CAP,
        ts.get()
      );
    }
    if saturated || set_gap {
      self.gap_ts = Some(self.gap_ts.map_or(ts, |cur| cur.max(ts)));
    }
    saturated
  }
}

/// Re-queues `(tenant, event)` pairs rejected by the FIFO queue or its worker.
fn retry_pending_events(st: &mut TenantCdcQueue, max_ts: Tso, events: Vec<(u64, CdcEvent)>) {
  let ev_li: Vec<CdcEvent> = events.into_iter().map(|(_, ev)| ev).collect();
  st.push_retry(max_ts, ev_li, false);
}

/// Instance-owned bounded FIFO coordinator for ordered `TenantPlane::apply_cdc`.
pub(super) struct TenantCdcState {
  queue: Rc<RefCell<TenantCdcQueue>>,
  wake: Rc<Notify>,
  idle_notify: Rc<Notify>,
  feed_wake: Rc<Notify>,
  worker_abort: AbortSource,
  worker_started: bool,
}

impl Drop for TenantCdcState {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl TenantCdcState {
  fn new(feed_wake: Rc<Notify>) -> Self {
    Self {
      queue: Rc::new(RefCell::new(TenantCdcQueue::default())),
      wake: Rc::new(Notify::new()),
      idle_notify: Rc::new(Notify::new()),
      feed_wake,
      worker_abort: AbortSource::new(),
      worker_started: false,
    }
  }

  fn shutdown(&mut self) {
    self.worker_abort.abort();
    self.wake.notify_waiter_li();
    self.idle_notify.notify_waiter_li();
  }

  async fn replay_failed<B: KvStore + Clone + 'static>(
    &self,
    engine: &Rc<EngineCtx<B>>,
  ) -> CoreResult<(), Tso> {
    let stop = self.worker_abort.token();
    if self.queue.borrow().retry_li.is_empty() {
      return Ok(());
    }
    while self.queue.borrow().in_flight && !stop.is_aborted() {
      self.idle_notify.notified().await;
    }
    if stop.is_aborted() {
      return Err(self.queue.borrow().retry_ts);
    }
    let (ev_li, retry_ts) = {
      let mut st = self.queue.borrow_mut();
      if st.retry_li.is_empty() {
        return Ok(());
      }
      st.retry_set.clear();
      (take(&mut st.retry_li), st.retry_ts)
    };
    if let Err(err) = engine.tenant_plane().apply_cdc(&ev_li).await {
      log::warn!(
        "anydb: tenant CDC replay failed at ts {}: {err}",
        retry_ts.get()
      );
      self.queue.borrow_mut().push_retry(retry_ts, ev_li, false);
      return Err(retry_ts);
    }
    {
      let mut st = self.queue.borrow_mut();
      st.retry_ts = Tso::ZERO;
      if st.gap_ts.is_some_and(|gap_ts| gap_ts <= retry_ts) {
        st.gap_ts = None;
      }
    }
    self.wake.notify_one();
    Ok(())
  }

  fn enqueue<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &Rc<EngineCtx<B>>,
    max_ts: Tso,
    events: Vec<(u64, CdcEvent)>,
  ) -> CoreResult<(), Tso> {
    if !self.worker_started {
      let token = self.worker_abort.token();
      if token.is_aborted()
        || try_spawn_local(run_tenant_cdc_worker(
          Rc::downgrade(engine),
          Rc::downgrade(&self.queue),
          Rc::clone(&self.wake),
          Rc::clone(&self.idle_notify),
          Rc::clone(&self.feed_wake),
          token,
        ))
        .is_err()
      {
        log::error!(
          "anydb: tenant CDC worker unavailable, fencing ts {}",
          max_ts.get()
        );
        retry_pending_events(&mut self.queue.borrow_mut(), max_ts, events);
        return Err(max_ts);
      }
      self.worker_started = true;
    }

    let mut st = self.queue.borrow_mut();
    if let Some(existing) = st.pending.back_mut()
      && existing.tenant_set.len() < TENANT_CDC_TASK_TENANT_CAP
    {
      existing.max_ts = existing.max_ts.max(max_ts);
      for (tid, ev) in events {
        if existing.tenant_set.insert(tid) {
          existing.event_li.push(ev);
        }
      }
      self.wake.notify_one();
      return Ok(());
    }

    if st.pending.len() >= TENANT_CDC_QUEUE_CAP {
      log::error!(
        "anydb: tenant CDC FIFO queue saturated at {} tasks, fencing ts {}",
        st.pending.len(),
        max_ts.get()
      );
      retry_pending_events(&mut st, max_ts, events);
      return Err(max_ts);
    }

    let mut tenant_set = HashSet::default();
    let mut event_li = Vec::with_capacity(events.len());
    for (tid, ev) in events {
      if tenant_set.insert(tid) {
        event_li.push(ev);
      }
    }
    st.pending.push_back(TenantCdcTask {
      max_ts,
      tenant_set,
      event_li,
    });
    self.wake.notify_one();
    Ok(())
  }
}

async fn run_tenant_cdc_worker<B: KvStore + Clone + 'static>(
  engine: Weak<EngineCtx<B>>,
  queue: Weak<RefCell<TenantCdcQueue>>,
  wake: Rc<Notify>,
  idle_notify: Rc<Notify>,
  feed_wake: Rc<Notify>,
  stop: AbortToken,
) {
  while !stop.is_aborted() {
    let next = {
      let Some(queue_rc) = queue.upgrade() else {
        break;
      };
      let mut st = queue_rc.borrow_mut();
      if st.gap_ts.is_some() || !st.retry_li.is_empty() {
        None
      } else if let Some(task) = st.pending.pop_front() {
        st.in_flight = true;
        Some(task)
      } else {
        None
      }
    };
    let Some(task) = next else {
      match select(wake.notified(), stop.aborted()).await {
        Either::Left(()) => continue,
        Either::Right(()) => break,
      }
    };
    let apply_res = {
      let Some(engine_rc) = engine.upgrade() else {
        break;
      };
      let plane = engine_rc.tenant_plane();
      match select(plane.apply_cdc(&task.event_li), stop.aborted()).await {
        Either::Left(res) => Some(res),
        Either::Right(()) => None,
      }
    };
    let Some(queue_rc) = queue.upgrade() else {
      break;
    };
    let mut st = queue_rc.borrow_mut();
    st.in_flight = false;
    match apply_res {
      None => {
        idle_notify.notify_waiter_li();
        break;
      }
      Some(Ok(_)) => {
        idle_notify.notify_waiter_li();
      }
      Some(Err(err)) => {
        log::error!(
          "anydb: ordered tenant CDC apply failed at ts {}: {err}",
          task.max_ts.get()
        );
        st.push_retry(task.max_ts, task.event_li, true);
        feed_wake.notify_one();
        idle_notify.notify_waiter_li();
      }
    }
  }
}

fn decode_principal_row(raw: &[u8], scratch: &mut RowScratch) -> CoreResult<PrincipalRow, String> {
  let decoded = SpiRowCodec
    .decode_row(PrincipalRow::SCHEMA.col_li, raw, &[], scratch)
    .map_err(|err| err.to_string())?;
  PrincipalRow::decode(&decoded).map_err(|err| err.to_string())
}

/// Applies committed control-plane principal & tenant CDC rows onto this core's caches.
pub(crate) fn apply_admin_change_li<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  tenant_cdc: &mut TenantCdcState,
  change_li: &[CdcChange],
) -> CoreResult<(), Tso> {
  let mut tenant_seen = HashSet::default();
  let mut tenant_events: Vec<(u64, CdcEvent)> = Vec::new();
  let mut tenant_max_ts = Tso::ZERO;
  let mut scratch = RowScratch::new();
  for (seq, change) in change_li.iter().enumerate() {
    let Some((org_id, table_id, _handle)) =
      RuntimeInvalidation::parse_colocated_row_key(change.key.as_slice())
    else {
      continue;
    };
    if table_id == sys_table_id::TENANT {
      tenant_max_ts = tenant_max_ts.max(change.commit_ts);
      if tenant_seen.insert(org_id.get()) {
        tenant_events.push((
          org_id.get(),
          CdcEvent {
            commit_ts: anydb_cdc::tso_to_hlc(change.commit_ts),
            seq: u32::try_from(seq).unwrap_or(u32::MAX),
            txn_source: 0,
            op: match change.op() {
              ChangeOp::Put => CdcOp::Put,
              ChangeOp::Delete => CdcOp::Delete,
            },
            key: change.key.clone(),
            val: None,
          },
        ));
      }
    } else if table_id == sys_table_id::PRINCIPAL
      && let Some(raw) = change.value()
    {
      match decode_principal_row(raw, &mut scratch) {
        Ok(row) => {
          engine.set_account_frozen_cached(org_id, &row.name, row.frozen || row.disabled);
        }
        Err(err) => {
          log::warn!(
            "anydb: unreadable principal CDC row in org {}, fencing fail-closed: {err}",
            org_id.get()
          );
          if let Some((rev_org, user_id)) =
            RuntimeInvalidation::parse_principal_row_key(change.key.as_slice())
          {
            engine.revoke_user_sessions(rev_org, user_id);
          }
          engine.apply_invalidation(RuntimeInvalidation::from_key(
            InvalidationKey::Org { org_id },
            change.commit_ts,
          ));
        }
      }
    }
  }
  if !tenant_events.is_empty() {
    tenant_cdc.enqueue(engine, tenant_max_ts, tenant_events)?;
  }
  Ok(())
}

/// Bounded cooperative yields one infra tick spends draining a ready feed.
const CDC_READY_YIELD_CNT: u32 = 64;

/// Polls the feed without a fixed timer, yielding while a ready batch settles.
pub(super) async fn next_ready<S: CdcFeedSpi>(
  feed: &mut CatalogFeed<S>,
) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
  for _ in 0..CDC_READY_YIELD_CNT {
    // `select` is left-biased, so check the feed before yielding.
    match select(feed.next(), yield_now()).await {
      Either::Left(batch) => return batch,
      Either::Right(()) => {}
    }
  }
  Ok(None)
}
