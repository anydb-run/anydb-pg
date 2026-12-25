//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body, batch projection and invalidation coalescing live in the
//! protocol-neutral [`anydb_runtime`] module. This file only binds the feed to
//! the mock cluster or the core's real TiKV client and restarts it after a
//! terminal poll failure.

use core::{cell::RefCell, future::Future, pin::Pin, result::Result as CoreResult};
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
use hio_sync::Notify;
use ihash::HashMap;

use super::AnyDbInstance;
use crate::{
  Error, Result,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed, sys_meta_cfg},
  engine::{EngineCtx, RuntimeInvalidation},
};

/// Poll each physical keyspace once, with independent replay checkpoints.
pub(super) struct CatalogFeed<S: CdcFeedSpi> {
  pg: RuntimeCdcFeed<S>,
  sys: Option<RuntimeCdcFeed<S>>,
  pg_ts: Tso,
  sys_ts: Tso,
  sys_first: bool,
  wake: Rc<Notify>,
  plane_addr: usize,
}

impl<S: CdcFeedSpi> CatalogFeed<S> {
  pub(super) fn checkpoint(&self) -> u64 {
    if self.sys.is_some() {
      self.pg_ts.min(self.sys_ts).get()
    } else {
      self.pg_ts.get()
    }
  }

  pub(super) async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if let Some(gap_ts) = take_tenant_cdc_gap(self.plane_addr) {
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
      match select(left.0.next(), right.0.next()).await {
        Either::Left(batch) => {
          let batch = batch?;
          *left.1 = batch
            .as_ref()
            .map_or(*left.1, |b| (*left.1).max(b.resolved_ts));
          if batch.as_ref().is_some_and(CdcChangeBatch::is_empty) {
            for _ in 0..8 {
              match select(right.0.next(), yield_now()).await {
                Either::Left(other) => {
                  let other = other?;
                  *right.1 = other
                    .as_ref()
                    .map_or(*right.1, |b| (*right.1).max(b.resolved_ts));
                  if other.is_some() {
                    return Ok(other);
                  }
                  break;
                }
                Either::Right(()) => {}
              }
            }
          }
          Ok(batch)
        }
        Either::Right(batch) => {
          let batch = batch?;
          *right.1 = batch
            .as_ref()
            .map_or(*right.1, |b| (*right.1).max(b.resolved_ts));
          if batch.as_ref().is_some_and(CdcChangeBatch::is_empty) {
            for _ in 0..8 {
              match select(left.0.next(), yield_now()).await {
                Either::Left(other) => {
                  let other = other?;
                  *left.1 = other
                    .as_ref()
                    .map_or(*left.1, |b| (*left.1).max(b.resolved_ts));
                  if other.is_some() {
                    return Ok(other);
                  }
                  break;
                }
                Either::Right(()) => {}
              }
            }
          }
          Ok(batch)
        }
      }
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
  }

  pub(super) fn open<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pg_ts: Tso,
    sys_ts: Tso,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    Self::open_with_wake(engine, pg_ts, sys_ts, Rc::new(Notify::new()))
  }

  fn open_with_wake<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pg_ts: Tso,
    sys_ts: Tso,
    wake: Rc<Notify>,
  ) -> Result<Self>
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
      Rc::clone(&wake),
    )?;
    let client = &engine.store.sys_backend;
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
        client,
        &engine.store.sys_keyspace,
        cfg,
        Rc::clone(&wake),
      )?)
    };
    Ok(Self {
      pg,
      sys,
      pg_ts,
      sys_ts,
      sys_first: false,
      wake,
      plane_addr: Rc::as_ptr(engine.tenant_plane()) as usize,
    })
  }

  pub(super) fn restart<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &EngineCtx<B>,
  ) -> Result<()>
  where
    S: CdcOpen<B>,
  {
    *self = Self::open_with_wake(engine, self.pg_ts, self.sys_ts, Rc::clone(&self.wake))?;
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> AnyDbInstance<B, S> {
  /// Readiness notification fired when the instance has a CDC batch to drain.
  #[must_use]
  pub fn infra_wake(&self) -> Rc<Notify> {
    self.cdc.ready_wake()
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
    match self.cdc.restart(&self.engine) {
      Ok(()) => {}
      Err(rebuild) => {
        // The checkpoint restart failed as well: report the rebuild failure so
        // the Infra loop stops instead of continuing without a feed.
        log::error!("anydb: catalog CDC feed rebuild failed: {rebuild}");
        return rebuild;
      }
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

/// Publishes one invalidation onto the worker mesh.
///
/// A publish or wake failure means a worker core can keep serving a stale
/// descriptor, so the Infra core stops instead of swallowing it.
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

/// Drains every locally submitted invalidation into the engine and the watcher.
///
/// A local DDL wakes the Infra core through `source`, so draining it before
/// every wait publishes the change to the workers without the periodic RPC
/// delay.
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
      let guard_mask = match change.value() {
        None => Some(0),
        Some(raw) => decode_table_lock_guard_mask(raw),
      };
      let key = InvalidationKey::TableLock {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        table_id,
        guard_mask,
      };
      if let Some((seen, ts)) = out_li.iter_mut().find(|(seen, _)| {
        matches!(
          seen,
          InvalidationKey::TableLock {
            org_id: s_org,
            db_id: s_db,
            table_id: s_tbl,
            ..
          } if s_org.get() == org_id && s_db.get() == db_id && *s_tbl == table_id
        )
      }) {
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
        let found = out_li.iter_mut().find(|(seen, _)| {
          matches!(
            seen,
            InvalidationKey::TableLock {
              org_id: s_org,
              db_id: s_db,
              table_id: s_tbl,
              ..
            } if s_org.get() == org_id && s_db.get() == db_id && *s_tbl == table_id
          )
        });
        match found {
          Some((
            InvalidationKey::TableLock {
              guard_mask: Some(_),
              ..
            },
            ts,
          )) if *ts >= change.commit_ts => {}
          Some((seen, ts)) => {
            *seen = InvalidationKey::TableLock {
              org_id: OrgId::new(org_id),
              db_id: DatabaseId::new(db_id),
              table_id,
              guard_mask: None,
            };
            *ts = (*ts).max(change.commit_ts);
          }
          None => out_li.push((
            InvalidationKey::TableLock {
              org_id: OrgId::new(org_id),
              db_id: DatabaseId::new(db_id),
              table_id,
              guard_mask: None,
            },
            change.commit_ts,
          )),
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
pub(crate) fn apply_node_lease_change_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  change_li: &[CdcChange],
) {
  apply_admin_change_li(engine, change_li);
  let Ok(executor) = engine.ddl_executor() else {
    return;
  };
  for change in change_li {
    if let Err(err) = executor.apply_node_lease_change(change) {
      log::warn!("anydb: node lease event apply failed: {err}");
    }
  }
}

const TENANT_CDC_QUEUE_CAP: usize = 64;

type TenantCdcRunner =
  Box<dyn FnOnce(Vec<CdcEvent>) -> Pin<Box<dyn Future<Output = CoreResult<(), String>>>>>;

struct TenantCdcTask {
  plane_addr: usize,
  max_ts: Tso,
  events: Vec<CdcEvent>,
  run: TenantCdcRunner,
}

#[derive(Default)]
struct TenantCdcDispatch {
  worker_alive: Weak<()>,
  wake: Option<Rc<Notify>>,
  pending: VecDeque<TenantCdcTask>,
  pending_gaps: HashMap<usize, Tso>,
}

thread_local! {
  static TENANT_CDC_DISPATCH: RefCell<TenantCdcDispatch> =
    RefCell::new(TenantCdcDispatch::default());
}

fn take_tenant_cdc_gap(plane_addr: usize) -> Option<Tso> {
  TENANT_CDC_DISPATCH.with(|cell| cell.borrow_mut().pending_gaps.remove(&plane_addr))
}

fn record_tenant_cdc_gap(plane_addr: usize, gap_ts: Tso) {
  TENANT_CDC_DISPATCH.with(|cell| {
    let mut st = cell.borrow_mut();
    if st.pending_gaps.len() >= TENANT_CDC_QUEUE_CAP && !st.pending_gaps.contains_key(&plane_addr) {
      st.pending_gaps.clear();
    }
    let entry = st.pending_gaps.entry(plane_addr).or_insert(gap_ts);
    *entry = (*entry).max(gap_ts);
  });
}

async fn run_tenant_cdc_worker(_token: Rc<()>, wake: Rc<Notify>) {
  loop {
    let next = TENANT_CDC_DISPATCH.with(|cell| cell.borrow_mut().pending.pop_front());
    let Some(task) = next else {
      wake.notified().await;
      continue;
    };
    let TenantCdcTask {
      plane_addr,
      max_ts,
      events,
      run,
    } = task;
    if let Err(err) = (run)(events).await {
      log::error!(
        "anydb: ordered tenant CDC apply failed at ts {}: {err}",
        max_ts.get()
      );
      record_tenant_cdc_gap(plane_addr, max_ts);
    }
  }
}

fn enqueue_tenant_cdc<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  plane_addr: usize,
  max_ts: Tso,
  events: Vec<CdcEvent>,
) -> CoreResult<(), Tso> {
  TENANT_CDC_DISPATCH.with(|cell| {
    let mut st = cell.borrow_mut();
    if st.worker_alive.upgrade().is_none() {
      st.pending.clear();
      let wake = Rc::new(Notify::new());
      let token = Rc::new(());
      st.worker_alive = Rc::downgrade(&token);
      st.wake = Some(Rc::clone(&wake));
      if try_spawn_local(run_tenant_cdc_worker(token, Rc::clone(&wake))).is_err() {
        st.worker_alive = Weak::new();
        st.wake = None;
        return Err(max_ts);
      }
    }

    if let Some(existing) = st
      .pending
      .iter_mut()
      .find(|task| task.plane_addr == plane_addr)
    {
      existing.max_ts = existing.max_ts.max(max_ts);
      for ev in events {
        if !existing.events.iter().any(|seen| seen.key == ev.key) {
          existing.events.push(ev);
        }
      }
      if let Some(wake) = &st.wake {
        wake.notify_one();
      }
      return Ok(());
    }

    if st.pending.len() >= TENANT_CDC_QUEUE_CAP {
      log::error!(
        "anydb: tenant CDC FIFO queue saturated at {} tasks, fencing ts {}",
        st.pending.len(),
        max_ts.get()
      );
      return Err(max_ts);
    }

    let plane = Rc::clone(engine.tenant_plane());
    st.pending.push_back(TenantCdcTask {
      plane_addr,
      max_ts,
      events,
      run: Box::new(move |ev_li| {
        Box::pin(async move {
          plane
            .apply_cdc(&ev_li)
            .await
            .map(|_| ())
            .map_err(|err| err.to_string())
        })
      }),
    });
    if let Some(wake) = &st.wake {
      wake.notify_one();
    }
    Ok(())
  })
}

/// Applies committed control-plane principal & tenant CDC rows onto this core's caches.
pub(crate) fn apply_admin_change_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  change_li: &[CdcChange],
) {
  let plane_addr = Rc::as_ptr(engine.tenant_plane()) as usize;
  if let Some(gap_ts) = take_tenant_cdc_gap(plane_addr) {
    engine.begin_cdc_gap(gap_ts);
    engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, gap_ts));
  }

  let mut tenant_events: Vec<CdcEvent> = Vec::new();
  let mut tenant_max_ts = Tso::ZERO;
  for (seq, change) in change_li.iter().enumerate() {
    let Some((org_id, table_id, _handle)) =
      RuntimeInvalidation::parse_colocated_row_key(change.key.as_slice())
    else {
      continue;
    };
    if table_id == sys_table_id::TENANT {
      tenant_max_ts = tenant_max_ts.max(change.commit_ts);
      tenant_events.push(CdcEvent {
        commit_ts: anydb_cdc::tso_to_hlc(change.commit_ts),
        seq: seq as u32,
        txn_source: 0,
        op: match change.op() {
          ChangeOp::Put => CdcOp::Put,
          ChangeOp::Delete => CdcOp::Delete,
        },
        key: change.key.clone(),
        val: change.value().map(<[u8]>::to_vec),
      });
    } else if table_id == sys_table_id::PRINCIPAL
      && let Some(raw) = change.value()
    {
      let mut scratch = RowScratch::new();
      match SpiRowCodec.decode_row(PrincipalRow::SCHEMA.col_li, raw, &[], &mut scratch) {
        Ok(decoded) => match PrincipalRow::decode(&decoded) {
          Ok(row) => {
            engine.set_account_frozen_cached(org_id, &row.name, row.frozen || row.disabled);
          }
          Err(err) => {
            log::warn!(
              "anydb: corrupt principal CDC payload in org {}, fencing fail-closed: {err}",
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
        },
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
  if !tenant_events.is_empty()
    && let Err(gap_ts) = enqueue_tenant_cdc(engine, plane_addr, tenant_max_ts, tenant_events)
  {
    engine.begin_cdc_gap(gap_ts);
    engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, gap_ts));
  }
}

/// Bounded cooperative yields one infra tick spends draining a ready feed.
const CDC_READY_YIELD_CNT: u32 = 64;

/// Polls the feed without a fixed timer, yielding while a ready batch settles.
pub(super) async fn next_ready<S: CdcFeedSpi>(
  feed: &mut CatalogFeed<S>,
) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
  let mut yields = 0_u32;
  loop {
    // `select` is left-biased, so the feed must be the left future: a ready
    // batch is observed before the yield future can satisfy the select.
    match select(feed.next(), yield_now()).await {
      Either::Left(batch) => return batch,
      Either::Right(()) => {
        yields = yields.saturating_add(1);
        if yields >= CDC_READY_YIELD_CNT {
          return Ok(None);
        }
      }
    }
  }
}
