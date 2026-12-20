//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body, batch projection and invalidation coalescing live in the
//! protocol-neutral [`anydb_runtime`] module. This file only binds the feed to
//! the mock cluster or the core's real TiKV client and restarts it after a
//! terminal poll failure.

use core::result::Result as CoreResult;
use std::rc::Rc;

use anydb_admin_core::{
  SYS_ADMIN_ACCOUNT_FROZEN, SYS_ADMIN_GROUP, SYS_ADMIN_GROUP_ORG, SYS_ADMIN_GROUP_USER,
  SYS_ADMIN_ORG_WEIGHT, TiKvAdminPlane,
  key::{
    parse_frozen_key, parse_group_key, parse_group_org_key, parse_group_user_key,
    parse_org_weight_key,
  },
};
use anydb_base::{KeyspaceSlot, OrgId, Tso, UserId, cpu::GroupCache};
use anydb_catalog::{
  CatalogInvalidation, SYS_AUTOID, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_STATS,
  decode_table_lock_guard_mask, parse_table_lock_guard_key, parse_table_lock_holder_key,
  table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, DEFAULT_PENDING_CAP, InvalidationKey, PipelineCfg, WatchRouter,
};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{ORG_TABLE_END, SYS_ORG};
use anydb_runtime::{
  Error, Result, RuntimeCdcFeed,
  runtime::{CdcFeedSpi, CdcOpen, sys_meta_cfg},
};
use hio::{
  Either,
  chan::{MAsyncRx, mpmc},
  rt::PlatWake,
  select,
  sync::Notify,
  yield_now,
};

use super::AnyDbInstance;
use crate::engine::{EngineCtx, RuntimeInvalidation};

/// Poll each physical keyspace once, with independent replay checkpoints.
pub(super) struct CatalogFeed<S: CdcFeedSpi> {
  pg: RuntimeCdcFeed<S>,
  sys: Option<RuntimeCdcFeed<S>>,
  pg_ts: Tso,
  sys_ts: Tso,
  sys_first: bool,
  wake: Rc<Notify>,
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
    let (batch, ts) = if let Some(sys) = &mut self.sys {
      // A busy data feed must not starve access revocations.
      self.sys_first = !self.sys_first;
      let (left, right) = if self.sys_first {
        ((sys, &mut self.sys_ts), (&mut self.pg, &mut self.pg_ts))
      } else {
        ((&mut self.pg, &mut self.pg_ts), (sys, &mut self.sys_ts))
      };
      match select(left.0.next(), right.0.next()).await {
        Either::Left(batch) => (batch?, left.1),
        Either::Right(batch) => (batch?, right.1),
      }
    } else {
      (self.pg.next().await?, &mut self.pg_ts)
    };
    if let Some(batch) = &batch {
      *ts = (*ts).max(batch.resolved_ts);
    }
    Ok(batch)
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

  pub(super) fn open<B: KvClient>(engine: &EngineCtx<B>, pg_ts: Tso, sys_ts: Tso) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    Self::open_with_wake(engine, pg_ts, sys_ts, Rc::new(Notify::new()))
  }

  fn open_with_wake<B: KvClient>(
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
    let pg = S::open_with_wake(
      &engine.backend,
      &engine.store.keyspace,
      pg_cfg,
      Rc::clone(&wake),
    )?;
    let client = &engine.store.sys_backend;
    let sys = if client.keyspace().id() == engine.store.keyspace.id() {
      None
    } else {
      let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, sys_ts)
        .with_key_range(table_boundary(SYS_ORG), table_boundary(ORG_TABLE_END))
        .with_key_range(
          table_boundary(SYS_AUTOID),
          table_boundary(SYS_AUTOID.saturating_add(1)),
        )
        .with_key_range(
          table_boundary(SYS_ADMIN_GROUP),
          table_boundary(SYS_ADMIN_ACCOUNT_FROZEN.saturating_add(1)),
        )
        .with_key_range(
          table_boundary(SYS_ADMIN_ORG_WEIGHT),
          table_boundary(SYS_ADMIN_ORG_WEIGHT.saturating_add(1)),
        );
      cfg.filter_loop = false;
      cfg.old_value = false;
      Some(S::open_with_wake(
        client,
        client.keyspace(),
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
    })
  }

  pub(super) fn restart<B: KvClient>(&mut self, engine: &EngineCtx<B>) -> Result<()>
  where
    S: CdcOpen<B>,
  {
    *self = Self::open_with_wake(engine, self.pg_ts, self.sys_ts, Rc::clone(&self.wake))?;
    Ok(())
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>, G: GcPd> AnyDbInstance<B, S, G> {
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
pub(crate) fn drain_source_invalidation<B: KvClient>(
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
    anydb_base::DatabaseId::new(u64::from_be_bytes(db_raw)),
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
      let guard_mask = match change.value.as_deref() {
        None => Some(0),
        Some(raw) => decode_table_lock_guard_mask(raw),
      };
      let key = InvalidationKey::TableLock {
        org_id: OrgId::new(org_id),
        db_id: anydb_base::DatabaseId::new(db_id),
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
    if let Some((org_id, db_id, table_id, _, _, _, _)) = parse_table_lock_holder_key(&change.key) {
      // A holder Put without a guard row update in the same transaction
      // conservatively forces TiKV verification so no lock bit can be missed.
      if change.value.is_some() {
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
          Some((InvalidationKey::TableLock { guard_mask: Some(_), .. }, ts))
            if *ts >= change.commit_ts => {}
          Some((seen, ts)) => {
            *seen = InvalidationKey::TableLock {
              org_id: OrgId::new(org_id),
              db_id: anydb_base::DatabaseId::new(db_id),
              table_id,
              guard_mask: None,
            };
            *ts = (*ts).max(change.commit_ts);
          }
          None => out_li.push((
            InvalidationKey::TableLock {
              org_id: OrgId::new(org_id),
              db_id: anydb_base::DatabaseId::new(db_id),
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

/// Feeds committed node-lease and admin control-plane rows (208..=211, 215)
/// to local watchers and policy/frozen caches.
pub(crate) fn apply_node_lease_change_li<B: KvClient>(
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

/// Applies committed frozen-account (211) and CPU policy (208/209/210/215) CDC
/// rows onto this core's caches.
pub(crate) fn apply_admin_change_li<B: KvClient>(engine: &EngineCtx<B>, change_li: &[CdcChange]) {
  for change in change_li {
    let Some(table_id) = table_id_of(&change.key) else {
      continue;
    };
    match table_id {
      SYS_ADMIN_ACCOUNT_FROZEN => {
        if let Some(part) = parse_frozen_key(&change.key) {
          TiKvAdminPlane::<B>::invalidate_frozen_local();
          engine.set_account_frozen_cached(
            OrgId::new(part.org_id),
            part.login,
            change.value.is_some(),
          );
        }
      }
      SYS_ADMIN_GROUP => {
        if let Some(group_id) = parse_group_key(&change.key) {
          TiKvAdminPlane::<B>::invalidate_group_def_local(group_id);
        } else {
          TiKvAdminPlane::<B>::invalidate_group_defs_local();
        }
      }
      SYS_ADMIN_GROUP_ORG => {
        if let Some((org_id, _)) = parse_group_org_key(&change.key) {
          GroupCache::invalidate_org_local(OrgId::new(org_id));
        }
      }
      SYS_ADMIN_GROUP_USER => {
        if let Some((org_id, user_id, _)) = parse_group_user_key(&change.key) {
          GroupCache::invalidate_user_local(OrgId::new(org_id), UserId::new(user_id));
        }
      }
      SYS_ADMIN_ORG_WEIGHT => {
        if let Some(org_id) = parse_org_weight_key(&change.key) {
          GroupCache::invalidate_org_local(OrgId::new(org_id));
        }
      }
      _ => {}
    }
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
