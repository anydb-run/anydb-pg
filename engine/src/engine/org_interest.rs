//! Per-core organization cache interest registration for precise invalidation routing.
//!
//! A worker must register interest before it takes the first catalog snapshot
//! timestamp for an organization. The Infra core only acknowledges after its
//! routing bitmap includes this core, so any committed metadata change at or
//! after the snapshot timestamp is delivered here. Interest is cleared only
//! after every resident cache entry and active session of that organization
//! has been removed and no cold load remains in flight.

use anydb_base::{OrgId, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_org::OrgInvalidation;
use hio_chan::{TrySendErr, oneshot};
use ihash::{HashMap, HashSet};

use super::*;
use crate::instance::topology::{CoreReport, CoreReportTx};

/// Per-core interest tracking and optional Infra report sender.
#[derive(Default)]
pub(crate) struct OrgInterestState {
  reporter: Option<OrgInterestReporter>,
  /// Organizations for which this core claims invalidation interest.
  claimed: HashSet<OrgId>,
  /// Organizations whose active interest bit has been acknowledged by Infra.
  confirmed: HashSet<OrgId>,
  /// In-flight cold-load counters preventing premature interest release.
  loading: HashMap<OrgId, usize>,
  /// Deduplicated organizations awaiting non-blocking sync of their current desired state.
  dirty_set: HashSet<OrgId>,
}

impl OrgInterestState {
  /// Authoritative desired interest bit sent to the Infra routing bitmap.
  #[inline]
  fn desired_interest(&self, org_id: OrgId) -> bool {
    self.claimed.contains(&org_id) || self.loading.get(&org_id).copied().unwrap_or(0) > 0
  }
}

#[derive(Clone)]
struct OrgInterestReporter {
  core_idx: usize,
  tx: CoreReportTx,
}

/// Decrements the in-flight cold-load counter on every exit path.
pub(crate) struct OrgInterestLoadGuard<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  org_id: OrgId,
}

impl<B: KvStore + Clone + 'static> Drop for OrgInterestLoadGuard<'_, B> {
  fn drop(&mut self) {
    self.engine.finish_org_load(self.org_id);
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Installs the worker-to-Infra report sender used for interest registration.
  pub(crate) fn set_org_interest_tx(&self, core_idx: usize, tx: CoreReportTx) {
    self.inval.org_interest.borrow_mut().reporter = Some(OrgInterestReporter { core_idx, tx });
  }

  /// Registers one cold-load attempt and waits until the Infra core confirms it.
  pub(crate) async fn begin_org_load(&self, org_id: OrgId) -> Result<OrgInterestLoadGuard<'_, B>> {
    let (guard, _) = self.begin_org_load_cold(org_id).await?;
    Ok(guard)
  }

  /// Registers one cold-load attempt and reports whether interest transitioned from inactive.
  pub(crate) async fn begin_org_load_cold(
    &self,
    org_id: OrgId,
  ) -> Result<(OrgInterestLoadGuard<'_, B>, bool)> {
    {
      let mut state = self.inval.org_interest.borrow_mut();
      let count = state.loading.entry(org_id).or_insert(0);
      *count = count.saturating_add(1);
    }
    // Construct the guard before any await so cancellation always decrements `loading`.
    let guard = OrgInterestLoadGuard {
      engine: self,
      org_id,
    };
    let newly_activated = self.ensure_org_interest_active(org_id).await?;
    Ok((guard, newly_activated))
  }

  /// Sends a registration if this core does not yet hold confirmed interest for `org_id`.
  async fn ensure_org_interest_active(&self, org_id: OrgId) -> Result<bool> {
    let reporter = {
      let mut state = self.inval.org_interest.borrow_mut();
      if state.confirmed.contains(&org_id) && !state.dirty_set.contains(&org_id) {
        return Ok(false);
      }
      state.dirty_set.remove(&org_id);
      state.claimed.insert(org_id);
      state.reporter.clone()
    };
    self.flush_org_interest_dirty();
    let Some(reporter) = reporter else {
      self
        .inval
        .org_interest
        .borrow_mut()
        .confirmed
        .insert(org_id);
      return Ok(true);
    };
    reporter
      .tx
      .send(CoreReport::OrgCacheInterest {
        core_idx: reporter.core_idx,
        org_id,
        active: true,
      })
      .await
      .map_err(|_| Error::runtime("org cache interest report channel closed"))?;
    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    reporter
      .tx
      .send(CoreReport::OrgCacheInterestSync { ack_tx })
      .await
      .map_err(|_| Error::runtime("org cache interest sync channel closed"))?;
    ack_rx
      .await
      .map_err(|_| Error::runtime("org cache interest acknowledgement closed"))?;
    let mut state = self.inval.org_interest.borrow_mut();
    if state.claimed.contains(&org_id) {
      state.confirmed.insert(org_id);
    }
    Ok(true)
  }

  /// Decrements one in-flight cold-load count and releases unused interest.
  fn finish_org_load(&self, org_id: OrgId) {
    self.decrement_org_load(org_id);
    self.maybe_release_org_interest(org_id);
  }

  fn decrement_org_load(&self, org_id: OrgId) {
    let mut state = self.inval.org_interest.borrow_mut();
    let remove = if let Some(count) = state.loading.get_mut(&org_id) {
      *count = count.saturating_sub(1);
      *count == 0
    } else {
      false
    };
    if remove {
      state.loading.remove(&org_id);
    }
  }

  /// Drops the interest bit when no resident cache, session, or in-flight load remains.
  pub(crate) fn maybe_release_org_interest(&self, org_id: OrgId) {
    {
      let state = self.inval.org_interest.borrow();
      if state.loading.get(&org_id).copied().unwrap_or(0) > 0 || !state.claimed.contains(&org_id) {
        return;
      }
    }
    if self.org_has_resident_cache(org_id) {
      return;
    }
    // Purge every per-core cache of this org before clearing interest so no
    // unsubscribed stale entry can survive a release.
    self.purge_org_caches(org_id);
    {
      let mut state = self.inval.org_interest.borrow_mut();
      if state.loading.get(&org_id).copied().unwrap_or(0) > 0 || !state.claimed.remove(&org_id) {
        return;
      }
      state.confirmed.remove(&org_id);
      state.dirty_set.insert(org_id);
    }
    self.flush_org_interest_dirty();
  }

  /// Removes every per-core cached state entry owned by `org_id`.
  fn purge_org_caches(&self, org_id: OrgId) {
    self.catalog.dir.borrow_mut().evict_org(org_id);
    self.inval.org_cache.borrow_mut().evict_org_all(org_id);
    self.clear_role_snapshot_cache_org(org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(org_id, Tso::ZERO));
    self
      .catalog
      .kv
      .cache()
      .apply_invalidation(CatalogInvalidation::org(org_id.get()));
    self.catalog.acl.borrow_mut().clear_org(org_id);
    self.catalog.auto_id.0.invalidate_org(org_id.get());
    let _ = self.catalog.sys_id.invalidate_org(org_id.get());
    self.catalog.stats_cache.evict_org(org_id);
    self.catalog.catalog_snap_cache.evict_org(org_id);
    self.catalog.kv.invalidate_table_lock_org(org_id.get());
  }

  fn org_has_resident_cache(&self, org_id: OrgId) -> bool {
    if self.inval.idle_db.borrow().has_pinned_org(org_id) {
      return true;
    }
    if self.catalog.dir.borrow().has_org_resident(org_id) {
      return true;
    }
    self
      .inval
      .db_state
      .borrow()
      .iter()
      .any(|((org, _), state)| {
        *org == org_id
          && (state.loaded
            || state.exist_ts > Tso::ZERO
            || state.needs_full
            || !state.pending_table.is_empty()
            || !state.pending_schema.is_empty())
      })
  }

  /// Flushes pending interest updates using the current authoritative desired state.
  pub(crate) fn flush_org_interest_dirty(&self) {
    let mut state = self.inval.org_interest.borrow_mut();
    let Some(reporter) = state.reporter.clone() else {
      state.dirty_set.clear();
      return;
    };
    let org_li: Vec<OrgId> = state.dirty_set.iter().copied().collect();
    for org_id in org_li {
      let desired = state.desired_interest(org_id);
      match reporter.tx.try_send(CoreReport::OrgCacheInterest {
        core_idx: reporter.core_idx,
        org_id,
        active: desired,
      }) {
        Ok(()) => {
          state.dirty_set.remove(&org_id);
        }
        Err(TrySendErr::Full(_)) => break,
        Err(TrySendErr::Closed(_)) => {
          state.dirty_set.clear();
          break;
        }
      }
    }
  }
}
