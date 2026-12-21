//! Per-core organization cache interest registration for precise invalidation routing.
//!
//! A worker must register interest before it takes the first catalog snapshot
//! timestamp for an organization. The Infra core only acknowledges after its
//! routing bitmap includes this core, so any committed metadata change at or
//! after the snapshot timestamp is delivered here. Interest is cleared once the
//! last resident database or org-list cache entry of that organization is gone
//! and no cold load remains in flight.

use std::collections::VecDeque;

use anydb_base::OrgId;
use hio::chan::{TrySendErr, oneshot};
use ihash::{HashMap, HashSet};

use super::*;
use crate::instance::topology::{CoreReport, CoreReportTx};

/// Per-core interest tracking and optional Infra report sender.
pub(crate) struct OrgInterestState {
  reporter: Option<OrgInterestReporter>,
  active: HashSet<OrgId>,
  loading: HashMap<OrgId, usize>,
  pending_li: VecDeque<(OrgId, bool)>,
}

impl Default for OrgInterestState {
  fn default() -> Self {
    Self {
      reporter: None,
      active: HashSet::default(),
      loading: HashMap::default(),
      pending_li: VecDeque::new(),
    }
  }
}

#[derive(Clone)]
struct OrgInterestReporter {
  core_idx: usize,
  tx: CoreReportTx,
}

/// Decrements the in-flight cold-load counter on every exit path.
pub(crate) struct OrgInterestLoadGuard<'a, B: KvClient> {
  engine: &'a EngineCtx<B>,
  org_id: OrgId,
}

impl<B: KvClient> Drop for OrgInterestLoadGuard<'_, B> {
  fn drop(&mut self) {
    self.engine.finish_org_load(self.org_id);
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Installs the worker-to-Infra report sender used for interest registration.
  pub(crate) fn set_org_interest_tx(&self, core_idx: usize, tx: CoreReportTx) {
    self.inval.org_interest.borrow_mut().reporter = Some(OrgInterestReporter { core_idx, tx });
  }

  /// Registers one cold-load attempt and waits until the Infra core confirms it.
  pub(crate) async fn begin_org_load(&self, org_id: OrgId) -> Result<OrgInterestLoadGuard<'_, B>> {
    {
      let mut state = self.inval.org_interest.borrow_mut();
      let count = state.loading.entry(org_id).or_insert(0);
      *count = count.saturating_add(1);
    }
    if let Err(err) = self.ensure_org_interest_active(org_id).await {
      self.decrement_org_load(org_id);
      return Err(err);
    }
    Ok(OrgInterestLoadGuard {
      engine: self,
      org_id,
    })
  }

  /// Sends a registration if this core does not yet report interest for `org_id`.
  async fn ensure_org_interest_active(&self, org_id: OrgId) -> Result<()> {
    let already = self.inval.org_interest.borrow().active.contains(&org_id);
    if already {
      return Ok(());
    }
    self.flush_org_interest_pending();
    let reporter = self.inval.org_interest.borrow().reporter.clone();
    let Some(reporter) = reporter else {
      self.inval.org_interest.borrow_mut().active.insert(org_id);
      return Ok(());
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
    self.inval.org_interest.borrow_mut().active.insert(org_id);
    Ok(())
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

  /// Drops the interest bit when no resident cache or in-flight load remains.
  pub(crate) fn maybe_release_org_interest(&self, org_id: OrgId) {
    {
      let state = self.inval.org_interest.borrow();
      if state.loading.get(&org_id).copied().unwrap_or(0) > 0 || !state.active.contains(&org_id) {
        return;
      }
    }
    if self.org_has_resident_cache(org_id) {
      return;
    }
    let removed = self.inval.org_interest.borrow_mut().active.remove(&org_id);
    if !removed {
      return;
    }
    self.send_org_interest_try(org_id, false);
  }

  fn org_has_resident_cache(&self, org_id: OrgId) -> bool {
    if self.catalog.dir.borrow().org_dbs_loaded(org_id) {
      return true;
    }
    self
      .inval
      .db_state
      .borrow()
      .iter()
      .any(|((org, _), state)| *org == org_id && state.loaded)
  }

  fn send_org_interest_try(&self, org_id: OrgId, active: bool) {
    self.flush_org_interest_pending();
    let reporter = self.inval.org_interest.borrow().reporter.clone();
    let Some(reporter) = reporter else {
      return;
    };
    match reporter.tx.try_send(CoreReport::OrgCacheInterest {
      core_idx: reporter.core_idx,
      org_id,
      active,
    }) {
      Ok(()) | Err(TrySendErr::Closed(_)) => {}
      Err(TrySendErr::Full(_)) => {
        self
          .inval
          .org_interest
          .borrow_mut()
          .pending_li
          .push_back((org_id, active));
      }
    }
  }

  fn flush_org_interest_pending(&self) {
    let mut state = self.inval.org_interest.borrow_mut();
    while let Some(&(org_id, active)) = state.pending_li.front() {
      let Some(reporter) = state.reporter.clone() else {
        state.pending_li.clear();
        break;
      };
      match reporter.tx.try_send(CoreReport::OrgCacheInterest {
        core_idx: reporter.core_idx,
        org_id,
        active,
      }) {
        Ok(()) => {
          let _ = state.pending_li.pop_front();
        }
        Err(TrySendErr::Full(_)) => break,
        Err(TrySendErr::Closed(_)) => {
          let _ = state.pending_li.pop_front();
        }
      }
    }
  }
}
