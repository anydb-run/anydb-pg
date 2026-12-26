//! Invalidation publication and worker ring draining.

use anydb_base::{DatabaseId, OrgId};

use super::*;

/// Upper bound of deferred invalidations one slow worker ring may hold.
const WATCH_DIRTY_CAP: usize = 256;

/// Stable identity of one deferred invalidation for deduplication.
fn watch_dirty_identity(key: InvalidationKey) -> InvalidationKey {
  match key {
    InvalidationKey::AutoId {
      org_id,
      db_id,
      kind,
      object_id,
      sub_id,
      ..
    } => InvalidationKey::AutoId {
      org_id,
      db_id,
      kind,
      object_id,
      sub_id,
      watermark: None,
    },
    InvalidationKey::TableLock {
      org_id,
      db_id,
      table_id,
      ..
    } => InvalidationKey::TableLock {
      org_id,
      db_id,
      table_id,
      guard_mask: None,
    },
    other => other,
  }
}

fn watch_db_bucket(key: InvalidationKey) -> Option<(OrgId, DatabaseId)> {
  match key {
    InvalidationKey::Table { org_id, db_id, .. }
    | InvalidationKey::Database { org_id, db_id }
    | InvalidationKey::DatabaseDropped { org_id, db_id }
    | InvalidationKey::Schema { org_id, db_id, .. }
    | InvalidationKey::AutoId { org_id, db_id, .. }
    | InvalidationKey::Partition { org_id, db_id, .. }
    | InvalidationKey::Stats { org_id, db_id, .. }
    | InvalidationKey::TableLock { org_id, db_id, .. } => Some((org_id, db_id)),
    _ => None,
  }
}

fn watch_org_id(key: InvalidationKey) -> Option<OrgId> {
  match key {
    InvalidationKey::Table { org_id, .. }
    | InvalidationKey::Database { org_id, .. }
    | InvalidationKey::DatabaseDropped { org_id, .. }
    | InvalidationKey::Schema { org_id, .. }
    | InvalidationKey::Org { org_id }
    | InvalidationKey::OrgRevoked { org_id, .. }
    | InvalidationKey::AutoId { org_id, .. }
    | InvalidationKey::Partition { org_id, .. }
    | InvalidationKey::Stats { org_id, .. }
    | InvalidationKey::TableLock { org_id, .. } => Some(org_id),
    _ => None,
  }
}

/// Folds one deferred invalidation into a bounded per-database dirty mark.
fn merge_watch_dirty(
  dirty: &mut VecDeque<(InvalidationKey, Tso)>,
  key: InvalidationKey,
  commit_ts: Tso,
) {
  if let Some((org_id, db_id)) = watch_db_bucket(key)
    && !matches!(
      key,
      InvalidationKey::AutoId { .. } | InvalidationKey::TableLock { .. }
    )
  {
    let mut dropped = matches!(key, InvalidationKey::DatabaseDropped { .. });
    let mut merged_ts = commit_ts;
    let mut found = false;
    dirty.retain(|(pending, pending_ts)| {
      if watch_db_bucket(*pending) == Some((org_id, db_id))
        && !matches!(
          pending,
          InvalidationKey::AutoId { .. }
            | InvalidationKey::TableLock { .. }
            | InvalidationKey::OrgRevoked { .. }
        )
      {
        found = true;
        merged_ts = merged_ts.max(*pending_ts);
        dropped |= matches!(pending, InvalidationKey::DatabaseDropped { .. });
        return false;
      }
      true
    });
    let fence = if dropped {
      InvalidationKey::DatabaseDropped { org_id, db_id }
    } else {
      InvalidationKey::Database { org_id, db_id }
    };
    if found || dirty.len() < WATCH_DIRTY_CAP {
      dirty.push_back((fence, merged_ts));
      return;
    }
    if fold_watch_org_bucket(dirty, key, commit_ts) {
      return;
    }
    push_bounded_all(dirty, commit_ts);
    return;
  }
  let identity = watch_dirty_identity(key);
  if let Some((pending, pending_ts)) = dirty
    .iter_mut()
    .find(|(pending, _)| watch_dirty_identity(*pending) == identity)
  {
    if matches!(
      key,
      InvalidationKey::AutoId {
        watermark: Some(_),
        ..
      }
    ) {
      *pending = key;
    } else if let InvalidationKey::TableLock {
      org_id,
      db_id,
      table_id,
      ..
    } = key
    {
      *pending = InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: None,
      };
    }
    *pending_ts = (*pending_ts).max(commit_ts);
    return;
  }
  if let Some(org_id) = watch_org_id(key)
    && !matches!(key, InvalidationKey::OrgRevoked { .. })
  {
    let mut merged_ts = commit_ts;
    let found = {
      let mut found = false;
      dirty.retain(|(pending, pending_ts)| {
        if watch_org_id(*pending) == Some(org_id)
          && !matches!(pending, InvalidationKey::OrgRevoked { .. })
        {
          found = true;
          merged_ts = merged_ts.max(*pending_ts);
          return false;
        }
        true
      });
      found
    };
    if found || dirty.len() < WATCH_DIRTY_CAP {
      dirty.push_back((InvalidationKey::Org { org_id }, merged_ts));
      return;
    }
    push_bounded_all(dirty, commit_ts);
    return;
  }
  if dirty.len() < WATCH_DIRTY_CAP || matches!(key, InvalidationKey::OrgRevoked { .. }) {
    dirty.push_back((key, commit_ts));
    return;
  }
  push_bounded_all(dirty, commit_ts);
}

/// Replaces every deferred tenant key of one org with an org-level fence.
fn fold_watch_org_bucket(
  dirty: &mut VecDeque<(InvalidationKey, Tso)>,
  key: InvalidationKey,
  commit_ts: Tso,
) -> bool {
  let Some(org_id) = watch_org_id(key) else {
    return false;
  };
  let mut merged_ts = commit_ts;
  let found = {
    let mut found = false;
    dirty.retain(|(pending, pending_ts)| {
      if watch_org_id(*pending) == Some(org_id)
        && !matches!(pending, InvalidationKey::OrgRevoked { .. })
      {
        found = true;
        merged_ts = merged_ts.max(*pending_ts);
        return false;
      }
      true
    });
    found
  };
  if !found && dirty.len() >= WATCH_DIRTY_CAP {
    return false;
  }
  dirty.push_back((InvalidationKey::Org { org_id }, merged_ts));
  true
}

fn push_bounded_all(dirty: &mut VecDeque<(InvalidationKey, Tso)>, commit_ts: Tso) {
  let mut merged_ts = commit_ts;
  dirty.retain(|(pending, pending_ts)| {
    if matches!(
      pending,
      InvalidationKey::OrgRevoked { .. }
        | InvalidationKey::OrgName { .. }
        | InvalidationKey::Advisory
        | InvalidationKey::NodeLease
    ) {
      return true;
    }
    merged_ts = merged_ts.max(*pending_ts);
    false
  });
  if dirty.len() < WATCH_DIRTY_CAP {
    dirty.push_back((InvalidationKey::All, merged_ts));
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi> AnyDbInstance<B, S> {
  /// Broadcasts one catalog invalidation from the Infra core to every worker.
  pub fn broadcast_invalidation(&mut self, msg: CatalogInvalidation) -> usize {
    let invalidation = RuntimeInvalidation::from(msg);
    self.publish_key(invalidation.key, invalidation.commit_ts)
  }

  /// Publishes one compact invalidation to every worker core.
  ///
  /// A full worker ring keeps revocations and merges cache notices into one
  /// `All` mark instead of dropping the
  /// event; the mark is flushed before the next publication or Infra tick, so
  /// the slow core observes the full invalidation as soon as it recovers.
  pub(super) fn publish_key(&mut self, key: InvalidationKey, commit_ts: Tso) -> usize {
    // Non-PG engine revocations carry only org-cache invalidation semantics in
    // PostgreSQL; folding them to `Org` avoids spurious ring backpressure blocks.
    let key = match key {
      InvalidationKey::OrgRevoked { org_id, engine } if engine != EngineId::PG => {
        InvalidationKey::Org { org_id }
      }
      other => other,
    };
    let mut queued = self.flush_dirty();
    let event = WatchEvent {
      payload: WatchPayload::Invalidation(key),
      resolved_ts: commit_ts,
      kind: WatchKind::SysMeta,
    };
    for core in 1..self.watch.core_cnt() {
      // SAFETY: the Infra core owns the producer endpoint from core 0 to
      // every worker core, and no other endpoint pushes on those pairs.
      match unsafe { self.watch.try_push(0, core, event.clone()) } {
        Ok(()) => queued = queued.saturating_add(1),
        Err((_, MeshError::QueueFull { .. })) => {
          merge_watch_dirty(&mut self.watch_dirty_li[core], key, commit_ts);
        }
        Err((..)) => {}
      }
    }
    self.invalidation_cnt = self
      .invalidation_cnt
      .saturating_add(u64::try_from(queued).unwrap_or(u64::MAX));
    queued
  }

  /// Retry deferred work in publication order.
  fn flush_dirty(&mut self) -> usize {
    let mut queued = 0_usize;
    for (core, dirty) in self.watch_dirty_li.iter_mut().enumerate().skip(1) {
      while let Some(&(key, resolved_ts)) = dirty.front() {
        let event = WatchEvent {
          payload: WatchPayload::Invalidation(key),
          resolved_ts,
          kind: WatchKind::SysMeta,
        };
        // SAFETY: only Infra owns the producer endpoint of this pair.
        match unsafe { self.watch.try_push(0, core, event) } {
          Ok(()) => {
            dirty.pop_front();
            queued = queued.saturating_add(1);
          }
          Err((_, MeshError::QueueFull { .. })) => break,
          Err((..)) => dirty.clear(),
        }
      }
    }
    queued
  }

  /// Pumps every merged dirty mark of a worker ring that recovered.
  pub(super) fn pump_watch(&mut self) -> usize {
    self.flush_dirty()
  }

  /// Number of invalidation messages the Infra core published.
  #[inline]
  pub const fn invalidation_cnt(&self) -> u64 {
    self.invalidation_cnt
  }

  /// Drains the invalidation keys parked for one SQL worker.
  pub fn drain_invalidation(&self, core: usize) -> Vec<InvalidationKey> {
    self
      .drain_watch(core)
      .into_iter()
      .filter_map(|event| event.invalidation())
      .collect()
  }

  /// Drains every watch event parked for one SQL worker.
  pub fn drain_watch(&self, core: usize) -> Vec<WatchEvent> {
    let mut out_li = Vec::new();
    // SAFETY: the SQL worker that owns the consumer endpoint for `core` is
    // the only caller draining that ring.
    if let Err(err) = unsafe { self.watch.drain_to(core, &mut out_li, usize::MAX) } {
      log::warn!("anydb: invalidation drain for core {core} failed: {err}");
    }
    out_li
  }
}
