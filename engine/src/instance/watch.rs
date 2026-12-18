//! Invalidation publication and worker ring draining.

use super::*;

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> AnyDbInstance<B, S, G> {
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
          let dirty = &mut self.watch_dirty_li[core];
          if matches!(key, InvalidationKey::OrgRevoked { .. }) {
            // The feed already coalesced this batch by organization.
            dirty.push_back((key, commit_ts));
          } else if let Some((InvalidationKey::All, ts)) = dirty.back_mut() {
            *ts = (*ts).max(commit_ts);
          } else {
            dirty.push_back((InvalidationKey::All, commit_ts));
          }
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
