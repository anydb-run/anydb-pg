//! Infra-owned node coordinator, watermark summary and worker report types.

use anydb_base::{OrgId, TimeoutBudget};
use anydb_catalog::NodeLease;
use anydb_runtime::{Error, Result};
use hio_chan::{AsyncRx, AsyncTx, MAsyncTx, TrySendErr, mpsc, oneshot::OneshotTx, spsc};
use ihash::{HashMap, HashMapExt};

/// Lightweight node-wide watermark summary broadcast by the Infra core.
///
/// Tracks the minimum applied control watermark across all active cores and,
/// when exactly one active core holds that minimum, its core index and the
/// second smallest watermark so it can prove its own commit fence in O(1).
/// Also carries the latest committed node lease and its TSO-wall clock offset
/// so SQL worker cores observe Infra heartbeats without issuing extra RPCs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeWatermarkSummary {
  /// Smallest applied control watermark across all active cores.
  pub min1: u64,
  /// `(core_idx, min2)` when a single active core equals `min1`.
  pub sole_min: Option<(usize, u64)>,
  /// Oldest active serializable snapshot timestamp across all cores (`0` = none).
  pub oldest_snapshot_ts: u64,
  /// Authoritative node incarnation generation held by the Infra core.
  pub generation: Option<u64>,
  /// Latest committed node lease and TSO-wall offset published by the Infra core.
  pub lease: Option<(NodeLease, i64)>,
  /// Whether the Infra core currently holds the live keyspace GC lease.
  pub gc_lease_held: bool,
}

impl NodeWatermarkSummary {
  /// Computes the global minimum when `core_idx` may prove `commit_ts`.
  #[inline]
  #[must_use]
  pub const fn min_with_commit(
    self,
    core_idx: usize,
    self_applied: u64,
    commit_ts: Option<u64>,
  ) -> u64 {
    let Some(commit) = commit_ts else {
      return self.min1;
    };
    let raised = if self_applied >= commit {
      self_applied
    } else {
      commit
    };
    match self.sole_min {
      Some((sole_idx, min2)) if sole_idx == core_idx => {
        if min2 <= raised {
          min2
        } else {
          raised
        }
      }
      _ => self.min1,
    }
  }
}

/// Committed lease and summary returned by a `PublishSnapshot` barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotPublishAck {
  pub summary: Option<NodeWatermarkSummary>,
  pub lease: Option<NodeLease>,
  pub generation: u64,
}

/// Worker-to-Infra report carrying watermark, snapshot, lifecycle or generation events.
pub enum CoreReport {
  /// Consumed control-plane watermark update of one core.
  Watermark { core_idx: usize, ts: u64 },
  /// Oldest active serializable snapshot start timestamp of one core (`0` = none).
  SnapshotMin { core_idx: usize, min_ts: u64 },
  /// Synchronous snapshot publication barrier executed by the Infra core.
  PublishSnapshot {
    core_idx: usize,
    min_ts: u64,
    budget: TimeoutBudget,
    ack_tx: OneshotTx<Result<SnapshotPublishAck>>,
  },
  /// Worker core exit notification.
  CoreExit { core_idx: usize },
  /// Reads the authoritative node incarnation generation held by the Infra core.
  GetGeneration { ack_tx: OneshotTx<Option<u64>> },
  /// Reconciles a bumped node incarnation generation with the Infra core.
  SetGeneration {
    generation: u64,
    ack_tx: OneshotTx<u64>,
  },
  /// Registers or clears one worker's cached-org interest.
  OrgCacheInterest {
    core_idx: usize,
    org_id: OrgId,
    active: bool,
  },
  /// Orders an interest registration acknowledgement after earlier reports.
  OrgCacheInterestSync { ack_tx: OneshotTx<()> },
}

/// Worker report sender type.
pub type CoreReportTx = MAsyncTx<mpsc::Ring<CoreReport>>;
/// Infra report receiver type.
pub type CoreReportRx = AsyncRx<mpsc::Ring<CoreReport>>;
/// Infra summary sender type.
pub type SummaryTx = AsyncTx<spsc::Ring<NodeWatermarkSummary>>;
/// Worker summary receiver type.
pub type SummaryRx = AsyncRx<spsc::Ring<NodeWatermarkSummary>>;

/// Per-instance coordinator state owned exclusively by the Infra core.
///
/// Maintains dense per-core watermark, liveness and snapshot tables without
/// locks or global registries.
pub struct NodeCoordinator {
  watermark_li: Vec<u64>,
  last_dispatched_ts: Vec<u64>,
  pending_filtered_ts: Vec<u64>,
  active_li: Vec<bool>,
  snapshot_li: Vec<u64>,
  generation: Option<u64>,
  lease: Option<(NodeLease, i64)>,
  gc_lease_held: bool,
  summary_tx_li: Vec<Option<SummaryTx>>,
  summary_dirty_li: Vec<bool>,
  last_summary: Option<NodeWatermarkSummary>,
  org_interest: HashMap<OrgId, Vec<u64>>,
}

impl NodeCoordinator {
  /// Builds one coordinator for `core_cnt` cores (`0` is Infra, `1..core_cnt` are workers).
  #[must_use]
  pub fn new(core_cnt: usize, mut worker_tx_li: Vec<SummaryTx>) -> Self {
    let mut summary_tx_li = Vec::with_capacity(core_cnt);
    summary_tx_li.push(None);
    for tx in worker_tx_li.drain(..) {
      summary_tx_li.push(Some(tx));
    }
    while summary_tx_li.len() < core_cnt {
      summary_tx_li.push(None);
    }
    let mut coord = Self {
      watermark_li: vec![0; core_cnt],
      last_dispatched_ts: vec![0; core_cnt],
      pending_filtered_ts: vec![0; core_cnt],
      active_li: vec![true; core_cnt],
      snapshot_li: vec![0; core_cnt],
      generation: None,
      lease: None,
      gc_lease_held: false,
      summary_tx_li,
      summary_dirty_li: vec![false; core_cnt],
      last_summary: None,
      org_interest: HashMap::new(),
    };
    coord.recompute_and_mark();
    coord
  }

  /// Applies one worker report and schedules summary rebroadcast when changed.
  pub fn apply_report(&mut self, report: CoreReport) {
    match report {
      CoreReport::Watermark { core_idx, ts } => {
        self.advance_watermark(core_idx, ts);
      }
      CoreReport::SnapshotMin { core_idx, min_ts } => {
        self.set_snapshot_min(core_idx, min_ts);
      }
      CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        ack_tx,
        ..
      } => {
        self.set_snapshot_min(core_idx, min_ts);
        let _ = ack_tx.send(Err(Error::runtime(
          "PublishSnapshot requires the Infra core publisher",
        )));
      }
      CoreReport::CoreExit { core_idx } => {
        self.mark_inactive(core_idx);
      }
      CoreReport::GetGeneration { ack_tx } => {
        let _ = ack_tx.send(self.generation);
      }
      CoreReport::SetGeneration { generation, ack_tx } => {
        let value = self.record_generation(generation);
        let _ = ack_tx.send(value);
      }
      CoreReport::OrgCacheInterest {
        core_idx,
        org_id,
        active,
      } => {
        self.set_org_interest(core_idx, org_id, active);
      }
      CoreReport::OrgCacheInterestSync { ack_tx } => {
        let _ = ack_tx.send(());
      }
    }
  }

  /// Advances one core's consumed watermark monotonically.
  pub fn advance_watermark(&mut self, core_idx: usize, ts: u64) -> bool {
    let Some(slot) = self.watermark_li.get_mut(core_idx) else {
      return false;
    };
    let old = *slot;
    if ts > old {
      *slot = ts;
    }
    let mut changed = *slot != old;
    if self.settle_pending(core_idx) {
      changed = true;
    }
    if changed {
      self.recompute_and_mark();
    }
    changed
  }

  /// Catches one core up to staged filtered events once its dispatched prefix
  /// is fully acknowledged.
  fn settle_pending(&mut self, core_idx: usize) -> bool {
    let Some(&slot) = self.watermark_li.get(core_idx) else {
      return false;
    };
    let dispatched = self.last_dispatched_ts.get(core_idx).copied().unwrap_or(0);
    if slot < dispatched {
      return false;
    }
    let pending = self.pending_filtered_ts.get(core_idx).copied().unwrap_or(0);
    if pending == 0 {
      return false;
    }
    let changed = pending > slot;
    if changed && let Some(slot_mut) = self.watermark_li.get_mut(core_idx) {
      *slot_mut = pending;
    }
    if let Some(pending_mut) = self.pending_filtered_ts.get_mut(core_idx) {
      *pending_mut = 0;
    }
    changed
  }

  /// Updates one core's oldest active serializable snapshot (`0` = none).
  pub fn set_snapshot_min(&mut self, core_idx: usize, min_ts: u64) -> bool {
    let Some(slot) = self.snapshot_li.get_mut(core_idx) else {
      return false;
    };
    if *slot != min_ts {
      *slot = min_ts;
      self.recompute_and_mark();
      return true;
    }
    false
  }

  /// Marks one core inactive and clears its snapshot contribution.
  pub fn mark_inactive(&mut self, core_idx: usize) {
    let mut changed = false;
    if let Some(active) = self.active_li.get_mut(core_idx)
      && *active
    {
      *active = false;
      changed = true;
    }
    if let Some(snapshot) = self.snapshot_li.get_mut(core_idx)
      && *snapshot != 0
    {
      *snapshot = 0;
      changed = true;
    }
    if let Some(dirty) = self.summary_dirty_li.get_mut(core_idx) {
      *dirty = false;
    }
    let word_idx = core_idx / 64;
    let bit = 1_u64 << (core_idx % 64);
    self.org_interest.retain(|_, mask| {
      if let Some(word) = mask.get_mut(word_idx) {
        *word &= !bit;
      }
      mask.iter().any(|word| *word != 0)
    });
    if changed {
      self.recompute_and_mark();
    }
  }

  /// Registers or clears one worker core's interest in one organization.
  pub fn set_org_interest(&mut self, core_idx: usize, org_id: OrgId, active: bool) -> bool {
    if core_idx >= self.watermark_li.len() {
      return false;
    }
    let word_idx = core_idx / 64;
    let bit = 1_u64 << (core_idx % 64);
    if active {
      let words = self.watermark_li.len().div_ceil(64).max(1);
      let mask = self
        .org_interest
        .entry(org_id)
        .or_insert_with(|| vec![0_u64; words]);
      let Some(word) = mask.get_mut(word_idx) else {
        return false;
      };
      if *word & bit != 0 {
        return false;
      }
      *word |= bit;
      return true;
    }
    let Some(mask) = self.org_interest.get_mut(&org_id) else {
      return false;
    };
    let Some(word) = mask.get_mut(word_idx) else {
      return false;
    };
    if *word & bit == 0 {
      return false;
    }
    *word &= !bit;
    let empty = mask.iter().all(|word| *word == 0);
    if empty {
      self.org_interest.remove(&org_id);
    }
    true
  }

  /// Advances consumed watermarks of active cores that do not cache `org_id`.
  ///
  /// Metadata changes for an organization that no core cached cannot affect
  /// another core's resident descriptors, so those cores are already consumed
  /// up to `ts`. Interested cores still prove progress through their normal
  /// invalidation delivery and report path. Filtered advancement never jumps
  /// over an earlier invalidation already dispatched to that core.
  pub fn advance_filtered_org_watermark(&mut self, org_id: OrgId, ts: u64) {
    if ts == 0 {
      return;
    }
    let mask = self.org_interest.get(&org_id).cloned();
    let mut changed = false;
    for idx in 0..self.watermark_li.len() {
      if !self.active_li.get(idx).copied().unwrap_or(false) {
        continue;
      }
      let interested = mask.as_ref().is_some_and(|bits| {
        bits
          .get(idx / 64)
          .is_some_and(|word| *word & (1_u64 << (idx % 64)) != 0)
      });
      if interested {
        if let Some(dispatched) = self.last_dispatched_ts.get_mut(idx)
          && ts > *dispatched
        {
          *dispatched = ts;
        }
        if self.settle_pending(idx) {
          changed = true;
        }
        continue;
      }
      let dispatched = self.last_dispatched_ts.get(idx).copied().unwrap_or(0);
      if self.watermark_li[idx] < dispatched {
        if ts > self.pending_filtered_ts[idx] {
          self.pending_filtered_ts[idx] = ts;
        }
        continue;
      }
      if ts > self.watermark_li[idx] {
        self.watermark_li[idx] = ts;
        changed = true;
      }
      if self.settle_pending(idx) {
        changed = true;
      }
    }
    if changed {
      self.recompute_and_mark();
    }
  }

  /// Records one broadcast invalidation dispatched to every active core.
  ///
  /// A broadcast event creates a hole on every core until that core reports its
  /// applied watermark, so later filtered org events must not overtake it.
  pub fn record_broadcast_dispatched(&mut self, ts: u64) {
    if ts == 0 {
      return;
    }
    let mut changed = false;
    for idx in 0..self.last_dispatched_ts.len() {
      if !self.active_li.get(idx).copied().unwrap_or(false) {
        continue;
      }
      if let Some(dispatched) = self.last_dispatched_ts.get_mut(idx)
        && ts > *dispatched
      {
        *dispatched = ts;
      }
      if self.settle_pending(idx) {
        changed = true;
      }
    }
    if changed {
      self.recompute_and_mark();
    }
  }

  /// Whether one core currently reports interest in one organization.
  #[must_use]
  pub fn has_org_interest(&self, core_idx: usize, org_id: OrgId) -> bool {
    let Some(mask) = self.org_interest.get(&org_id) else {
      return false;
    };
    let Some(&word) = mask.get(core_idx / 64) else {
      return false;
    };
    word & (1_u64 << (core_idx % 64)) != 0
  }

  /// Records the node incarnation generation, retaining the highest durable value.
  pub fn record_generation(&mut self, generation: u64) -> u64 {
    let next = self
      .generation
      .map_or(generation, |current| current.max(generation));
    if self.generation != Some(next) {
      self.generation = Some(next);
      self.recompute_and_mark();
    }
    next
  }

  /// Records the latest committed node lease and its TSO-wall offset.
  pub fn record_lease(&mut self, lease: Option<(NodeLease, i64)>) {
    if self.lease != lease {
      self.lease = lease;
      self.recompute_and_mark();
    }
  }

  /// Records whether the Infra core currently holds the live keyspace GC lease.
  pub fn record_gc_lease_held(&mut self, held: bool) {
    if self.gc_lease_held != held {
      self.gc_lease_held = held;
      self.recompute_and_mark();
    }
  }

  /// Current authoritative node incarnation generation.
  #[inline]
  #[must_use]
  pub const fn generation(&self) -> Option<u64> {
    self.generation
  }

  /// Latest computed watermark summary across active cores.
  #[inline]
  #[must_use]
  pub const fn summary(&self) -> Option<NodeWatermarkSummary> {
    self.last_summary
  }

  /// Oldest active serializable snapshot timestamp across all active cores.
  #[inline]
  #[must_use]
  pub fn oldest_snapshot_ts(&self) -> Option<u64> {
    self
      .last_summary
      .map(|summary| summary.oldest_snapshot_ts)
      .filter(|&ts| ts != 0)
  }

  /// Whether at least one worker still owes a summary delivery retry.
  #[must_use]
  pub fn has_pending_summaries(&self) -> bool {
    self.summary_dirty_li.iter().any(|&dirty| dirty)
  }

  /// Recomputes the summary and flags all active workers when it changed.
  fn recompute_and_mark(&mut self) {
    let next = compute_watermark_summary(
      &self.watermark_li,
      &self.active_li,
      &self.snapshot_li,
      self.generation,
      self.lease,
      self.gc_lease_held,
    );
    if next != self.last_summary {
      self.last_summary = next;
      if next.is_some() {
        for (idx, dirty) in self.summary_dirty_li.iter_mut().enumerate() {
          if self.active_li.get(idx).copied().unwrap_or(false)
            && self
              .summary_tx_li
              .get(idx)
              .and_then(Option::as_ref)
              .is_some()
          {
            *dirty = true;
          }
        }
      }
    }
  }

  /// Flushes the latest summary to every dirty worker without dropping on backpressure.
  pub fn flush_summaries(&mut self) {
    let Some(summary) = self.last_summary else {
      return;
    };
    for (idx, dirty) in self.summary_dirty_li.iter_mut().enumerate() {
      if !*dirty {
        continue;
      }
      let Some(tx_slot) = self.summary_tx_li.get_mut(idx) else {
        *dirty = false;
        continue;
      };
      let Some(tx) = tx_slot.as_ref() else {
        *dirty = false;
        continue;
      };
      match tx.try_send(summary) {
        Ok(()) => *dirty = false,
        Err(TrySendErr::Full(_)) => {}
        Err(TrySendErr::Closed(_)) => {
          *dirty = false;
          *tx_slot = None;
        }
      }
    }
  }
}

/// Computes the global minimum, sole slowest core and oldest snapshot in one pass.
fn compute_watermark_summary(
  watermark_li: &[u64],
  active_li: &[bool],
  snapshot_li: &[u64],
  generation: Option<u64>,
  lease: Option<(NodeLease, i64)>,
  gc_lease_held: bool,
) -> Option<NodeWatermarkSummary> {
  let mut min1: Option<u64> = None;
  let mut min1_idx = 0_usize;
  let mut min1_cnt = 0_usize;
  let mut min2: Option<u64> = None;
  let mut oldest_snapshot: Option<u64> = None;
  for (idx, (&ts, &active)) in watermark_li.iter().zip(active_li.iter()).enumerate() {
    if !active {
      continue;
    }
    match min1 {
      None => {
        min1 = Some(ts);
        min1_idx = idx;
        min1_cnt = 1;
      }
      Some(cur) if ts < cur => {
        min2 = Some(cur);
        min1 = Some(ts);
        min1_idx = idx;
        min1_cnt = 1;
      }
      Some(cur) if ts == cur => {
        min1_cnt = min1_cnt.saturating_add(1);
      }
      Some(_) => {
        if min2.is_none_or(|second| ts < second) {
          min2 = Some(ts);
        }
      }
    }
    if let Some(&snap) = snapshot_li.get(idx)
      && snap != 0
      && oldest_snapshot.is_none_or(|cur| snap < cur)
    {
      oldest_snapshot = Some(snap);
    }
  }
  let min1 = min1?;
  let sole_min = if min1_cnt == 1 {
    Some((min1_idx, min2.unwrap_or(u64::MAX)))
  } else {
    None
  };
  Some(NodeWatermarkSummary {
    min1,
    sole_min,
    oldest_snapshot_ts: oldest_snapshot.unwrap_or(0),
    generation,
    lease,
    gc_lease_held,
  })
}
