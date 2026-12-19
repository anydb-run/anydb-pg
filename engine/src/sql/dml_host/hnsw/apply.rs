//! Applying committed HNSW mutations to the graphs.

use core::cmp::Ordering;
use std::{collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::UserId;
use anydb_index::{Error as HnswError, KvHnswIndex, NodeWrite};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use hio::yield_now;

use super::{
  super::{host::EmbedDmlHost, *},
  HnswAction, HnswBuffer, HnswGroup, HnswKey, HnswPending, HnswRowStage, HnswUsageCtx,
  intent::flush_hnsw_intent_ts,
};
use crate::{
  engine::{EngineCtx, SidecarKeyReconcileReq, SidecarKind},
  tier2::HnswUsageKv,
};

/// Nodes merged per flush step so one post-commit merge stays bounded.
const HNSW_FLUSH_BATCH: usize = 256;

impl<B: KvClient> EmbedDmlHost<'_, B> {
  /// Stages one row against every HNSW index of the table.
  ///
  /// A graph node is keyed by the stored handle, matching the backfill used by
  /// index build. Nothing reaches the graph here and no node is allocated: the
  /// staged mutations allocate their nodes through the persisted mapping only
  /// when they are applied after the owning transaction commits.
  pub(crate) fn maintain_hnsw(
    &mut self,
    event: DmlEvent,
    handle: &Handle,
    old_handle: Option<&Handle>,
    img: &RowImage,
    col_pos_li: &[(ColId, usize)],
  ) {
    let tier2 = &self.bridge.engine.tier2;
    let table_id = self.table.table_id.get();
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    let owner = self.bridge.auth.user_id.map(UserId::get);
    buffer.borrow_mut().stage_row(
      tier2,
      HnswRowStage {
        table_id,
        event,
        handle,
        old_handle,
        img,
        col_pos_li,
        owner,
      },
    );
  }
}

/// Applies every staged HNSW mutation after the owning transaction committed.
///
/// A failed graph write cannot roll back a durable base-table commit, so the
/// failure is reported instead of silently leaving a divergence. A mutation
/// whose index registry entry is held out of the map by a concurrent task (a
/// sibling flush) is awaited until the holder returns, because the holder
/// always re-inserts what it removed. Giving up is reserved for an index the
/// resident directory no longer owns: its graph write is meaningless, so the
/// mutations drop with a warning and the flush stays a success. Every other give-up — the wait budget of the statement
/// expiring first — reports an error, which keeps the intent rows alive for
/// the recovery replay instead of deleting the only record of the mutation.
pub(crate) async fn flush_hnsw<B: KvClient>(
  engine: &EngineCtx<B>,
  pending: &Rc<RefCell<HnswBuffer>>,
  usage: HnswUsageCtx,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let staged_li = pending.borrow_mut().take();
  if staged_li.is_empty() {
    return Ok(());
  }
  let tier2 = &engine.tier2;
  let mut group_li = group_pending_li(staged_li);
  while !group_li.is_empty() {
    let mut retry_li = Vec::with_capacity(group_li.len());
    for group in group_li {
      let Some(mut entry) = tier2.hnsw_map.borrow_mut().remove(&group.key) else {
        retry_li.push(group);
        continue;
      };
      let prefix = entry.index.logical_prefix().to_vec();
      let group_owner = group
        .pending_li
        .iter()
        .find_map(|pending| pending.owner)
        .or(usage.owner);
      let result: PgResult<()> = async {
        apply_hnsw_group(&mut entry.index, &group, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        let changed = entry.index.backend().drain_recorded();
        if !changed.is_empty() {
          engine
            .reconcile_sidecar_key_li(SidecarKeyReconcileReq {
              kind: SidecarKind::Hnsw,
              prefix: &prefix,
              key_li: &changed,
              owner: group_owner,
              org_id: usage.org_id,
              db_id: usage.db_id,
              commit_ts: usage.commit_ts,
              budget,
            })
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
        Ok(())
      }
      .await;
      // A registration that landed during the await window owns a newer
      // runtime entry, so it stays and this warmer entry is dropped; the
      // persisted delta rows make either entry equivalent for the next flush.
      tier2
        .hnsw_map
        .borrow_mut()
        .entry(group.key)
        .or_insert(entry);
      result?;
    }
    if retry_li.is_empty() {
      return Ok(());
    }
    // The absent entries split by the resident directory: a dropped index
    // discards its mutations, a live index means a holder owns the entry and
    // the flush yields to let it return.
    let mut held_li = Vec::with_capacity(retry_li.len());
    for group in retry_li {
      if index_registered(engine, group.key) {
        held_li.push(group);
      } else {
        log::warn!(
          "hnsw flush dropped staged mutations of table {} index {}: the index is dropped",
          group.key.0,
          group.key.1
        );
      }
    }
    if held_li.is_empty() {
      return Ok(());
    }
    // Reporting the expiry instead of succeeding is what keeps the intent
    // rows: both commit callers clear them only behind a flush success.
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("hnsw flush wait budget expired ({kind:?}); intents stay for replay"),
      ));
    }
    yield_now().await;
    group_li = held_li;
  }
  Ok(())
}

/// Whether the resident directory still owns one `(table, index)` pair.
///
/// The registry entry of a live index can only be out of the registry map
/// across another task's await window, so absence with the pair resident
/// means wait, while absence with the pair gone means a committed drop.
fn index_registered<B: KvClient>(engine: &EngineCtx<B>, key: HnswKey) -> bool {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id_any(TableId::new(key.0))
    .is_some_and(|table| table.meta.index(IndexId::new(key.1)).is_some())
}

/// Groups staged mutations by their index, keeping statement order inside one
/// group.
///
/// Group order decides nothing: two groups drive disjoint index prefixes, so
/// only the order inside a group (a tombstone and its replacement of the same
/// index) must survive.
///
/// The index-to-group lookup is an ordered position map instead of a per-item
/// scan: `P` staged mutations over `G` indexes cost `O(P log G)` key
/// comparisons, where one key is a fixed 16-byte `(table, index)` pair, rather
/// than the `O(P * G)` group search.
fn group_pending_li(pending_li: Vec<HnswPending>) -> Vec<HnswGroup> {
  let mut group_li: Vec<HnswGroup> = Vec::new();
  let mut pos_of: BTreeMap<HnswKey, usize> = BTreeMap::new();
  for pending in pending_li {
    match pos_of.get(&pending.key) {
      Some(&pos) => group_li[pos].pending_li.push(pending),
      None => {
        pos_of.insert(pending.key, group_li.len());
        group_li.push(HnswGroup {
          key: pending.key,
          pending_li: vec![pending],
        });
      }
    }
  }
  group_li
}

/// Borrowed handle key ordered by the complete handle value.
///
/// A lookup costs one full handle comparison per tree level: `O(1)` for an
/// integer handle and `O(H)` for a common handle whose payload is `H` bytes,
/// including the shared prefix. Keeping a reference avoids copying handle
/// bytes into the map.
#[derive(Clone, Copy)]
struct HandleKey<'a>(&'a Handle);

impl PartialEq for HandleKey<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.0 == other.0
  }
}

impl Eq for HandleKey<'_> {}

impl PartialOrd for HandleKey<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for HandleKey<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    #[cfg(test)]
    test_cmp::note_handle_cmp();
    match (self.0, other.0) {
      (Handle::Int(a), Handle::Int(b)) => a.cmp(b),
      (Handle::Common(a), Handle::Common(b)) => a.cmp(b),
      (Handle::Int(_), Handle::Common(_)) => Ordering::Less,
      (Handle::Common(_), Handle::Int(_)) => Ordering::Greater,
    }
  }
}

/// Keeps the first position of each complete handle with its last action.
///
/// The previous algorithm scanned the growing result vector for every staged
/// mutation: `M` mutations of one group with `D` distinct handles performed
/// `M(M - 1) / 2` full handle comparisons when all handles were distinct.
/// This ordered position map performs `O(M log D)` comparisons, each costing
/// up to `H` handle bytes for common handles and `O(1)` for integer handles,
/// so the time bound is `O(M log D * H)` and the space bound is `O(M + D)`
/// without copying handle payloads.
fn dedup_pending_li(pending_li: &[HnswPending]) -> Vec<&HnswPending> {
  let mut final_li: Vec<&HnswPending> = Vec::with_capacity(pending_li.len());
  let mut pos_of: BTreeMap<HandleKey<'_>, usize> = BTreeMap::new();
  for pending in pending_li {
    let key = HandleKey(&pending.handle);
    match pos_of.get(&key) {
      Some(&pos) => final_li[pos] = pending,
      None => {
        pos_of.insert(key, final_li.len());
        final_li.push(pending);
      }
    }
  }
  final_li
}

/// Applies every staged mutation of one group and merges the touched nodes.
///
/// Only the last mutation of one handle matters because the owning base
/// transaction already committed its final row image. Tombstones run first,
/// then every remaining vector is persisted and queued in one atomic batch
/// transaction. A tombstone-only group leaves its queue row to the next
/// vector-driven merge of the same index.
async fn apply_hnsw_group<B: KvClient>(
  index: &mut KvHnswIndex<HnswUsageKv<B>>,
  group: &HnswGroup,
  budget: TimeoutBudget,
) -> Result<(), HnswError> {
  let final_li = dedup_pending_li(&group.pending_li);
  let mut put_li: Vec<(&Handle, &[f32])> = Vec::new();
  for pending in final_li {
    match &pending.action {
      HnswAction::Tombstone => {
        tombstone_handle(index, &pending.handle, budget).await?;
      }
      HnswAction::Put(vector) => put_li.push((&pending.handle, vector.as_slice())),
    }
  }
  let mut node_li = Vec::with_capacity(put_li.len());
  for (handle, vector) in put_li {
    let node = index.bind_node(handle, budget).await?;
    node_li.push((node, vector));
  }
  if node_li.is_empty() {
    return Ok(());
  }
  let write_li: Vec<NodeWrite<'_>> = node_li
    .iter()
    .map(|(node, vector)| NodeWrite {
      node: *node,
      vector,
      neighbor_li: &[],
    })
    .collect();
  index.put_and_enqueue_batch(&write_li, budget).await?;
  while index.flush_delta(HNSW_FLUSH_BATCH, budget).await? > 0 {}
  Ok(())
}

/// Tombstones the graph node of one mapped handle without binding a new
/// address. An unbound handle owns no graph node, so there is nothing to
/// tombstone.
async fn tombstone_handle<B: KvClient>(
  index: &mut KvHnswIndex<HnswUsageKv<B>>,
  handle: &Handle,
  budget: TimeoutBudget,
) -> Result<(), HnswError> {
  if let Some(node) = index.node_of_handle(handle, budget).await? {
    return index.mark_tombstone(node, budget).await;
  }
  Ok(())
}

/// Removes the intent rows of one batch whose graph writes already landed.
///
/// A failed delete is not fatal: the intents are idempotent and a later replay
/// rewrites the same nodes without changing the graph.
pub(crate) async fn clear_hnsw_intent_li<B: KvClient>(
  engine: &EngineCtx<B>,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> PgResult<()> {
  if key_li.is_empty() {
    return Ok(());
  }
  let mut txn = engine
    .begin_aux_txn(budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  for key in key_li {
    txn
      .delete(key)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(())
}

impl HnswBuffer {
  /// Flushes the HNSW mutations of one finished commit.
  pub(crate) async fn flush_commit<B: KvClient>(
    engine: &EngineCtx<B>,
    pending: &Rc<RefCell<Self>>,
    start_early: (u64, bool),
    key_li: &[Vec<u8>],
    usage: HnswUsageCtx,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let (start_ts, early) = start_early;
    let result = if early {
      let intent_byte = pending.borrow().intent_byte.get();
      flush_hnsw_intent_ts(engine, usage, start_ts, intent_byte, budget).await
    } else {
      let result = flush_hnsw(engine, pending, usage, budget).await;
      if result.is_ok()
        && !key_li.is_empty()
        && let Err(err) = clear_hnsw_intent_li(engine, key_li, budget).await
      {
        log::warn!(
          "hnsw intent cleanup failed, recovery will replay it: {}",
          err.message
        );
      }
      result
    };
    pending.borrow_mut().clear();
    result
  }
}

/// Test-only handle comparison counter shared by the `apply` unit tests.
#[cfg(test)]
mod test_cmp {
  use core::cell::Cell;

  std::thread_local! {
    static HANDLE_CMP_CNT: Cell<usize> = const { Cell::new(0) };
  }

  pub(super) fn note_handle_cmp() {
    HANDLE_CMP_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
  }

  pub(super) fn reset() {
    HANDLE_CMP_CNT.with(|cnt| cnt.set(0));
  }

  pub(super) fn count() -> usize {
    HANDLE_CMP_CNT.with(Cell::get)
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn pending(handle: Handle, action: HnswAction) -> HnswPending {
    HnswPending {
      key: (1, 2),
      handle,
      action,
      owner: None,
      seq: 0,
    }
  }

  fn put(pending: &HnswPending) -> Option<&[f32]> {
    match &pending.action {
      HnswAction::Put(vector) => Some(vector.as_slice()),
      HnswAction::Tombstone => None,
    }
  }

  #[test]
  fn dedup_keeps_first_position_and_last_action() {
    let op_li = vec![
      pending(Handle::Int(7), HnswAction::Put(vec![1.0])),
      pending(
        Handle::Common(b"long-shared-prefix-a".to_vec()),
        HnswAction::Put(vec![2.0]),
      ),
      pending(Handle::Int(1), HnswAction::Tombstone),
      pending(Handle::Int(7), HnswAction::Tombstone),
      pending(
        Handle::Common(b"long-shared-prefix-b".to_vec()),
        HnswAction::Tombstone,
      ),
      pending(Handle::Int(1), HnswAction::Put(vec![3.0])),
      pending(
        Handle::Common(b"long-shared-prefix-a".to_vec()),
        HnswAction::Put(vec![4.0]),
      ),
    ];
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(final_li.len(), 4, "distinct handles keep one entry each");
    assert_eq!(final_li[0].handle, Handle::Int(7));
    assert_eq!(put(final_li[0]), None, "the later tombstone wins");
    assert_eq!(
      final_li[1].handle,
      Handle::Common(b"long-shared-prefix-a".to_vec())
    );
    assert_eq!(
      put(final_li[1]),
      Some([4.0_f32].as_slice()),
      "the last put of the common handle wins"
    );
    assert_eq!(final_li[2].handle, Handle::Int(1));
    assert_eq!(
      put(final_li[2]),
      Some([3.0_f32].as_slice()),
      "a reinserted handle keeps its last put"
    );
    assert_eq!(
      final_li[3].handle,
      Handle::Common(b"long-shared-prefix-b".to_vec())
    );
    assert_eq!(put(final_li[3]), None);
  }

  #[test]
  fn dedup_comparisons_stay_subquadratic_for_distinct_handles() {
    let n = 64_usize;
    let op_li: Vec<HnswPending> = (0..n as i64)
      .map(|id| pending(Handle::Int(id), HnswAction::Put(vec![id as f32])))
      .collect();
    let old_formula = n * (n - 1) / 2;
    test_cmp::reset();
    let final_li = dedup_pending_li(&op_li);
    let cmp = test_cmp::count();
    assert_eq!(final_li.len(), n, "every distinct handle owns one entry");
    assert_eq!(old_formula, 2016);
    assert!(
      cmp < old_formula,
      "ordered lookup used {cmp} comparisons, expected below the old {old_formula}"
    );
    assert!(
      cmp <= n * 24,
      "ordered lookup must stay near O(N log N): {cmp} comparisons for {n} handles"
    );
  }

  #[test]
  fn dedup_compares_full_common_handle_payload() {
    let prefix = vec![b'p'; 512];
    let mut op_li = Vec::new();
    for suffix in [b'1', b'2', b'1'] {
      let mut raw = prefix.clone();
      raw.push(suffix);
      op_li.push(pending(
        Handle::Common(raw),
        HnswAction::Put(vec![f32::from(suffix)]),
      ));
    }
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(
      final_li.len(),
      2,
      "handles sharing a long prefix stay distinct and equal prefixes merge"
    );
    assert_eq!(put(final_li[0]), Some([b'1' as f32].as_slice()));
    assert_eq!(put(final_li[1]), Some([b'2' as f32].as_slice()));
  }

  #[test]
  fn savepoint_rollback_discards_only_later_mutations() {
    let mut buffer = HnswBuffer::default();
    buffer.push(pending(Handle::Int(1), HnswAction::Put(vec![1.0])));
    buffer.push(pending(Handle::Int(2), HnswAction::Put(vec![2.0])));
    buffer.savepoint("sp");
    buffer.push(pending(Handle::Int(1), HnswAction::Tombstone));
    buffer.push(pending(Handle::Int(3), HnswAction::Put(vec![3.0])));
    assert_eq!(buffer.len(), 4);
    buffer.rollback_to("sp");
    let op_li = buffer.take();
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(final_li.len(), 2, "only pre-savepoint handles remain");
    assert_eq!(final_li[0].handle, Handle::Int(1));
    assert_eq!(put(final_li[0]), Some([1.0_f32].as_slice()));
    assert_eq!(final_li[1].handle, Handle::Int(2));
    assert_eq!(put(final_li[1]), Some([2.0_f32].as_slice()));
  }
}
