//! Applying committed HNSW sync markers to the graphs.

use core::cmp::Ordering;
use std::{collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::{
  ColId, IndexId, OwnedDatum, TableId, TimeoutBudget, UserId, cas_backoff_wait,
};
use anydb_catalog::{handle_col, hnsw_intent_db_prefix, is_cas_conflict};
use anydb_index::{Error as HnswError, Handle, KvHnswIndex, NodeWrite};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_store::TableStore;
use hipstr::LocalHipStr;
use hio::yield_now;

use super::{
  super::{host::EmbedDmlHost, *},
  HnswBuffer, HnswGroup, HnswKey, HnswPending, HnswRowStage, HnswUsageCtx,
  encode::{decode_marker_version, encode_marker_key},
  intent::flush_hnsw_intent_ts,
};
use crate::{
  engine::{EngineCtx, SidecarKeyReconcileReq, SidecarKind},
  tier2::HnswUsageKv,
};

/// Nodes merged per flush step so one post-commit merge stays bounded.
const HNSW_FLUSH_BATCH: usize = 256;
/// Conditional-update attempts before one marker sync is reported failed.
const MARKER_RETRY_MAX: u32 = 16;
/// Metrics label of internal marker and main-row reads.
const MARKER_READ_SOURCE: &str = "internal_hnsw";

impl<B: KvClient> EmbedDmlHost<'_, B> {
  /// Stages one row against every HNSW index of the table.
  pub(crate) fn maintain_hnsw(&mut self, handle: &Handle, old_handle: Option<&Handle>) {
    let tier2 = &self.bridge.engine.tier2;
    let table_id = self.table.table_id.get();
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    let owner = self.bridge.auth.user_id.map(UserId::get);
    buffer.borrow_mut().stage_row(
      tier2,
      HnswRowStage {
        table_id,
        handle,
        old_handle,
        owner,
      },
    );
  }
}

/// Applies every staged HNSW marker after the owning transaction committed.
///
/// A failed graph write cannot roll back a durable base-table commit, so the
/// failure is reported instead of silently leaving a divergence. The marker
/// row carries the committing transaction version; the graph write reads the
/// current main row, atomically retires the marker with the same snapshot, and
/// retries the whole read after any conflict.
pub(crate) async fn flush_hnsw<B: KvClient>(
  engine: &EngineCtx<B>,
  pending: &Rc<RefCell<HnswBuffer>>,
  usage: HnswUsageCtx,
  expected_version: Option<u64>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let staged_li = pending.borrow_mut().take();
  if staged_li.is_empty() {
    return Ok(());
  }
  let tier2 = &engine.tier2;
  let marker_prefix = hnsw_intent_db_prefix(usage.org_id.get(), usage.db_id.get());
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
        let col_id = entry.col_id;
        let sync_cx = MarkerSyncCx {
          engine,
          usage,
          expected_version,
          budget,
        };
        let mut need_flush = false;
        for pending in dedup_pending_li(&group.pending_li) {
          need_flush |= sync_cx
            .sync(&mut entry.index, col_id, group.key, &pending.handle)
            .await?;
          let changed = sidecar_keys(entry.index.backend().drain_recorded(), &marker_prefix);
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
        }
        if need_flush {
          while entry
            .index
            .flush_delta(HNSW_FLUSH_BATCH, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
            > 0
          {}
          let changed = sidecar_keys(entry.index.backend().drain_recorded(), &marker_prefix);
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
          "hnsw flush dropped staged markers of table {} index {}: the index is dropped",
          group.key.0,
          group.key.1
        );
      }
    }
    if held_li.is_empty() {
      return Ok(());
    }
    // Reporting the expiry instead of succeeding is what keeps the marker
    // rows: both commit callers rely on the surviving marker for recovery.
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("hnsw flush wait budget expired ({kind:?}); markers stay for replay"),
      ));
    }
    yield_now().await;
    group_li = held_li;
  }
  Ok(())
}

/// Removes marker keys recorded by the graph backend wrapper from sidecar use.
fn sidecar_keys(key_li: Vec<Vec<u8>>, marker_prefix: &[u8]) -> Vec<Vec<u8>> {
  key_li
    .into_iter()
    .filter(|key| !key.starts_with(marker_prefix))
    .collect()
}

/// Action derived from the current main row of one marker handle.
enum MarkerAction {
  Put(Vec<f32>),
  Tombstone,
}

/// Shared context of one marker synchronization run.
struct MarkerSyncCx<'a, B: KvClient> {
  engine: &'a EngineCtx<B>,
  usage: HnswUsageCtx,
  expected_version: Option<u64>,
  budget: TimeoutBudget,
}

impl<B: KvClient> MarkerSyncCx<'_, B> {
  /// Synchronizes one marker from the current main row and atomically retires it.
  async fn sync(
    &self,
    index: &mut KvHnswIndex<HnswUsageKv<B>>,
    col_id: ColId,
    key: HnswKey,
    handle: &Handle,
  ) -> PgResult<bool> {
    let MarkerSyncCx {
      engine,
      usage,
      expected_version,
      budget,
    } = *self;
    let marker_key = encode_marker_key(usage.org_id.get(), usage.db_id.get(), key, handle);
    for attempt in 0..MARKER_RETRY_MAX {
      let start_ts = engine
        .backend
        .tso()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let Some(marker_raw) = read_key_at(engine, &marker_key, start_ts, budget).await? else {
        return Ok(false);
      };
      let version = decode_marker_version(&marker_raw).map_err(|err| {
        pg_error(SQLSTATE_INTERNAL_ERROR, format!("invalid hnsw marker: {err}"))
      })?;
      if expected_version.is_some_and(|expected| expected != version) {
        // A newer main transaction owns this marker; its flush or recovery
        // synchronizes it from the newer row instead of this late flush.
        return Ok(false);
      }
      let Some(meta) = engine
        .catalog
        .dir
        .borrow()
        .table_by_id_any(TableId::new(key.0))
        .map(|table| table.meta.clone())
      else {
        return Ok(false);
      };
      let store = TableStore::new(meta.clone(), handle_col(&meta))
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let row_key = store.row_key(handle);
      let row_raw = read_key_at(engine, &row_key, start_ts, budget).await?;
      let action = match row_raw {
        Some(raw) => {
          let projection = [col_id];
          let value_li = store
            .decode(&raw, &projection)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          match value_li.into_iter().next().map(|(_, value)| value) {
            Some(OwnedDatum::Vector(vector)) => MarkerAction::Put(vector),
            _ => MarkerAction::Tombstone,
          }
        }
        None => MarkerAction::Tombstone,
      };
      let marker_mutation = MutationEntry::delete(&marker_key).with_assertion(Assertion::Exist);
      let flush_after = matches!(&action, MarkerAction::Put(_));
      let result = match action {
        MarkerAction::Put(vector) => match index.bind_node_at(handle, start_ts, budget).await {
          Ok(node) => {
            let write_li = [NodeWrite {
              node,
              vector: vector.as_slice(),
              neighbor_li: &[],
            }];
            index
              .put_and_enqueue_batch_at(&write_li, vec![marker_mutation], start_ts, budget)
              .await
          }
          Err(err) => Err(err),
        },
        MarkerAction::Tombstone => match index.node_of_handle_at(handle, start_ts, budget).await {
          Ok(Some(node)) => {
            index
              .mark_tombstone_at(node, vec![marker_mutation], start_ts, budget)
              .await
          }
          Ok(None) => {
            index
              .commit_marker_delete_at(&marker_key, start_ts, budget)
              .await
          }
          Err(err) => Err(err),
        },
      };
      match result {
        Ok(()) => return Ok(flush_after),
        Err(err) if is_marker_conflict(&err) && attempt + 1 < MARKER_RETRY_MAX => {
          wait_marker_retry(attempt, budget).await?;
        }
        Err(err) => return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())),
      }
    }
    Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "hnsw marker sync retry budget exhausted",
    ))
  }
}

/// Whether one graph write failure is an optimistic conflict.
fn is_marker_conflict(err: &HnswError) -> bool {
  matches!(err, HnswError::Kv(inner) if is_cas_conflict(inner))
}

/// Sleeps one backoff delay before re-reading a conflicted marker.
async fn wait_marker_retry(attempt: u32, budget: TimeoutBudget) -> PgResult<()> {
  cas_backoff_wait(attempt, budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
}

/// Reads one row at an explicit snapshot timestamp.
async fn read_key_at<B: KvClient>(
  engine: &EngineCtx<B>,
  key: &[u8],
  ts: u64,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  let value_li = engine
    .backend
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(LocalHipStr::from(MARKER_READ_SOURCE)),
    })
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(value_li.into_iter().next().flatten())
}

/// Whether the resident directory still owns one `(table, index)` pair.
///
/// The registry entry of a live index can only be out of the registry map
/// across another task's await window, so absence with the pair resident
/// means wait, while absence with the pair gone means a committed drop.
pub(super) fn index_registered<B: KvClient>(engine: &EngineCtx<B>, key: HnswKey) -> bool {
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

/// Keeps the first position of each complete handle.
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

/// Removes the marker rows of dropped-index orphans.
///
/// A marker whose index generation is no longer resident has no graph to
/// synchronize, so it is dropped instead of blocking later scans.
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
  /// Flushes the HNSW markers of one finished commit.
  pub(crate) async fn flush_commit<B: KvClient>(
    engine: &EngineCtx<B>,
    pending: &Rc<RefCell<Self>>,
    start_early: (u64, bool),
    usage: HnswUsageCtx,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let (start_ts, early) = start_early;
    let result = if early {
      let intent_byte = pending.borrow().intent_byte.get();
      flush_hnsw_intent_ts(engine, usage, intent_byte, budget).await
    } else {
      flush_hnsw(engine, pending, usage, Some(start_ts), budget).await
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

  fn pending(handle: Handle) -> HnswPending {
    HnswPending {
      key: (1, 2),
      handle,
      owner: None,
    }
  }

  #[test]
  fn dedup_keeps_first_position_of_each_handle() {
    let op_li = vec![
      pending(Handle::Int(7)),
      pending(Handle::Common(b"long-shared-prefix-a".to_vec())),
      pending(Handle::Int(1)),
      pending(Handle::Int(7)),
      pending(Handle::Common(b"long-shared-prefix-b".to_vec())),
      pending(Handle::Int(1)),
      pending(Handle::Common(b"long-shared-prefix-a".to_vec())),
    ];
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(final_li.len(), 4, "distinct handles keep one entry each");
    assert_eq!(final_li[0].handle, Handle::Int(7));
    assert_eq!(
      final_li[1].handle,
      Handle::Common(b"long-shared-prefix-a".to_vec())
    );
    assert_eq!(final_li[2].handle, Handle::Int(1));
    assert_eq!(
      final_li[3].handle,
      Handle::Common(b"long-shared-prefix-b".to_vec())
    );
  }

  #[test]
  fn dedup_comparisons_stay_subquadratic_for_distinct_handles() {
    let n = 64_usize;
    let op_li: Vec<HnswPending> = (0..n as i64)
      .map(|id| pending(Handle::Int(id)))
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
      op_li.push(pending(Handle::Common(raw)));
    }
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(
      final_li.len(),
      2,
      "handles sharing a long prefix stay distinct and equal prefixes merge"
    );
    assert_eq!(
      final_li[0].handle,
      Handle::Common({
        let mut raw = prefix.clone();
        raw.push(b'1');
        raw
      })
    );
    assert_eq!(
      final_li[1].handle,
      Handle::Common({
        let mut raw = prefix;
        raw.push(b'2');
        raw
      })
    );
  }

  #[test]
  fn savepoint_rollback_discards_only_later_mutations() {
    let mut buffer = HnswBuffer::default();
    buffer.push(pending(Handle::Int(1)));
    buffer.push(pending(Handle::Int(2)));
    buffer.savepoint("sp");
    buffer.push(pending(Handle::Int(1)));
    buffer.push(pending(Handle::Int(3)));
    assert_eq!(buffer.len(), 4);
    buffer.rollback_to("sp");
    let op_li = buffer.take();
    let final_li = dedup_pending_li(&op_li);
    assert_eq!(final_li.len(), 2, "only pre-savepoint handles remain");
    assert_eq!(final_li[0].handle, Handle::Int(1));
    assert_eq!(final_li[1].handle, Handle::Int(2));
  }
}
