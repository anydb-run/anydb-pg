//! Applying committed HNSW sync markers to the graphs.

use std::{collections::BTreeMap, time::Instant};

use anydb_base::{ColId, IndexId, OwnedDatum, TableId, TimeoutBudget, cas_backoff_wait};
use anydb_catalog::{CatalogMutation, handle_col, is_cas_conflict};
use anydb_index::{Error as HnswError, Handle, KvHnswIndex, NodeWrite};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_store::TableStore;
use anydb_tuple::RowKeyAad;
use hio::yield_now;

use super::{
  super::{host::EmbedDmlHost, *},
  HnswBuffer, HnswGroup, HnswKey, HnswPending, HnswRowStage, HnswUsageCtx,
  encode::{decode_marker_version, encode_marker_key},
  intent::flush_hnsw_intent_ts,
};
use crate::{
  engine::EngineCtx,
  tier2::{HnswGraphConn, record_hnsw_index_usage},
};

/// Nodes merged per flush step so one post-commit merge stays bounded.
const HNSW_FLUSH_BATCH: usize = 256;
/// Conditional-update attempts before one marker sync is reported failed.
const MARKER_RETRY_MAX: u32 = 16;

impl<B: KvStore + Clone + 'static> EmbedDmlHost<'_, B> {
  /// Stages one row against every HNSW index of the table.
  pub(crate) fn maintain_hnsw(&mut self, handle: &Handle, old_handle: Option<&Handle>) {
    let root = self.root_index_meta();
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    buffer.borrow_mut().stage_row_for_table(
      &root,
      HnswRowStage {
        table_id: root.table_id.get(),
        handle,
        old_handle,
      },
    );
  }
}

/// Leaf table descriptors sharing one partitioned HNSW and GIN family.
fn marker_target_meta_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  root: &TableMeta,
) -> Vec<TableMeta> {
  if !engine
    .tier2
    .is_partitioned(root.org_id, root.db_id, root.table_id)
  {
    return vec![root.clone()];
  }
  let mut stack = engine
    .tier2
    .partition_child_li(root.org_id, root.db_id, root.table_id);
  let dir = engine.catalog.dir.borrow();
  let mut out = Vec::new();
  while let Some(route) = stack.pop() {
    let child_id = TableId::new(route.table_id);
    if engine
      .tier2
      .is_partitioned(root.org_id, root.db_id, child_id)
    {
      stack.extend(
        engine
          .tier2
          .partition_child_li(root.org_id, root.db_id, child_id),
      );
      continue;
    }
    if let Some(embed) = dir.table_by_id(root.org_id, root.db_id, child_id) {
      out.push(embed.meta.clone());
    }
  }
  out
}

/// Maps a root index column id to the matching column of one leaf table.
fn marker_column_for(meta: &TableMeta, root: &TableMeta, col_id: ColId) -> Option<ColId> {
  if meta.table_id == root.table_id {
    return Some(col_id);
  }
  let name = root.column(col_id)?.name.as_str();
  meta
    .column_li
    .iter()
    .find(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name))
    .map(|column| column.col_id)
}

/// Applies every staged HNSW marker after the owning transaction committed.
///
/// A failed graph write cannot roll back a durable base-table commit, so the
/// failure is reported instead of silently leaving a divergence. The marker
/// row carries the committing transaction version; the graph write reads the
/// current main row, atomically retires the marker with the same snapshot, and
/// retries the whole read after any conflict.
pub(crate) async fn flush_hnsw<B: KvStore + Clone + 'static>(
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
  let mut group_li = group_pending_li(staged_li);
  while !group_li.is_empty() {
    let mut retry_li = Vec::with_capacity(group_li.len());
    for group in group_li {
      let Some((index, col_id)) = tier2
        .hnsw_map
        .borrow()
        .get(&group.key)
        .map(|entry| (Rc::clone(&entry.index), entry.col_id))
      else {
        retry_li.push(group);
        continue;
      };
      let mut index = index.lock().await;
      let result: PgResult<()> = async {
        let sync_cx = MarkerSyncCx {
          engine,
          usage,
          expected_version,
          budget,
        };
        let mut need_flush = false;
        for pending in dedup_pending_li(&group.pending_li) {
          need_flush |= sync_cx
            .sync(&mut index, col_id, group.key, &pending.handle)
            .await?;
        }
        if need_flush {
          while index
            .flush_delta(HNSW_FLUSH_BATCH, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
            > 0
          {}
        }
        Ok(())
      }
      .await;
      record_hnsw_index_usage(engine, usage.org_id, usage.db_id, &*index);
      result?;
    }
    if retry_li.is_empty() {
      return Ok(());
    }
    // The registry entry stays resident while its mutex is held, so an absent
    // entry only waits for a concurrent registration, while a dropped index
    // discards its mutations.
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

/// Action derived from the current main row of one marker handle.
enum MarkerAction {
  Put(Vec<f32>),
  Tombstone,
}

/// Owning leaf row resolved for one marker handle.
type ResolvedMarkerRow = (TableStore, Vec<u8>, Vec<u8>, ColId);

/// Shared context of one marker synchronization run.
struct MarkerSyncCx<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  usage: HnswUsageCtx,
  expected_version: Option<u64>,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> MarkerSyncCx<'_, B> {
  /// Synchronizes one marker from the current main row and atomically retires it.
  async fn sync(
    &self,
    index: &mut KvHnswIndex<HnswGraphConn<B>>,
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
    let deadline = budget
      .effective_deadline_ms(Instant::now())
      .map_err(|err| Box::new(err.to_diag()))?;
    for attempt in 0..MARKER_RETRY_MAX {
      let txn = engine
        .backend
        .begin(deadline)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let start_ts = txn.start_ts();
      let marker_raw = match read_key_in_txn(&txn, &marker_key, budget).await {
        Ok(Some(raw)) => raw,
        Ok(None) => {
          let _ = txn.rollback().await;
          return Ok(false);
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let version = match decode_marker_version(&marker_raw) {
        Ok(version) => version,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("invalid hnsw marker: {err}"),
          ));
        }
      };
      if expected_version.is_some_and(|expected| expected != version) {
        // A newer main transaction owns this marker; its flush or recovery
        // synchronizes it from the newer row instead of this late flush.
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let Some(root_meta) = engine
        .catalog
        .dir
        .borrow()
        .table_by_id_any(TableId::new(key.0))
        .map(|table| table.meta.clone())
      else {
        let _ = txn.rollback().await;
        return Ok(false);
      };
      // A partitioned family stores every leaf row under the leaf physical
      // table while the graph entry is keyed by the root table. Resolve the
      // owning leaf from the marker handle before deciding Tombstone.
      let mut resolved: Option<ResolvedMarkerRow> = None;
      for meta in marker_target_meta_li(engine, &root_meta) {
        let store = match TableStore::new(meta.clone(), handle_col(&meta)) {
          Ok(store) => store,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
          }
        };
        let Some(col) = marker_column_for(&meta, &root_meta, col_id) else {
          continue;
        };
        let row_key = store.row_key(handle);
        match read_key_in_txn(&txn, &row_key, budget).await {
          Ok(Some(raw)) => {
            resolved = Some((store, row_key, raw, col));
            break;
          }
          Ok(None) => {}
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        }
      }
      let action = match resolved {
        Some((store, row_key, raw, col)) => {
          let projection = [col];
          let value_li = match store.decode(
            &raw,
            &projection,
            RowKeyAad::new(engine.store.keyspace.id(), &row_key),
          ) {
            Ok(val_li) => val_li,
            Err(err) => {
              let _ = txn.rollback().await;
              return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
            }
          };
          match value_li.into_iter().next().map(|(_, value)| value) {
            Some(OwnedDatum::Vector(vector)) => MarkerAction::Put(vector),
            _ => MarkerAction::Tombstone,
          }
        }
        None => MarkerAction::Tombstone,
      };
      let marker_mutation = CatalogMutation::delete(&marker_key).with_cond(WriteCond::IfPresent);
      // A tombstone must also flush the merge queue so deleted graph rows and
      // their mappings are retired instead of lingering forever.
      let result = match action {
        MarkerAction::Put(vector) => match index.bind_node_at(handle, start_ts, budget).await {
          Ok(node) => {
            let write_li = [NodeWrite {
              node,
              vector: vector.as_slice(),
              neighbor_li: &[],
            }];
            index
              .put_and_enqueue_batch_at(&write_li, vec![marker_mutation], txn, budget)
              .await
          }
          Err(err) => {
            let _ = txn.rollback().await;
            Err(err)
          }
        },
        MarkerAction::Tombstone => match index.node_of_handle_at(handle, start_ts, budget).await {
          Ok(Some(node)) => {
            index
              .mark_tombstone_at(node, vec![marker_mutation], txn, budget)
              .await
          }
          Ok(None) => {
            index
              .commit_marker_delete_at(&marker_key, txn, budget)
              .await
          }
          Err(err) => {
            let _ = txn.rollback().await;
            Err(err)
          }
        },
      };
      match result {
        Ok(()) => return Ok(true),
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

/// Reads one row inside an active KV transaction.
async fn read_key_in_txn<T: KvTxn>(
  txn: &T,
  key: &[u8],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  let deadline = budget
    .effective_deadline_ms(Instant::now())
    .map_err(|err| Box::new(err.to_diag()))?;
  txn
    .get(key, deadline)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
}

/// Whether the resident directory still owns one `(table, index)` pair.
///
/// The registry entry of a live index can only be out of the registry map
/// across another task's await window, so absence with the pair resident
/// means wait, while absence with the pair gone means a committed drop.
pub(super) fn index_registered<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  key: HnswKey,
) -> bool {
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
pub(crate) async fn clear_hnsw_intent_li<B: KvStore + Clone + 'static>(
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
  // Indexes written outside the marker transaction, such as a rekeyed graph,
  // keep their committed graph byte delta until the next drain point.
  let index_li = engine
    .tier2
    .hnsw_map
    .borrow()
    .values()
    .map(|entry| (entry.org_id, entry.db_id, Rc::clone(&entry.index)))
    .collect::<Vec<_>>();
  for (org_id, db_id, index) in index_li {
    let index = index.lock().await;
    record_hnsw_index_usage(engine, org_id, db_id, &*index);
  }
  Ok(())
}

impl HnswBuffer {
  /// Flushes the HNSW markers of one finished commit.
  pub(crate) async fn flush_commit<B: KvStore + Clone + 'static>(
    engine: &EngineCtx<B>,
    pending: &Rc<RefCell<Self>>,
    start_early: (u64, bool),
    usage: HnswUsageCtx,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let (start_ts, early) = start_early;
    let result = if early {
      let intent_byte = pending.borrow().intent_byte.get();
      flush_hnsw_intent_ts(engine, usage, intent_byte, start_ts, budget).await
    } else {
      flush_hnsw(engine, pending, usage, Some(start_ts), budget).await
    };
    pending.borrow_mut().clear();
    result
  }
}
