//! Applying committed HNSW mutations to the graphs.

use std::{rc::Rc, time::Instant};

use anydb_base::UserId;
use anydb_index::{Error as HnswError, KvHnswIndex, NodeWrite};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use hio::yield_now;

use super::{
  super::{host::EmbedDmlHost, *},
  HnswAction, HnswBuffer, HnswGroup, HnswKey, HnswPending, HnswUsageCtx,
  intent::flush_hnsw_intent_ts,
};
use crate::{
  engine::{EngineCtx, SidecarKeyReconcileReq, SidecarKind, SidecarReconcileReq},
  tier2::HnswUsageKv,
};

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
    let vector_li: Vec<(ColId, Vec<f32>)> = col_pos_li
      .iter()
      .filter_map(|(col_id, ord)| match img.val_li.get(*ord) {
        Some(OwnedDatum::Vector(vector)) => Some((*col_id, vector.clone())),
        _ => None,
      })
      .collect();
    let entry_li: Vec<(HnswKey, ColId)> = tier2
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == table_id)
      .map(|(key, entry)| (*key, entry.col_id))
      .collect();
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    let owner = self.bridge.auth.user_id.map(UserId::get);
    for (key, col_id) in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        buffer.borrow_mut().push(HnswPending {
          key,
          handle: old_handle.clone(),
          action: HnswAction::Tombstone,
          owner,
          seq: 0,
        });
      }
      let action = match event {
        DmlEvent::Delete => Some(HnswAction::Tombstone),
        DmlEvent::Insert => vector_li
          .iter()
          .find(|(col, _)| *col == col_id)
          .map(|(_, vector)| HnswAction::Put(vector.clone())),
        // Clearing the vector removes the row from the graph without deleting
        // the row itself.
        DmlEvent::Update => Some(
          vector_li
            .iter()
            .find(|(col, _)| *col == col_id)
            .map_or(HnswAction::Tombstone, |(_, vector)| {
              HnswAction::Put(vector.clone())
            }),
        ),
      };
      if let Some(action) = action {
        buffer.borrow_mut().push(HnswPending {
          key,
          handle: handle.clone(),
          action,
          owner,
          seq: 0,
        });
      }
    }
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
        let calibrated = if entry.calibrated {
          true
        } else {
          let present = engine
            .sidecar_marker_present(&prefix, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          entry.calibrated = present;
          present
        };
        if calibrated {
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
        } else {
          engine
            .reconcile_sidecar_usage(SidecarReconcileReq {
              kind: SidecarKind::Hnsw,
              prefix: &prefix,
              owner: group_owner,
              org_id: usage.org_id,
              db_id: usage.db_id,
              commit_ts: usage.commit_ts,
              budget,
            })
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          entry.calibrated = true;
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
fn group_pending_li(pending_li: Vec<HnswPending>) -> Vec<HnswGroup> {
  let mut group_li: Vec<HnswGroup> = Vec::new();
  for pending in pending_li {
    match group_li.iter_mut().find(|group| group.key == pending.key) {
      Some(group) => group.pending_li.push(pending),
      None => group_li.push(HnswGroup {
        key: pending.key,
        pending_li: vec![pending],
      }),
    }
  }
  group_li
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
  let mut final_li: Vec<&HnswPending> = Vec::with_capacity(group.pending_li.len());
  for pending in &group.pending_li {
    match final_li
      .iter_mut()
      .find(|item| item.handle == pending.handle)
    {
      Some(slot) => *slot = pending,
      None => final_li.push(pending),
    }
  }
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
  while index.flush_delta(usize::MAX, budget).await? > 0 {}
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
