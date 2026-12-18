//! HNSW graph mutations staged until the owning transaction commits.

use core::{cell::Cell, mem::take};

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum};
use anydb_catalog::hnsw_intent_key;
use anydb_exec::DmlEvent;
use anydb_index::Handle;
use anydb_kv::KvClient;
use anydb_store::SqlTxn;
use anydb_trigger::RowImage;

use crate::tier2::Tier2State;

mod apply;
mod encode;
mod intent;

pub(crate) use apply::{clear_hnsw_intent_li, flush_hnsw};
use encode::encode_intent;
pub(crate) use intent::replay_hnsw_intent_li;

/// Per-row allocation overhead added to the intent payload width.
const HNSW_INTENT_ROW_OVERHEAD: usize = 256;

/// One HNSW graph mutation staged until the whole transaction succeeded.
pub(crate) enum HnswAction {
  Tombstone,
  Put(Vec<f32>),
}

/// `(table_id, index_id)` key of one registered HNSW index.
type HnswKey = (u64, u64);

/// One staged HNSW mutation of a `(table, index)` pair.
///
/// The node identifier is not derived on the synchronous staging path: a staged
/// mutation allocates its node through the persisted handle mapping only when it
/// is applied after the owning transaction commits.
pub(crate) struct HnswPending {
  key: HnswKey,
  handle: Handle,
  action: HnswAction,
  /// Session holder charged for newly created graph sidecar keys.
  owner: Option<u64>,
  /// Statement-order sequence assigned when the mutation was staged.
  seq: u64,
}

/// Row event staged against every HNSW index of one table.
pub(crate) struct HnswRowStage<'a> {
  pub(crate) table_id: u64,
  pub(crate) event: DmlEvent,
  pub(crate) handle: &'a Handle,
  pub(crate) old_handle: Option<&'a Handle>,
  pub(crate) img: &'a RowImage,
  pub(crate) col_pos_li: &'a [(ColId, usize)],
  pub(crate) owner: Option<u64>,
}

/// Scope and timestamp attributed to one HNSW graph sidecar reconciliation.
#[derive(Clone, Copy)]
pub(crate) struct HnswUsageCtx {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) owner: Option<u64>,
  pub(crate) commit_ts: u64,
}

/// Every staged mutation of one `(table, index)` pair, in statement order.
struct HnswGroup {
  key: HnswKey,
  pending_li: Vec<HnswPending>,
}

/// Transaction-local HNSW mutations.
///
/// The graph is written outside `SqlTxn`, so a mutation must not reach the KV
/// store before the top-level commit succeeds. The buffer mirrors
/// [`crate::tier2::GinPending`]: savepoints truncate it and rollback clears it.
#[derive(Default)]
pub(crate) struct HnswBuffer {
  /// Mutations in statement order.
  op_li: Vec<HnswPending>,
  /// Savepoint name and operation length at creation.
  savepoint_li: Vec<(String, usize)>,
  /// Next statement-order sequence number of this transaction.
  next_seq: u64,
  /// Whether any COPY batch staged intents before commit.
  early: Cell<bool>,
  /// Widest intent row staged by this transaction in bytes.
  intent_byte: Cell<usize>,
}

impl HnswBuffer {
  /// Stages the graph mutations of one row event against every HNSW index of
  /// the table.
  ///
  /// Shared by the main DML host and the inbound replication sink so both write
  /// the same nodes, tombstones and handle transitions.
  pub(crate) fn stage_row<B: KvClient>(
    &mut self,
    tier2: &Tier2State<B>,
    stage: HnswRowStage<'_>,
  ) {
    let HnswRowStage {
      table_id,
      event,
      handle,
      old_handle,
      img,
      col_pos_li,
      owner,
    } = stage;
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
    for (key, col_id) in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        self.push(HnswPending {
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
        self.push(HnswPending {
          key,
          handle: handle.clone(),
          action,
          owner,
          seq: 0,
        });
      }
    }
  }

  /// Stages one mutation.
  #[inline]
  pub(crate) fn push(&mut self, mut pending: HnswPending) {
    pending.seq = self.next_seq;
    self.next_seq = self.next_seq.saturating_add(1);
    self.op_li.push(pending);
  }

  /// Records a savepoint at the current mutation length.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations staged after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      let (_, mark) = self.savepoint_li[idx];
      self.op_li.truncate(mark);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation is staged.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Number of mutations staged in memory.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.op_li.len()
  }

  /// Drops every pending mutation without applying it.
  pub(crate) fn clear(&mut self) {
    self.clear_pending();
    self.savepoint_li.clear();
    self.next_seq = 0;
    self.early.set(false);
    self.intent_byte.set(0);
  }

  /// Records the width of one staged intent row as the transaction bound.
  fn note_intent_byte(&self, key: &[u8], raw: &[u8]) {
    let cost = key.len() + raw.len() + HNSW_INTENT_ROW_OVERHEAD;
    self.intent_byte.set(self.intent_byte.get().max(cost));
  }

  /// Drops the in-memory pending mutations while keeping transaction state.
  pub(crate) fn clear_pending(&mut self) {
    self.op_li.clear();
  }

  /// Whether an earlier COPY batch staged intent rows for this transaction.
  #[inline]
  pub(crate) fn has_early(&self) -> bool {
    self.early.get()
  }

  /// Takes every pending mutation, leaving the buffer empty.
  pub(crate) fn take(&mut self) -> Vec<HnswPending> {
    self.savepoint_li.clear();
    self.next_seq = 0;
    self.early.set(false);
    take(&mut self.op_li)
  }

  /// Writes a replayable intent row of every staged mutation into `txn`.
  ///
  /// The graph itself cannot join the SQL transaction, so the intent rows
  /// commit together with the base table and let recovery replay a mutation
  /// whose post-commit graph write was lost.
  pub(crate) fn stage_intent_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    org_id: OrgId,
    db_id: DatabaseId,
    start_ts: u64,
  ) -> Result<Vec<Vec<u8>>, anydb_store::Error> {
    let mut key_li = Vec::with_capacity(self.op_li.len());
    for pending in &self.op_li {
      let key = hnsw_intent_key(org_id.get(), db_id.get(), start_ts, pending.seq);
      let raw = encode_intent(pending)?;
      self.note_intent_byte(&key, &raw);
      txn.put(&key, &raw)?;
      key_li.push(key);
    }
    Ok(key_li)
  }

  /// Stages only mutations added after `start`, keeping them in the txn.
  ///
  /// Ops covered by an active savepoint stay in memory so a savepoint rollback
  /// cannot discard a mutation that preceded the savepoint. The commit path
  /// stages the remaining memory tail together with the intent rows.
  pub(crate) fn stage_tail_intent_li<B: KvClient>(
    &mut self,
    start: usize,
    txn: &mut SqlTxn<B>,
    org_id: OrgId,
    db_id: DatabaseId,
    start_ts: u64,
  ) -> Result<usize, anydb_store::Error> {
    if !self.savepoint_li.is_empty() {
      return Ok(0);
    }
    let start = start.min(self.op_li.len());
    let tail = self.op_li.split_off(start);
    for pending in &tail {
      let key = hnsw_intent_key(org_id.get(), db_id.get(), start_ts, pending.seq);
      let raw = encode_intent(pending)?;
      self.note_intent_byte(&key, &raw);
      txn.put(&key, &raw)?;
    }
    self.early.set(true);
    Ok(tail.len())
  }
}
