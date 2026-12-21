//! HNSW graph mutations staged until the owning transaction commits.

use core::{cell::Cell, mem::take};

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::{IndexKind, TableMeta};
use anydb_index::Handle;
use anydb_kv::KvClient;
use anydb_store::SqlTxn;

use crate::tier2::Tier2State;

mod apply;
mod encode;
mod intent;

pub(crate) use apply::{clear_hnsw_intent_li, flush_hnsw};
use encode::{encode_marker_key, encode_marker_version};
pub(crate) use intent::replay_hnsw_intent_li;

/// Per-row allocation overhead added to the intent payload width.
const HNSW_INTENT_ROW_OVERHEAD: usize = 256;

/// `(table_id, index_id)` key of one registered HNSW index.
type HnswKey = (u64, u64);

/// One staged marker reference of a `(table, index)` pair and row handle.
pub(crate) struct HnswPending {
  key: HnswKey,
  handle: Handle,
}

/// Row event staged against every HNSW index of one table.
pub(crate) struct HnswRowStage<'a> {
  pub(crate) table_id: u64,
  pub(crate) handle: &'a Handle,
  pub(crate) old_handle: Option<&'a Handle>,
}

/// Scope attributed to one HNSW graph mutation flush.
#[derive(Clone, Copy)]
pub(crate) struct HnswUsageCtx {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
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
  pub(crate) fn stage_row_for_table(&mut self, table: &TableMeta, stage: HnswRowStage<'_>) {
    let entry_li: Vec<HnswKey> = table
      .index_li
      .iter()
      .filter(|index| matches!(index.kind, IndexKind::Hnsw { .. }) && index.state.maintains_write())
      .map(|index| (table.table_id.get(), index.index_id.get()))
      .collect();
    self.stage_keys(entry_li, stage);
  }

  /// Stages against the registered runtime entries of one table.
  pub(crate) fn stage_row<B: KvClient>(&mut self, tier2: &Tier2State<B>, stage: HnswRowStage<'_>) {
    let entry_li: Vec<HnswKey> = tier2
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == stage.table_id)
      .map(|(key, _)| *key)
      .collect();
    self.stage_keys(entry_li, stage);
  }

  /// Stages one row event against a resolved list of HNSW index keys.
  fn stage_keys(&mut self, entry_li: Vec<HnswKey>, stage: HnswRowStage<'_>) {
    let HnswRowStage {
      table_id: _,
      handle,
      old_handle,
    } = stage;
    for key in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        self.push(HnswPending {
          key,
          handle: old_handle.clone(),
        });
      }
      // Every non-delete row event synchronizes the current main row, so a
      // delete marker and a vector marker share this single path.
      self.push(HnswPending {
        key,
        handle: handle.clone(),
      });
    }
  }

  /// Stages one mutation.
  #[inline]
  pub(crate) fn push(&mut self, pending: HnswPending) {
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
    self.early.set(false);
    take(&mut self.op_li)
  }

  /// Writes a pending sync marker of every staged row into `txn`.
  ///
  /// The marker is keyed by the index generation and the complete row handle
  /// and carries the transaction version as its value. The graph itself cannot
  /// join the SQL transaction, so the marker commits with the base row and lets
  /// the post-commit flush or recovery synchronize from the current main row.
  pub(crate) fn stage_intent_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    org_id: OrgId,
    db_id: DatabaseId,
    start_ts: u64,
  ) -> Result<(), anydb_store::Error> {
    let version = encode_marker_version(start_ts);
    for pending in &self.op_li {
      let key = encode_marker_key(org_id.get(), db_id.get(), pending.key, &pending.handle);
      self.note_intent_byte(&key, &version);
      txn.put(&key, &version)?;
    }
    Ok(())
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
    let version = encode_marker_version(start_ts);
    for pending in &tail {
      let key = encode_marker_key(org_id.get(), db_id.get(), pending.key, &pending.handle);
      self.note_intent_byte(&key, &version);
      txn.put(&key, &version)?;
    }
    self.early.set(true);
    Ok(tail.len())
  }
}

#[cfg(test)]
mod tests {
  use anydb_base::{DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
  use anydb_catalog::{IndexKind, IndexMeta, IndexState, ReplicaIdentity};

  use super::*;

  fn table_with_indexes() -> TableMeta {
    let hnsw = |index_id: u64, state: IndexState| {
      let mut index = IndexMeta::new(IndexId::new(index_id), "h", index_id as u32, Vec::new())
        .with_kind(IndexKind::Hnsw { raw: Vec::new() });
      index.state = state;
      index
    };
    let mut btree = IndexMeta::new(IndexId::new(11), "b", 11, Vec::new());
    btree.state = IndexState::Public;
    TableMeta {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
      table_id: TableId::new(4),
      name: "t".into(),
      pg_oid: 100,
      phys_table_id: 1024,
      scope_id: None,
      temporary: false,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li: Vec::new(),
      constraint_li: Vec::new(),
      foreign_key_li: Vec::new(),
      index_li: vec![
        hnsw(7, IndexState::Public),
        hnsw(8, IndexState::WriteReorg),
        hnsw(9, IndexState::DeleteOnly),
        hnsw(10, IndexState::Absent),
        btree,
      ],
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    }
  }

  #[test]
  fn stage_row_for_table_uses_write_maintained_hnsw_metadata() {
    let table = table_with_indexes();
    let mut buffer = HnswBuffer::default();
    let handle = Handle::Int(1);
    buffer.stage_row_for_table(
      &table,
      HnswRowStage {
        table_id: table.table_id.get(),
        handle: &handle,
        old_handle: None,
      },
    );
    let key_li: Vec<HnswKey> = buffer.op_li.iter().map(|pending| pending.key).collect();
    assert_eq!(key_li, vec![(4, 7), (4, 8)]);

    let old_handle = Handle::Int(2);
    buffer.stage_row_for_table(
      &table,
      HnswRowStage {
        table_id: table.table_id.get(),
        handle: &handle,
        old_handle: Some(&old_handle),
      },
    );
    assert_eq!(buffer.len(), 6);
  }
}
