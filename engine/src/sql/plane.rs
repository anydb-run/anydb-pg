//! Cohesive state planes of one embedded SQL session.
//!
//! [`EmbedSqlSession`] groups its session state into these seven planes so
//! every field has one owner: identity, transaction, wire environment, GUC,
//! plan cache, rendered output and billing.

use core::{cell::RefCell, mem::take};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, SqlType, TableId, TimeoutBudget, TimeoutCfg, Tso};
use anydb_catalog::{SchemaFence, TableMeta};
use anydb_pg_proto::{FormatCode, TransactionStatus};
use anydb_pg_server::notify::NotifyBuffer;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::{IsolationLevel, KvRelTxn, SqlTxn};
use hio_sync::{Mutex, Notify};
use ihash::HashMap;

use super::{
  AfterTriggerState, CopyInPayload, CopyInState, CopyOutPayload, LocalGucUndo, MultiOut,
  PendingRoutine, Portal, Prepared, SqlCursor, copy_stream,
};
use crate::{
  RuntimeMetric,
  cluster::SessionCancel,
  engine::{EmbedCatalog, OrgId},
  plugin_txn::PluginTxnState,
  sql::dml_host::{FkRefCache, HnswBuffer},
  tier2::GinPending,
};

/// One staged in-transaction `CREATE INDEX` update kept private to `TxnPlane`.
#[derive(Clone)]
pub(crate) struct StagedIndexStep {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  /// Pre-transaction committed fences captured the first time a table is staged.
  pub(crate) base_fences: Vec<(TableId, SchemaFence)>,
  /// Updated descriptors produced by this statement.
  pub(crate) metas: Vec<TableMeta>,
}

/// Session-private overlay of uncommitted `CREATE INDEX` table descriptors.
///
/// Uncommitted index builds never mutate the shared `EngineCtx` catalog or
/// Tier-2 registries before `COMMIT`; savepoint and full rollbacks simply
/// truncate this private stack.
#[derive(Default)]
pub(crate) struct IndexOverlay {
  steps: Vec<StagedIndexStep>,
}

impl IndexOverlay {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.steps.is_empty()
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.steps.len()
  }

  #[inline]
  pub(crate) fn truncate(&mut self, mark: usize) {
    self.steps.truncate(mark);
  }

  #[inline]
  pub(crate) fn push(&mut self, step: StagedIndexStep) {
    self.steps.push(step);
  }

  #[inline]
  pub(crate) fn has_base_fence(&self, table_id: TableId) -> bool {
    self
      .steps
      .iter()
      .any(|step| step.base_fences.iter().any(|(id, _)| *id == table_id))
  }

  /// Returns the latest uncommitted descriptor for `(org_id, db_id, table_id)`, if any.
  pub(crate) fn table_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<&TableMeta> {
    self.steps.iter().rev().find_map(|step| {
      (step.org_id == org_id && step.db_id == db_id)
        .then(|| {
          step
            .metas
            .iter()
            .rev()
            .find(|meta| meta.table_id == table_id)
        })
        .flatten()
    })
  }

  /// Returns the newest staged descriptor per touched table in `(org_id, db_id)`.
  pub(crate) fn latest_metas(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<&TableMeta> {
    let mut seen: Vec<TableId> = Vec::new();
    let mut out = Vec::new();
    for step in self.steps.iter().rev() {
      if step.org_id != org_id || step.db_id != db_id {
        continue;
      }
      for meta in step.metas.iter().rev() {
        if !seen.contains(&meta.table_id) {
          seen.push(meta.table_id);
          out.push(meta);
        }
      }
    }
    out
  }

  /// Returns the earliest pre-transaction fence recorded for each touched table.
  pub(crate) fn base_fences(&self) -> Vec<(TableId, SchemaFence)> {
    let mut seen: Vec<TableId> = Vec::new();
    let mut out = Vec::new();
    for step in &self.steps {
      for &(table_id, fence) in &step.base_fences {
        if !seen.contains(&table_id) {
          seen.push(table_id);
          out.push((table_id, fence));
        }
      }
    }
    out
  }

  /// Returns all table identifiers staged in this transaction.
  pub(crate) fn staged_table_ids(&self) -> Vec<TableId> {
    let mut out = Vec::new();
    for step in &self.steps {
      for meta in &step.metas {
        if !out.contains(&meta.table_id) {
          out.push(meta.table_id);
        }
      }
    }
    out
  }

  /// Drains the final descriptor per `(org_id, db_id, table_id)` to publish after commit.
  pub(crate) fn take_final_metas(&mut self) -> Vec<(OrgId, DatabaseId, TableMeta)> {
    let steps = take(&mut self.steps);
    let mut seen: Vec<(OrgId, DatabaseId, TableId)> = Vec::new();
    let mut out = Vec::new();
    for step in steps.into_iter().rev() {
      let (org_id, db_id) = (step.org_id, step.db_id);
      for meta in step.metas.into_iter().rev() {
        let key = (org_id, db_id, meta.table_id);
        if !seen.contains(&key) {
          seen.push(key);
          out.push((org_id, db_id, meta));
        }
      }
    }
    out
  }
}

/// Shared session-local overlay handle passed only across the transaction/DDL boundary.
pub(crate) type IndexOverlayHandle = Rc<RefCell<IndexOverlay>>;

/// Effective and login identity of one session.
pub(super) struct IdentityPlane {
  /// Effective role of the running statements.
  pub(super) auth: SessionIdentity,
  /// Immutable login identity restored by `RESET ROLE` and `session_user`.
  pub(super) login_auth: SessionIdentity,
  /// Row-level security bypass privilege of the login role.
  pub(super) login_bypass_rls: bool,
  /// PostgreSQL row-level security bypass privilege of the effective role.
  pub(super) bypass_rls: bool,
}

/// Transaction state and the effects staged until its commit.
pub(super) struct TxnPlane<B: KvStore> {
  /// Shared handle of the open transaction, when one is running.
  pub(super) shared: Option<Rc<Mutex<SqlTxn<B>>>>,
  /// Open static control-plane relational transaction inside an explicit `BEGIN` block.
  pub(super) static_rel_txn: Rc<Mutex<Option<KvRelTxn<B>>>>,
  /// Wall-clock instant the transaction started.
  pub(super) start: Option<Instant>,
  /// Wire-visible transaction status.
  pub(super) state: TransactionStatus,
  /// Whether the open transaction belongs to a client `BEGIN` block.
  ///
  /// Extended-protocol `Sync` only closes the current pipeline for such a
  /// transaction; an implicit pipeline batch, by contrast, is committed or
  /// rolled back by that same `Sync`.
  pub(super) explicit: bool,
  /// Suppresses dispatch auto-commits while a PL routine flushes its queued
  /// DDL statements, so the whole routine commits or rolls back as one unit.
  pub(super) defer_autocommit: bool,
  /// Whether the last autocommit statement hit the schema fence.
  ///
  /// An idle session reloads the catalog and replays the statement once; an
  /// explicit transaction keeps the original `40001` error.
  pub(super) stale_schema_hit: bool,
  /// Whether the current transaction rejects writes.
  pub(super) read_only: bool,
  /// Un-bypassable session-level read-only hard lock set by embedding hosts.
  pub(super) force_read_only: bool,
  /// Isolation level applied to the next explicit transaction.
  pub(super) default_isolation: Option<IsolationLevel>,
  /// Statement budget of the current PG simple-query batch.
  pub(super) simple_batch_budget: TimeoutBudget,
  /// Notifications staged inside the current transaction.
  pub(super) notify_buf: NotifyBuffer,
  /// GIN mutations staged until the current transaction commits.
  pub(super) gin_pending: Rc<RefCell<GinPending>>,
  /// HNSW graph mutations staged until the current transaction commits.
  pub(super) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Transaction-scoped FK parent key existence and `KEY SHARE` lock cache.
  pub(super) fk_ref_cache: Rc<RefCell<FkRefCache>>,
  /// Transaction-scoped plugin undo log, present only inside `BEGIN`.
  pub(super) plugin_txn: Option<Rc<RefCell<PluginTxnState>>>,
  /// Registry/database-view undo marks of each open plugin savepoint.
  pub(super) plugin_savepoint_li: SavepointStack<usize>,
  /// Routine definitions staged until the current transaction commits.
  pub(super) pending_routine_li: Vec<PendingRoutine>,
  /// Pending-routine length at each open savepoint, keyed by savepoint name.
  pub(super) routine_savepoint_li: SavepointStack<usize>,
  /// Session-private staged descriptors from in-transaction `CREATE INDEX` statements.
  pub(super) index_overlay: IndexOverlayHandle,
  /// Staged overlay length at each open savepoint, keyed by savepoint name.
  pub(super) index_savepoint_li: SavepointStack<usize>,
  /// Session/transaction AFTER trigger and deferred constraint queue state.
  pub(super) after_trigger: Rc<RefCell<AfterTriggerState>>,
}

/// Name-indexed savepoint watermark stack following PostgreSQL nested
/// savepoint release and rollback-to truncation semantics.
#[derive(Debug, Clone)]
pub(crate) struct SavepointStack<T> {
  entries: Vec<(String, T)>,
}

impl<T> Default for SavepointStack<T> {
  fn default() -> Self {
    Self {
      entries: Vec::new(),
    }
  }
}

impl<T: Copy> SavepointStack<T> {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  #[inline]
  pub(crate) fn clear(&mut self) {
    self.entries.clear();
  }

  #[inline]
  pub(crate) fn push(&mut self, name: &str, mark: T) {
    self.entries.push((name.to_owned(), mark));
  }

  #[inline]
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(pos) = self.entries.iter().rposition(|(saved, _)| saved == name) {
      self.entries.truncate(pos);
    }
  }

  #[inline]
  pub(crate) fn rollback_to(&mut self, name: &str) -> Option<T> {
    let pos = self.entries.iter().rposition(|(saved, _)| saved == name)?;
    let mark = self.entries[pos].1;
    // PostgreSQL discards every savepoint established after the target.
    self.entries.truncate(pos + 1);
    Some(mark)
  }
}

/// Wire identity and the shared worker handles of one session.
pub(super) struct EnvPlane {
  /// Wall-clock timestamp fixed for the current statement, in microseconds.
  pub(super) stmt_now_micro: i64,
  /// Wire backend process id published by the server.
  pub(super) backend_pid: u32,
  pub(super) admitted: Tso,
  /// Tier-2 session identifier used for `LISTEN`/`NOTIFY` fan-out.
  pub(super) tier2_id: u64,
  /// Event-driven wake handle signalled by the Tier-2 notification fan-out.
  pub(super) notify_wake: Rc<Notify>,
  /// Worker counters shared with `/metrics`.
  pub(super) metric: Rc<RuntimeMetric>,
  /// Local cancel source registered in the node-level activity view.
  pub(super) cancel: Option<SessionCancel>,
  /// Per-session timeout configuration.
  pub(super) session_timeout: TimeoutCfg,
  /// Frontend protocol session has pending read-row folding disabled.
  pub(super) _reserved: (),
}

/// Session GUC values and their `SET LOCAL` undo log.
pub(super) struct GucPlane {
  /// Live session GUC values.
  pub(super) map: HashMap<String, String>,
  /// Construction defaults of `map`, omitted from dehydrated overlays.
  pub(super) baseline: HashMap<String, String>,
  /// Session state saved by `SET LOCAL`, restored when the transaction ends.
  pub(super) undo_li: Vec<LocalGucUndo>,
  /// Undo-log length at each open savepoint, keyed by savepoint name.
  pub(super) savepoint_li: SavepointStack<usize>,
  /// Whether `ON CONFLICT` may defer an identity allocation.
  pub(super) defer_autoid: bool,
}

/// Catalog snapshots, prepared statements, portals and cursors.
pub(super) struct PlanPlane<B: KvStore + Clone + 'static> {
  /// Epoch of the resident [`EmbedCatalog`] snapshot.
  pub(super) cached_epoch: u64,
  /// `_sys` org/role epoch observed when `cached_catalog` was captured.
  pub(super) cached_org_epoch: u64,
  /// Resident catalog snapshot, rebuilt when `cached_epoch` falls behind.
  pub(super) cached_catalog: Option<Rc<EmbedCatalog>>,
  /// Whether this session currently owns at least one temporary table.
  ///
  /// A session with temporary relations keeps its private temporary schema in
  /// the plan key; every other session strips the empty implicit temp prefix
  /// so equivalent OLTP plans still share one core cache entry.
  pub(super) has_temp_table: bool,
  /// Named prepared statements of the extended protocol.
  pub(super) prepared: HashMap<String, Prepared>,
  /// Named portals of the extended protocol.
  pub(super) portal: HashMap<String, Portal<B>>,
  /// Portal whose execution is currently driving the session, if any.
  pub(super) active_portal: RefCell<Option<String>>,
  /// SQL cursors opened by `DECLARE`.
  pub(super) cursor: HashMap<String, SqlCursor<B>>,
}

/// Column metadata and rendered rows of the running statement.
pub(super) struct OutputPlane<B: KvStore + Clone + 'static> {
  pub(super) col_name_li: Option<Rc<Vec<String>>>,
  pub(super) col_ty_li: Option<Rc<Vec<SqlType>>>,
  pub(super) col_tymod_li: Option<Rc<Vec<i32>>>,
  pub(super) col_fmt_li: Vec<FormatCode>,
  pub(super) out_row_li: Vec<Vec<Option<Vec<u8>>>>,
  pub(super) out_flat_buf: Vec<u8>,
  pub(super) out_flat_span_li: Vec<(u32, u32)>,
  pub(super) out_flat_row_cnt: usize,
  pub(super) out_flat_col_cnt: usize,
  pub(super) out_tag: String,
  pub(super) out_copy: Option<CopyOutPayload>,
  pub(super) out_copy_in: Option<CopyInPayload>,
  /// Active `COPY TO STDOUT` cursor pulled by the server.
  pub(super) copy_out_stream: Option<copy_stream::CopyOutStream<B>>,
  pub(super) copy_in_state: Option<CopyInState>,
  pub(super) out_suspended: bool,
  /// Outputs of the statements completed by the current simple query.
  pub(super) multi_out: Vec<MultiOut>,
}

/// Raw usage accumulation folded into the worker-local table.
pub(super) struct UsagePlane {
  /// Raw read rows not yet folded into the worker-local usage map.
  pub(super) pending_read_rows: u64,
  /// Statements completed since the last read-row fold.
  pub(super) stmt_since_flush: u16,
  /// Durable auto-increment reservations issued by this session.
  pub(super) auto_id_fetch_cnt: u64,
}

impl super::CachedPlanEntry {
  /// Approximate heap bytes owned by this compiled plan entry.
  pub(crate) fn heap_bytes(&self) -> usize {
    use core::mem::size_of;

    use anydb_base::TableId;
    use anydb_plan::plan_cache::plan_ir_heap_bytes;

    let col_name_bytes: usize = self.col_name_li.iter().map(String::capacity).sum();
    self
      .trimmed_sql
      .len()
      .saturating_add(plan_ir_heap_bytes(&self.plan))
      .saturating_add(col_name_bytes)
      .saturating_add(self.col_name_li.capacity() * size_of::<String>())
      .saturating_add(self.col_ty_li.capacity() * size_of::<SqlType>())
      .saturating_add(self.col_tymod_li.capacity() * size_of::<i32>())
      .saturating_add(self.inferred_param_li.capacity() * size_of::<u32>())
      .saturating_add(self.table_ver_li.capacity() * size_of::<(TableId, u64)>())
  }
}
