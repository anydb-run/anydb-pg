//! Cohesive state planes of one embedded SQL session.
//!
//! [`EmbedSqlSession`] groups its session state into these seven planes so
//! every field has one owner: identity, transaction, wire environment, GUC,
//! plan cache, rendered output and billing.

use core::cell::RefCell;
use std::{rc::Rc, time::Instant};

use anydb_base::{SqlType, TimeoutBudget, TimeoutCfg, Tso};
use anydb_pg_proto::{FormatCode, TransactionStatus};
use anydb_pg_server::notify::NotifyBuffer;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::{IsolationLevel, KvRelTxn, SqlTxn};
use hio_sync::{Mutex, Notify};
use ihash::HashMap;

use super::{
  AfterTriggerState, CopyInPayload, CopyInState, CopyOutPayload, EmbedTable, LocalGucUndo,
  MultiOut, PendingRoutine, Portal, Prepared, SqlCursor, copy_stream,
};
use crate::{
  RuntimeMetric,
  cluster::SessionCancel,
  engine::{EmbedCatalog, OrgId},
  plugin_txn::PluginTxnState,
  sql::dml_host::{FkRefCache, HnswBuffer},
  tier2::GinPending,
};

/// In-memory catalog and Tier-2 state snapshot captured before an in-transaction `CREATE INDEX`.
#[derive(Clone)]
pub(crate) struct PendingIndexUndo {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: anydb_base::DatabaseId,
  pub(crate) prev_tables: Vec<EmbedTable>,
  pub(crate) gin_drop: Option<(u64, String)>,
}

/// Shared per-transaction log of in-transaction index-DDL undo entries.
pub(crate) type IndexUndoLog = Rc<RefCell<Vec<PendingIndexUndo>>>;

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
  pub(super) plugin_savepoint_li: Vec<(String, usize)>,
  /// Routine definitions staged until the current transaction commits.
  pub(super) pending_routine_li: Vec<PendingRoutine>,
  /// Pending-routine length at each open savepoint, keyed by savepoint name.
  pub(super) routine_savepoint_li: Vec<(String, usize)>,
  /// In-memory catalog/Tier-2 updates from in-transaction `CREATE INDEX` statements.
  pub(super) index_undo_li: Rc<RefCell<Vec<PendingIndexUndo>>>,
  /// Index-undo length at each open savepoint, keyed by savepoint name.
  pub(super) index_savepoint_li: Vec<(String, usize)>,
  /// Session/transaction AFTER trigger and deferred constraint queue state.
  pub(super) after_trigger: Rc<RefCell<AfterTriggerState>>,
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
  pub(super) savepoint_li: Vec<(String, usize)>,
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
  /// Materialized SQL cursors opened by `DECLARE`.
  pub(super) cursor: HashMap<String, SqlCursor>,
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
