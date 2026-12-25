//! Execution context, query compilation and scan DAG planning.

use core::{
  cell::{Cell, OnceCell},
  mem::size_of,
};
use std::{env, fs, path::PathBuf, rc::Rc};

use anydb_base::{MemTracker, core_mem_tracker_or_init, next_mem_query_id};
use anydb_pg_sysview::{GucWrite, SequenceState};
use anydb_plan::{CatalogView, opt::ReorderReport};
use anydb_spi_kv::KvStore;
use anydb_store::KvRelTxn;

use super::{
  prelude::*,
  sql_srf::{SqlSrfMap, eval_sql_srf_map},
  *,
};
use crate::{
  engine::{EmbedCatalog, SequenceEvalGuard},
  pl_host::{EmbedRoutineHost, HostReq, RoutineTrampoline, SpiCache},
  sql::dml_host::{FkRefCache, HnswBuffer, MIN_WORK_MEM, run_dml_cte},
  static_rel::StaticScanMap,
};

/// System-view host used by standalone routine evaluation.
pub(crate) type PgHost<B> = SysEvalHost<PgHostProvider<B>>;
/// System-view host provider used by one compiled statement.
pub(crate) type PgQueryHost<B> = SysEvalHost<PgQueryProvider<B>>;
/// Mounted trigger transition tables keyed by their synthetic [`TableId`].
pub(crate) type TransitionTableMap = HashMap<TableId, (TableMeta, Rc<SharedTransitionSource>)>;

/// Session GUC assignments staged by plugin and `set_config` calls.
pub(crate) type GucUpdateLi = Rc<RefCell<Vec<GucWrite>>>;
pub(crate) type StaticRelTxnHandle<B> = Rc<Mutex<Option<KvRelTxn<B>>>>;

/// Shared execution inputs passed from the session into query compilation.
pub(crate) struct BridgeCtx<'a, B: KvStore + Clone + 'static> {
  pub engine: &'a EngineCtx<B>,
  /// Shared engine handle used to build detached routine hosts.
  pub engine_rc: Rc<EngineCtx<B>>,
  pub auth: &'a SessionIdentity,
  /// Owned identity snapshot used to build detached routine hosts.
  pub auth_clone: SessionIdentity,
  /// Immutable login role name exposed as `session_user` after `SET ROLE`.
  pub login_role_name: &'a str,
  pub bypass_rls: bool,
  pub txn: Rc<Mutex<SqlTxn<B>>>,
  pub static_rel_txn: Option<StaticRelTxnHandle<B>>,
  pub overlay_empty: bool,
  /// Whether the statement runs inside a client `BEGIN` block.
  ///
  /// A write whose index lives outside `SqlTxn`, such as HNSW, cannot be
  /// rolled back by the transaction and is therefore rejected in this mode.
  pub explicit_txn: bool,
  /// Snapshot timestamp pinned for this statement.
  ///
  /// `READ COMMITTED` uses the statement snapshot, while repeatable-read and
  /// serializable transactions carry their transaction snapshot. Local reads
  /// and pushed DAGs must both use this value.
  pub txn_start_ts: u64,
  /// Wall-clock timestamp captured once at statement entry, in microseconds.
  pub stmt_now_micro: i64,
  /// GIN mutations staged by the current transaction.
  pub gin_pending: Rc<RefCell<GinPending>>,
  /// HNSW graph mutations staged until the transaction commits.
  pub hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Transaction-scoped FK parent key cache.
  pub fk_ref_cache: Rc<RefCell<FkRefCache>>,
  /// Per-session sequence state for `nextval`, `setval`, and `currval`.
  pub sequence: Rc<RefCell<SequenceState>>,
  /// Whether the GIN index is consistent with this statement's snapshot.
  pub gin_pushdown_ok: bool,
  pub catalog: Option<Rc<EmbedCatalog>>,
  /// Mounted trigger transition tables visible inside routine/trigger queries.
  pub transition_table_map: Option<Rc<TransitionTableMap>>,
  /// Session/transaction `AFTER` trigger queues and `SET CONSTRAINTS` modes.
  pub after_trigger: Rc<RefCell<AfterTriggerState>>,
  pub guc: &'a HashMap<String, String>,
  /// Session GUC writes staged by plugins during this statement.
  pub guc_update_li: GucUpdateLi,
  pub budget: TimeoutBudget,
  /// Effective `lock_timeout` of the session, in milliseconds.
  ///
  /// The general statement budget leaves `lock_deadline` unset, so an advisory
  /// lock wait arms its own deadline from this value.
  pub lock_timeout_ms: u64,
  pub abort: &'a hio_sync::AbortToken,
  pub backend_pid: i32,
  /// Billing snapshot, built on the first system-view evaluation of a statement.
  pub usage_snapshot: OnceCell<UsageSnapshot>,
  /// Session collector for deferred `pg_notify` and `pg_sleep` effects.
  pub effect: Rc<RefCell<EvalEffect>>,
  /// Whether a fast-path commit hit the schema fence.
  ///
  /// The fast update path commits its own autocommit transaction, so it reports
  /// the fence hit to [`EmbedSqlSession`] through this shared flag.
  pub stale_schema: Cell<bool>,
  /// Active `LISTEN` channels of the owning session.
  ///
  /// `pg_listening_channels()` reads them through the system context, so the
  /// executor never has to reach back into the session.
  pub listening_channel_li: Vec<String>,
  /// Tier-2 session identifier owning `LISTEN` state.
  pub tier2_id: u64,
  /// In-poll heap trampoline shared across nested trigger and routine frames.
  pub trampoline: RoutineTrampoline,
}

impl<B: KvStore + Clone + 'static> BridgeCtx<'_, B> {
  /// Builds a live routine host over this bridge when a catalog is available.
  pub(crate) fn routine_host(&self) -> Option<EmbedRoutineHost<B>> {
    HostReq::<B>::from_bridge(self).map(EmbedRoutineHost::<B>::new)
  }

  pub fn table_meta(&self, table_id: TableId) -> PgResult<TableMeta> {
    let mut meta = table_meta_for(self.engine, self.auth, table_id)?;
    if let Some(catalog) = self.catalog.as_deref()
      && !catalog.is_shared
      && let Some(snap) = catalog.table_by_id(table_id)
    {
      let mut added = false;
      for idx in &snap.meta.index_li {
        if !meta
          .index_li
          .iter()
          .any(|live| live.index_id == idx.index_id)
        {
          meta.index_li.push(idx.clone());
          added = true;
        }
      }
      if added {
        meta.table_version = meta.table_version.max(snap.meta.table_version);
      }
    }
    Ok(meta)
  }
}
mod plan;
mod transition;

pub(crate) use plan::{
  FlatStreamOut, compile_plan_rc_with_spi, execute_query_plan, execute_query_plan_rc,
  execute_query_plan_with_cte, execute_select_into_flat_or_rows, prepare_exec_host,
  split_plan_leaves,
};
pub(crate) use transition::transition_scan_exec;

pub(crate) use super::ctx_key::pushdown_index_range;

/// Returns the default spill directory for executor operators, creating it once per core.
pub(crate) fn exec_spill_dir() -> PathBuf {
  thread_local! {
    static SPILL_DIR_READY: Cell<bool> = const { Cell::new(false) };
  }
  let dir = env::temp_dir().join("anydb-spill");
  SPILL_DIR_READY.with(|ready| {
    if !ready.get() {
      let _ = fs::create_dir_all(&dir);
      ready.set(true);
    }
  });
  dir
}

/// Builds a query-level [`MemTracker`] attached to the active core tracker.
pub(crate) fn exec_query_tracker(work_mem: usize) -> MemTracker {
  let core_limit = work_mem.saturating_mul(64).max(512 * 1024 * 1024);
  let core = core_mem_tracker_or_init(core_limit);
  let query_limit = work_mem.saturating_mul(4).max(work_mem);
  core.child_query(next_mem_query_id(), query_limit)
}

/// Session state and optimizer products passed to one plan compilation.
pub(super) struct PlanCompileCfg<B: KvStore + Clone + 'static> {
  /// Optional PL/SQL and system-view host.
  pub(super) sys_host: Option<Rc<PgQueryHost<B>>>,
  /// Rows already materialized by data-modifying CTEs.
  pub(super) cte_state: CteStateMap,
  /// GIN candidates and the conjuncts they fully cover.
  pub(super) gin: GinPushdown,
  /// Shared scan runtime counter sink, when the caller collects it.
  pub(super) scan_stat: Option<Rc<RefCell<ScanRuntimeStat>>>,
  /// Enclosing row stack when the plan is itself a correlated subquery.
  pub(super) outer: Option<OuterRowCell>,
  /// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
  pub(super) sql_srf: SqlSrfMap,
  /// Planner join-algorithm and runtime-filter decisions for this plan.
  pub(super) reorder_report: Option<Rc<ReorderReport>>,
  /// Preloaded `SYS_STATS` snapshot shared with secondary-index selection.
  pub(super) stats: Option<Rc<stats::LoadedStats>>,
  /// Preloaded native `anydb.*` static control-plane table scans.
  pub(super) static_scans: Option<Rc<StaticScanMap>>,
}

/// One executor pull result.
pub(super) type ChunkOutcome = Result<Option<DataChunk>, ExecError>;

/// Boxes one executor pull so the embedding session keeps a small debug stack frame.
///
/// `PhysExec::next_chunk` materialises a future of roughly 126 KiB because it
/// dispatches over every operator; constructing it inside the caller's async
/// state machine would reserve that much stack per poll. The helper creates and
/// boxes the future on its own frame, so callers only hold an 8-byte pointer.
#[inline(never)]
pub(super) fn next_chunk_fut<'a, B: KvStore + Clone + 'static>(
  exec: &'a mut PhysExec<B>,
  ctx: &'a mut ExecContext<PgDialect, PgQueryProvider<B>, B>,
) -> Pin<Box<impl Future<Output = ChunkOutcome> + 'a>> {
  Box::pin(exec.next_chunk(ctx))
}
