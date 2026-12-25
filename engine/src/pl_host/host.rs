//! Live `RoutineHostSpi` implementation over the session transaction.

use core::{
  cell::{Cell, OnceCell, RefCell},
  mem::replace,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OwnedDatum, RoleId, TableId, TimeoutBudget};
use anydb_catalog::TableMeta;
use anydb_expr::EvalEffect;
use anydb_pg_binder::bind_sql;
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;
use anydb_pg_parser::{Stmt as PgStmt, parse as parse_pg};
use anydb_pg_plpgsql::{Error as PlError, NoticeLevel, Result as PlResult};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{GucWrite, SequenceState};
use anydb_plan::{BindContext, PlanIr, RoleContext, StmtKind, TableSnapshot};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{Diagnostic, HostOp, Result as VmResult, RoutineHostSpi};
use anydb_store::{IsolationLevel, SqlTxn};
use hio_sync::{AbortToken, Mutex};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, hash64};
use wsieve::WSieve;

use super::{
  EmbedCursor, EmbedRowEval, RoutineTrampoline, RowEvalHost, SqlOutcome,
  util::{bind_context, column_desc, is_pl_utility_ddl, pl_diag, vm_error},
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx, OrgId},
  plugin_txn::PluginTxnState,
  sql::{
    ddl::{PluginDdl, is_subtxn_ddl_safe, try_exec_ddl},
    dml_host::{FkRefCache, HnswBuffer, run_dml},
    exec_bridge::{
      BridgeCtx, StreamInit, TransitionTableMap, check_plan_table_priv_with_transition,
      execute_query_plan_rc, prepare_query_stream_rc,
    },
    plane::{IndexOverlay, IndexOverlayHandle},
  },
  tier2::{AfterTriggerState, GinPending, SetConstraintsReq, SharedTransitionSource},
};

mod eval;
mod exec;
pub(super) mod sp_mark;
mod spi;

pub(in crate::pl_host) const PLAN_CACHE_CAP: usize = 256;
pub(in crate::pl_host) const PLAN_CACHE_BYTE_CAP: usize = 4 * 1024 * 1024;

/// Prepared plan handle returned through [`RoutineHostSpi::prepare`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EmbedPlanHandle {
  pub(in crate::pl_host) sql_hash: u64,
  pub(in crate::pl_host) id: u64,
}

#[derive(Clone)]
pub(in crate::pl_host) enum CachedPlanKind {
  Bound(Rc<PlanIr>),
  SqlText(String),
}

pub(in crate::pl_host) struct CachedPlan {
  pub(in crate::pl_host) id: u64,
  pub(in crate::pl_host) sql: String,
  pub(in crate::pl_host) kind: CachedPlanKind,
}

pub(in crate::pl_host) type HostPlanCache = WSieve<u64, CachedPlan>;

/// Inputs copied from one session or bridge context to build a live host.
pub(crate) struct HostReq<B: KvStore + Clone + 'static> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: SessionIdentity,
  pub(crate) login_role_name: String,
  pub(crate) bypass_rls: bool,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(crate) gin_pending: Rc<RefCell<GinPending>>,
  pub(crate) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  pub(crate) fk_ref_cache: Rc<RefCell<FkRefCache>>,
  /// Whether the caller runs inside a client `BEGIN` block.
  pub(crate) explicit_txn: bool,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) guc: HashMap<String, String>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) effect: Rc<RefCell<EvalEffect>>,
  pub(crate) listening_channel_li: Vec<String>,
  pub(crate) backend_pid: i32,
  pub(crate) tier2_id: u64,
  pub(crate) stmt_now_micro: i64,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: AbortToken,
  pub(crate) lock_timeout_ms: u64,
  pub(crate) isolation: IsolationLevel,
  pub(crate) txn_start_ts: u64,
  pub(crate) overlay_empty: bool,
  pub(crate) after_trigger: Rc<RefCell<AfterTriggerState>>,
  pub(crate) plugin_txn: Option<Rc<RefCell<PluginTxnState>>>,
  pub(crate) index_overlay: Option<IndexOverlayHandle>,
  pub(crate) trampoline: RoutineTrampoline,
}

impl<B: KvStore + Clone + 'static> HostReq<B> {
  /// Copies the live execution inputs of one bridge context.
  pub(crate) fn from_bridge(ctx: &BridgeCtx<'_, B>) -> Option<Self> {
    Some(Self {
      engine: Rc::clone(&ctx.engine_rc),
      auth: ctx.auth_clone.clone(),
      login_role_name: ctx.login_role_name.to_owned(),
      bypass_rls: ctx.bypass_rls,
      catalog: ctx.catalog.clone()?,
      txn: Rc::clone(&ctx.txn),
      gin_pending: Rc::clone(&ctx.gin_pending),
      hnsw_pending: Rc::clone(&ctx.hnsw_pending),
      fk_ref_cache: Rc::clone(&ctx.fk_ref_cache),
      explicit_txn: ctx.explicit_txn,
      sequence: Rc::clone(&ctx.sequence),
      guc: ctx.guc.clone(),
      guc_update_li: Rc::clone(&ctx.guc_update_li),
      effect: Rc::clone(&ctx.effect),
      listening_channel_li: ctx.listening_channel_li.clone(),
      backend_pid: ctx.backend_pid,
      tier2_id: ctx.tier2_id,
      stmt_now_micro: ctx.stmt_now_micro,
      budget: ctx.budget,
      abort: ctx.abort.clone(),
      lock_timeout_ms: ctx.lock_timeout_ms,
      isolation: IsolationLevel::ReadCommitted,
      txn_start_ts: ctx.txn_start_ts,
      overlay_empty: ctx.overlay_empty,
      after_trigger: Rc::clone(&ctx.after_trigger),
      plugin_txn: None,
      index_overlay: None,
      trampoline: ctx.trampoline.clone(),
    })
  }
}

/// Owned bridge snapshot passed into trampoline-scheduled futures so sub-frames
/// never borrow `&EmbedRoutineHost<B>` or `&BridgeCtx<'_, B>` across `.await`.
pub(crate) struct OwnedBridge<B: KvStore + Clone + 'static> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: SessionIdentity,
  pub(crate) login_role_name: Rc<str>,
  pub(crate) bypass_rls: bool,
  pub(crate) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(crate) overlay_empty: bool,
  pub(crate) explicit_txn: bool,
  pub(crate) txn_start_ts: u64,
  pub(crate) stmt_now_micro: i64,
  pub(crate) gin_pending: Rc<RefCell<GinPending>>,
  pub(crate) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  pub(crate) fk_ref_cache: Rc<RefCell<FkRefCache>>,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) transition_table_map: Option<Rc<TransitionTableMap>>,
  pub(crate) after_trigger: Rc<RefCell<AfterTriggerState>>,
  pub(crate) guc: HashMap<String, String>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) lock_timeout_ms: u64,
  pub(crate) abort: AbortToken,
  pub(crate) backend_pid: i32,
  pub(crate) effect: Rc<RefCell<EvalEffect>>,
  pub(crate) listening_channel_li: Vec<String>,
  pub(crate) tier2_id: u64,
  pub(crate) plugin_txn: Rc<RefCell<PluginTxnState>>,
  pub(crate) index_overlay: IndexOverlayHandle,
  pub(crate) trampoline: RoutineTrampoline,
}

impl<B: KvStore + Clone + 'static> OwnedBridge<B> {
  /// Borrows this owned snapshot as a short-lived execution bridge inside one
  /// trampoline frame.
  pub(crate) fn as_bridge(&self) -> BridgeCtx<'_, B> {
    BridgeCtx {
      engine: self.engine.as_ref(),
      engine_rc: Rc::clone(&self.engine),
      auth: &self.auth,
      auth_clone: self.auth.clone(),
      login_role_name: &self.login_role_name,
      bypass_rls: self.bypass_rls,
      txn: Rc::clone(&self.txn),
      static_rel_txn: None,
      overlay_empty: self.overlay_empty,
      // A routine inherits the caller's transaction state, so an HNSW write
      // nested through a function or trigger is rejected in an explicit block.
      explicit_txn: self.explicit_txn,
      txn_start_ts: self.txn_start_ts,
      stmt_now_micro: self.stmt_now_micro,
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.fk_ref_cache),
      sequence: Rc::clone(&self.sequence),
      gin_pushdown_ok: false,
      catalog: Some(Rc::clone(&self.catalog)),
      transition_table_map: self.transition_table_map.clone(),
      after_trigger: Rc::clone(&self.after_trigger),
      guc: &self.guc,
      guc_update_li: Rc::clone(&self.guc_update_li),
      budget: self.budget,
      lock_timeout_ms: self.lock_timeout_ms,
      abort: &self.abort,
      backend_pid: self.backend_pid,
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&self.effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.listening_channel_li.clone(),
      tier2_id: self.tier2_id,
      trampoline: self.trampoline.clone(),
    }
  }
}

pub(crate) type SharedNoticeLi = Rc<RefCell<Vec<(NoticeLevel, String)>>>;
pub(crate) type TransitionBinding = (TableMeta, Rc<SharedTransitionSource>);
pub(crate) type SharedTransitionMap = Rc<RefCell<HashMap<String, TransitionBinding>>>;

/// Live PL/pgSQL, trigger and SQL-routine execution host.
///
/// Mutable host state sits behind `Rc<RefCell<_>>` / `Rc<Cell<_>>` so nested
/// trigger and SQL frames pushed onto [`Self::trampoline`] can own a cheap
/// `Clone` handle without borrowing `&mut self` across `.await`.
#[derive(Clone)]
pub(crate) struct EmbedRoutineHost<B: KvStore + Clone + 'static> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: Rc<RefCell<SessionIdentity>>,
  pub(crate) login_role_name: Rc<str>,
  pub(crate) bypass_rls: Rc<Cell<bool>>,
  pub(crate) base_catalog: Rc<RefCell<Rc<EmbedCatalog>>>,
  pub(crate) catalog: Rc<RefCell<Rc<EmbedCatalog>>>,
  pub(crate) bind_ctx: Rc<RefCell<BindContext<PgDialect>>>,
  pub(crate) role_ctx: Rc<Cell<RoleContext>>,
  pub(crate) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(crate) gin_pending: Rc<RefCell<GinPending>>,
  pub(crate) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  pub(crate) fk_ref_cache: Rc<RefCell<FkRefCache>>,
  /// Whether the caller runs inside a client `BEGIN` block.
  pub(crate) explicit_txn: bool,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) guc: Rc<RefCell<HashMap<String, String>>>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) effect: Rc<RefCell<EvalEffect>>,
  pub(crate) listening_channel_li: Rc<RefCell<Vec<String>>>,
  pub(crate) backend_pid: i32,
  pub(crate) tier2_id: u64,
  pub(crate) stmt_now_micro: i64,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: AbortToken,
  pub(crate) lock_timeout_ms: u64,
  pub(crate) isolation: IsolationLevel,
  /// Statement timestamp at host construction, forwarded to every bridge.
  pub(crate) txn_start_ts: u64,
  pub(crate) overlay_empty: bool,
  pub(crate) notice_li: SharedNoticeLi,
  pub(crate) savepoint_li: Rc<RefCell<Vec<sp_mark::SpMark>>>,
  pub(crate) next_sp_id: Rc<Cell<u32>>,
  pub(crate) txn_ended: Rc<Cell<bool>>,
  /// Whether any utility DDL executed through this host invalidated cached snapshots.
  pub(crate) ddl_changed: Rc<Cell<bool>>,
  /// Transition tables mounted by the active trigger invocation.
  pub(crate) transition_map: SharedTransitionMap,
  pub(crate) transition_table_map: Rc<RefCell<Option<Rc<TransitionTableMap>>>>,
  pub(crate) next_transition_id: Rc<Cell<u64>>,
  pub(crate) after_trigger: Rc<RefCell<AfterTriggerState>>,
  pub(crate) plugin_txn: Rc<RefCell<PluginTxnState>>,
  pub(crate) index_overlay: IndexOverlayHandle,
  pub(in crate::pl_host) plan_cache: Rc<RefCell<Option<HostPlanCache>>>,
  pub(crate) next_plan_id: Rc<Cell<u64>>,
  pub(crate) row_eval: Rc<RefCell<EmbedRowEval<B>>>,
  pub(crate) trampoline: RoutineTrampoline,
  pub(crate) call_depth: Rc<Cell<usize>>,
}

impl<B: KvStore + Clone + 'static> EmbedRoutineHost<B> {
  /// Builds a host over one live session transaction.
  pub(crate) fn new(req: HostReq<B>) -> Self {
    let bind_ctx = bind_context(&req.auth, &req.guc);
    let role_ctx = RoleContext {
      role_id: RoleId::new(req.auth.principal_id.get()),
      is_superuser: req.auth.is_superuser,
      bypass_rls: req.bypass_rls,
      cap_mask: if req.auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    let row_eval = EmbedRowEval::new(RowEvalHost {
      engine: Rc::clone(&req.engine),
      auth: req.auth.clone(),
      bypass_rls: req.bypass_rls,
      catalog: Rc::clone(&req.catalog),
      sequence: Rc::clone(&req.sequence),
      guc: req.guc.clone(),
      guc_update_li: Some(Rc::clone(&req.guc_update_li)),
      listening_channel_li: req.listening_channel_li.clone(),
      backend_pid: req.backend_pid,
      now_micro: req.stmt_now_micro,
      budget: req.budget,
      abort: Some(req.abort.clone()),
    });
    let plugin_txn = req.plugin_txn.unwrap_or_else(|| {
      let scope = req.engine.plugin_scope(
        OrgId::new(req.auth.tenant_id.get()),
        DatabaseId::new(req.auth.db_id.get()),
      );
      Rc::new(RefCell::new(PluginTxnState::new(scope)))
    });
    let index_overlay = req
      .index_overlay
      .unwrap_or_else(|| Rc::new(RefCell::new(IndexOverlay::default())));
    Self {
      engine: req.engine,
      auth: Rc::new(RefCell::new(req.auth)),
      login_role_name: Rc::from(req.login_role_name),
      bypass_rls: Rc::new(Cell::new(req.bypass_rls)),
      base_catalog: Rc::new(RefCell::new(Rc::clone(&req.catalog))),
      catalog: Rc::new(RefCell::new(req.catalog)),
      bind_ctx: Rc::new(RefCell::new(bind_ctx)),
      role_ctx: Rc::new(Cell::new(role_ctx)),
      txn: req.txn,
      gin_pending: req.gin_pending,
      hnsw_pending: req.hnsw_pending,
      fk_ref_cache: req.fk_ref_cache,
      explicit_txn: req.explicit_txn,
      sequence: req.sequence,
      guc: Rc::new(RefCell::new(req.guc)),
      guc_update_li: req.guc_update_li,
      effect: req.effect,
      listening_channel_li: Rc::new(RefCell::new(req.listening_channel_li)),
      backend_pid: req.backend_pid,
      tier2_id: req.tier2_id,
      stmt_now_micro: req.stmt_now_micro,
      budget: req.budget,
      abort: req.abort,
      lock_timeout_ms: req.lock_timeout_ms,
      isolation: req.isolation,
      txn_start_ts: req.txn_start_ts,
      overlay_empty: req.overlay_empty,
      notice_li: Rc::new(RefCell::new(Vec::new())),
      savepoint_li: Rc::new(RefCell::new(Vec::new())),
      next_sp_id: Rc::new(Cell::new(0)),
      txn_ended: Rc::new(Cell::new(false)),
      ddl_changed: Rc::new(Cell::new(false)),
      transition_map: Rc::new(RefCell::new(HashMap::new())),
      transition_table_map: Rc::new(RefCell::new(None)),
      next_transition_id: Rc::new(Cell::new(u64::MAX - 1)),
      after_trigger: req.after_trigger,
      plugin_txn,
      index_overlay,
      plan_cache: Rc::new(RefCell::new(None)),
      next_plan_id: Rc::new(Cell::new(1)),
      row_eval: Rc::new(RefCell::new(row_eval)),
      trampoline: req.trampoline,
      call_depth: Rc::new(Cell::new(1)),
    }
  }

  pub(in crate::pl_host) fn clear_plan_cache(&self) {
    if let Some(cache) = self.plan_cache.borrow_mut().as_mut() {
      cache.clear();
    }
  }

  /// Swaps the execution identity of this host, keeping the session state.
  /// A `SECURITY DEFINER` trigger routine runs under this identity and the
  /// caller must restore the invoker afterwards, including on failure.
  /// Row-security predicates are frozen into the plan at bind time, so cached
  /// plans belong to the identity that bound them; keeping them across a
  /// switch would let an invoker statement reuse a definer plan.
  pub(crate) fn switch_identity(&self, auth: &SessionIdentity, bypass_rls: bool) {
    *self.auth.borrow_mut() = auth.clone();
    self.bypass_rls.set(bypass_rls);
    self.clear_plan_cache();
    let guc = self.guc.borrow().clone();
    *self.bind_ctx.borrow_mut() = bind_context(auth, &guc);
    self.role_ctx.set(RoleContext {
      role_id: RoleId::new(auth.principal_id.get()),
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask: if auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    });
    let catalog = Rc::clone(&self.catalog.borrow());
    let listening_channel_li = self.listening_channel_li.borrow().clone();
    *self.row_eval.borrow_mut() = EmbedRowEval::new(RowEvalHost {
      engine: Rc::clone(&self.engine),
      auth: auth.clone(),
      bypass_rls,
      catalog,
      sequence: Rc::clone(&self.sequence),
      guc,
      guc_update_li: Some(Rc::clone(&self.guc_update_li)),
      listening_channel_li,
      backend_pid: self.backend_pid,
      now_micro: self.stmt_now_micro,
      budget: self.budget,
      abort: Some(self.abort.clone()),
    });
  }

  /// Clones an owned execution snapshot for trampoline-scheduled sub-frames.
  pub(crate) fn owned_bridge(&self) -> OwnedBridge<B> {
    OwnedBridge {
      engine: Rc::clone(&self.engine),
      auth: self.auth.borrow().clone(),
      login_role_name: Rc::clone(&self.login_role_name),
      bypass_rls: self.bypass_rls.get(),
      txn: Rc::clone(&self.txn),
      overlay_empty: self.overlay_empty,
      explicit_txn: self.explicit_txn,
      txn_start_ts: self.txn_start_ts,
      stmt_now_micro: self.stmt_now_micro,
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.fk_ref_cache),
      sequence: Rc::clone(&self.sequence),
      catalog: Rc::clone(&self.catalog.borrow()),
      transition_table_map: self.transition_table_map.borrow().clone(),
      after_trigger: Rc::clone(&self.after_trigger),
      guc: self.guc.borrow().clone(),
      guc_update_li: Rc::clone(&self.guc_update_li),
      budget: self.budget,
      lock_timeout_ms: self.lock_timeout_ms,
      abort: self.abort.clone(),
      backend_pid: self.backend_pid,
      effect: Rc::clone(&self.effect),
      listening_channel_li: self.listening_channel_li.borrow().clone(),
      tier2_id: self.tier2_id,
      plugin_txn: Rc::clone(&self.plugin_txn),
      index_overlay: Rc::clone(&self.index_overlay),
      trampoline: self.trampoline.clone(),
    }
  }

  /// Refreshes the bound catalog after a DDL statement.
  pub(crate) fn refresh_catalog(&self, catalog: Rc<EmbedCatalog>) {
    *self.base_catalog.borrow_mut() = catalog;
    self.rebuild_transition_catalog();
    self.clear_plan_cache();
  }
}
