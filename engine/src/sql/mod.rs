//! Embedded SQL session over `anydb_pg_parser -> anydb_plan -> anydb_exec -> anydb_pg_sysview -> anydb_gen`.
//!
//! Data queries run through `PushdownSplitter + Compiler + PhysExec<B>`.
//! DML routes through the shared `anydb_exec` operators and the stateless
//! `DmlHostSpi`, which owns constraints, triggers, partition routing, partial
//! unique probes and GIN/HNSW maintenance. DDL mutates the `EngineCtx` catalog
//! while invalidating cached snapshots via `catalog_epoch` and cached plans
//! via per-table version vectors.

use anydb_base::DatabaseId;
use anydb_pg_parser::{CreateObject, Node};
use anydb_pg_proto::pg_error;

use crate::{
  catalog_store::{MetaKey, extension_object, live_routine_info, persist_c_func_row},
  cluster::{SessionActivity, SessionCancel, embedded_pid},
  engine,
};
#[cfg(feature = "cron")]
pub mod cron;
pub(crate) mod ddl;
pub use ddl::PgTenantDestroy;
pub(crate) mod dml_host;
#[doc(hidden)]
pub mod exec_bridge;
mod portal_stream;
mod repl_pub;
pub(crate) use tier2::SessionStmtTriggerReq;
pub(crate) mod usage_snapshot;
pub(crate) mod util;
use core::{
  cell::{OnceCell, RefCell},
  iter::once,
  mem::take,
  str::from_utf8,
  time::Duration,
};
use std::{borrow::Cow, rc::Rc, time::Instant};

pub(crate) use anydb_base::cold_pin as pinned;
use anydb_base::{
  ColId, Datum, EffectiveTimeout, Oid, OidMap, OrgId, OwnedDatum, PgDiag, RoleId, SchemaId,
  SqlType, TableId, TimeoutBudget, TimeoutCfg, TimeoutKind, Tso, UserId, now_us,
};
use anydb_catalog::{SchemaFence, TableMeta};
use anydb_exec::DataChunk;
use anydb_expr::{EvalCtx, EvalEffect, cast_datum};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{
  SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_parser::{CopyDirection, Expr, Parsed, Stmt, StmtId, parse};
use anydb_pg_plpgsql::{ExprAst as PlExprAst, Stmt as PlStmt};
use anydb_pg_proto::{
  BindReq, CLIENT_ENCODING, CopyOutStart, CopyOutStep, DATE_STYLE, DecodeBuf, ExecOutput,
  FieldDescription, FormatCode, GucDelta, GucSetting, INTEGER_DATETIMES, NotificationItem,
  PgResult, RowBatch, SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM,
  STANDARD_CONFORMING_STRINGS, SqlSessionSpi, StmtDescription, TIME_ZONE, TimeZoneSpec,
  TransactionStatus, decode_pg_array_binary_with, decode_pg_array_text, encode_datum_text,
  encode_datum_typed_tz,
};
use anydb_pg_repl::{SnapshotRecord, snapshot_key};
use anydb_pg_server::notify::{
  Notification, NotifyBuffer, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_pg_sysview::{GucWrite, ReplicationSlotMeta, SequenceState};
use anydb_plan::{
  BindContext, CatalogView, Error as PlanError, ForeignKey, PlanIr, PlanNode, PolicyMeta,
  RoleContext, StmtKind, plan_cache::normalize_sql, resolve_role_member, rls::Cmd as RlsCmd,
};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginScope;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxn, SqlTxnCfg, TxnOutcome};
use hio::{Either, select, spawn_local, try_current_driver};
use hio_exec::{sleep, timeout_at};
use hio_sync::{AbortToken, Mutex};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;
use plane::{EnvPlane, GucPlane, IdentityPlane, OutputPlane, PlanPlane, TxnPlane, UsagePlane};
use zmij::Buffer as ZmijBuffer;

use self::{
  ddl::{drop_session_temp_tables, try_exec_ddl},
  dml_host::{CopyInPayload, CopyOutPayload, HnswBuffer, HnswUsageCtx, run_dml},
  exec_bridge::{
    AnalyzeTarget, AutocommitSelectCtx, BridgeCtx, FastFence, FastFlatOut, PointSelectFastPlan,
    PointUpdateFastPlan, PortalStream, StreamInit, catalog_diag, check_plan_table_priv,
    engine_diag, execute_analyze, execute_explain, execute_point_select_autocommit,
    execute_point_select_fast, execute_point_update_fast, is_schema_fence_err, kv_diag,
    prepare_query_stream_rc, pull_portal_fut, store_diag,
  },
  repl_pub::try_exec_repl_pub_query,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx, SequenceEvalGuard},
  plugin_txn::{DbUndoOp, PluginTxnState},
  tier2::{AfterTriggerState, GinDocAllocator, GinOp, GinPending, GinWriteCtx, Tier2Error},
};

/// GUC controlling deferred identity allocation.
pub const ON_CONFLICT_DEFER_AUTOID: &str = "anydb.on_conflict_defer_autoid";
/// GUC holding the statement timeout.
pub const GUC_STMT: &str = "statement_timeout";
/// GUC holding the transaction timeout.
pub const GUC_TXN: &str = "transaction_timeout";
/// GUC holding the lock timeout.
pub const GUC_LOCK: &str = "lock_timeout";
/// GUC holding the idle-session timeout.
pub const GUC_IDLE_SESSION: &str = "idle_session_timeout";
/// GUC holding the idle-in-transaction timeout.
pub const GUC_IDLE_TXN: &str = "idle_in_transaction_session_timeout";
/// Hard cap on named prepared statements per session.
const PREPARED_CAP: usize = 1_024;
/// Hard cap on open portals per session.
const PORTAL_CAP: usize = 1_024;

#[derive(Debug, Clone)]
struct CachedPlan {
  entry: Rc<CachedPlanEntry>,
  cache_gen: u64,
  role_id: RoleId,
  bypass_rls: bool,
  search_path: String,
  /// Session `TimeZone` the plan was bound and folded under.
  time_zone: String,
}

/// One compiled plan shared by every session of a core.
#[derive(Debug, Clone)]
pub(crate) struct CachedPlanEntry {
  trimmed_sql: Rc<str>,
  plan: Rc<PlanIr>,
  point_fast: Option<Rc<PointSelectFastPlan>>,
  point_update: Option<Rc<PointUpdateFastPlan>>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  col_tymod_li: Rc<Vec<i32>>,
  inferred_param_li: Rc<Vec<u32>>,
  /// Pinned `(table_id, table_version)` pairs of every base table the plan
  /// reads or writes.
  table_ver_li: Vec<(TableId, u64)>,
  /// Global, tenant, and database plan-cache generations captured at bind time.
  cache_gen: u64,
  org_plan_gen: u64,
  db_plan_gen: u64,
  /// Precomputed static table-lock requirements for the weak-lock fast path.
  table_locks: lock_table::CachedTableLockMeta,
  can_fast_exec: bool,
}

/// One parsed prepared statement.
#[derive(Debug, Clone)]
struct Prepared {
  trimmed_sql: Rc<str>,
  can_fast_exec: bool,
  /// Whether SQL `PREPARE` created this entry, as opposed to extended-query
  /// protocol `Parse`. `DEALLOCATE ALL` only drops SQL-prepared statements.
  from_sql: bool,
  /// Whether the statement reads cluster state that `pg_stat_activity` caches.
  needs_cluster_view: bool,
  param_oid_li: Rc<Vec<u32>>,
  /// Parameter types used when probing and inserting into the core plan cache.
  cache_param_type_li: Vec<SqlType>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  col_tymod_li: Rc<Vec<i32>>,
  cached_plan: Option<CachedPlan>,
}

/// One bound portal.
struct Portal<B: KvStore + Clone + 'static> {
  active: bool,
  stmt: String,
  param_format_li: Vec<FormatCode>,
  param_buf: Vec<u8>,
  param_span_li: Vec<Option<(u32, u32)>>,
  result_format_li: Vec<FormatCode>,
  row_off: usize,
  /// Active incremental query stream when pulling batches via `pull_portal`.
  stream: Option<PortalStream<B>>,
  /// Materialized result batch of the latest `Execute`.
  cache: Option<PortalCache>,
}

impl<B: KvStore + Clone + 'static> Portal<B> {
  /// Clears the portal binding while retaining buffer capacities for reuse.
  fn clear_keep_cap(&mut self) -> Option<PortalCache> {
    self.active = false;
    self.stmt.clear();
    self.param_format_li.clear();
    shrink_flat_buf(&mut self.param_buf);
    self.param_span_li.clear();
    self.result_format_li.clear();
    self.row_off = 0;
    self.stream = None;
    self.cache.take()
  }
}

impl<B: KvStore + Clone + 'static> Default for Portal<B> {
  fn default() -> Self {
    Self {
      active: false,
      stmt: String::new(),
      param_format_li: Vec::new(),
      param_buf: Vec::new(),
      param_span_li: Vec::new(),
      result_format_li: Vec::new(),
      row_off: 0,
      stream: None,
      cache: None,
    }
  }
}

/// Null cell marker inside [`PortalCache::flat_span_li`].
const FLAT_NULL_START: u32 = u32::MAX;

/// Materialized output of one portal or multi-statement execution.
#[derive(Debug, Clone, Default)]
struct PortalCache {
  col_name_li: Option<Rc<Vec<String>>>,
  col_ty_li: Option<Rc<Vec<SqlType>>>,
  col_tymod_li: Option<Rc<Vec<i32>>>,
  col_fmt_li: Vec<FormatCode>,
  row_li: Vec<Vec<Option<Vec<u8>>>>,
  flat_buf: Vec<u8>,
  flat_span_li: Vec<(u32, u32)>,
  flat_row_cnt: usize,
  flat_col_cnt: usize,
  tag: String,
  copy_out: Option<CopyOutPayload>,
  copy_in: Option<CopyInPayload>,
}

impl PortalCache {
  #[inline]
  fn row_cnt(&self) -> usize {
    if self.flat_col_cnt > 0 {
      self.flat_row_cnt
    } else {
      self.row_li.len()
    }
  }

  fn clear_keep_cap(&mut self) {
    self.col_name_li = None;
    self.col_ty_li = None;
    self.col_tymod_li = None;
    self.col_fmt_li.clear();
    shrink_out_row_li(&mut self.row_li);
    shrink_flat_buf(&mut self.flat_buf);
    shrink_flat_span_li(&mut self.flat_span_li);
    self.flat_row_cnt = 0;
    self.flat_col_cnt = 0;
    self.tag.clear();
    self.copy_out = None;
    self.copy_in = None;
  }

  fn to_output<'a>(&'a self, start: usize, end: usize, suspended: bool) -> ExecOutput<'a> {
    render_output_slice(self, start, end, suspended, true)
  }

  fn to_output_no_col_desc<'a>(
    &'a self,
    start: usize,
    end: usize,
    suspended: bool,
  ) -> ExecOutput<'a> {
    render_output_slice(self, start, end, suspended, false)
  }
}

/// Shared row-batch renderer used by [`PortalCache`] and [`MultiOut`].
fn render_output_slice<'a>(
  out: &'a PortalCache,
  start: usize,
  end: usize,
  suspended: bool,
  include_col_desc: bool,
) -> ExecOutput<'a> {
  if let Some(copy) = &out.copy_out {
    return ExecOutput::CopyOut(CopyOutStart {
      binary: copy.binary,
      col_format_li: Cow::Borrowed(copy.col_format_li.as_slice()),
    });
  }
  if let Some(copy) = &out.copy_in {
    let col_format_li = vec![
      if copy.binary {
        FormatCode::Binary
      } else {
        FormatCode::Text
      };
      copy.col_cnt
    ];
    return ExecOutput::CopyIn {
      binary: copy.binary,
      col_format_li: Cow::Owned(col_format_li),
    };
  }
  let total = out.row_cnt();
  let col_name_li = out.col_name_li.as_deref().map_or(&[][..], Vec::as_slice);
  let col_ty_li = out.col_ty_li.as_deref().map_or(&[][..], Vec::as_slice);
  let col_tymod_li = out.col_tymod_li.as_deref().map_or(&[][..], Vec::as_slice);
  if col_name_li.is_empty() && total == 0 {
    return ExecOutput::Command {
      cmd_tag: Cow::Borrowed(out.tag.as_str()),
    };
  }
  let col_li = if include_col_desc {
    col_name_li
      .iter()
      .zip(col_ty_li)
      .enumerate()
      .map(|(i, (name, ty))| {
        let fmt = out.col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        FieldDescription::new(name, *ty, fmt)
          .with_type_mod(col_tymod_li.get(i).copied().unwrap_or(-1))
      })
      .collect()
  } else {
    Vec::new()
  };
  let start = start.min(total);
  let end = end.min(total);
  let row_li = if out.flat_col_cnt > 0 {
    let col_cnt = out.flat_col_cnt;
    let buf = out.flat_buf.as_slice();
    (start..end)
      .map(|row_idx| {
        let base = row_idx * col_cnt;
        let field_li: Vec<Option<&[u8]>> = out.flat_span_li[base..base + col_cnt]
          .iter()
          .map(|&(pos, len)| {
            if pos == FLAT_NULL_START {
              None
            } else {
              let start = pos as usize;
              Some(&buf[start..start + len as usize])
            }
          })
          .collect();
        Cow::Owned(field_li)
      })
      .collect()
  } else {
    out.row_li[start..end]
      .iter()
      .map(|row| Cow::Owned(row.iter().map(|value| value.as_deref()).collect()))
      .collect()
  };
  ExecOutput::RowSet(RowBatch {
    col_li,
    row_li,
    cmd_tag: Cow::Borrowed(out.tag.as_str()),
    suspended,
  })
}

struct PlanRunReq<'a> {
  sql: &'a str,
  plan: Rc<PlanIr>,
  /// Resolved direct point-select executor, when the plan matches its shape.
  point_fast: Option<Rc<PointSelectFastPlan>>,
  /// Resolved direct point-update executor, when the plan matches its shape.
  point_update: Option<Rc<PointUpdateFastPlan>>,
  col_name_li: Option<Rc<Vec<String>>>,
  col_ty_li: Option<Rc<Vec<SqlType>>>,
  col_tymod_li: Option<Rc<Vec<i32>>>,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  max_row: Option<usize>,
  param_li: Vec<OwnedDatum>,
  result_fmt_li: &'a [FormatCode],
  catalog: Rc<EmbedCatalog>,
}

/// Pins the descriptor version of every table a DML statement reads or writes.
///
/// The binder records `schema_sig` as the `table_version` observed when the
/// plan was produced. Re-arming the transaction fences before execution makes
/// the store reject the commit if an online DDL changed any referenced table in
/// the meantime, so a cached plan cannot write under a stale schema. The DML
/// target comes first so callers that need one representative fence keep the
/// same behaviour.
fn plan_schema_fence_li(plan: &PlanIr, catalog: &impl CatalogView) -> Vec<SchemaFence> {
  // The DML target is the fence every diagnostics and fast path relies on, so
  // resolve it before the referenced read tables.
  let target = match plan.node(plan.root()) {
    Some(PlanNode::Insert(node)) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    Some(PlanNode::Update(node)) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    Some(PlanNode::Delete(node)) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    Some(PlanNode::Merge(node)) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    Some(PlanNode::Copy(node)) if node.from_stdin && node.schema_sig != 0 => {
      node.table_id.map(|table_id| (table_id, node.schema_sig))
    }
    _ => None,
  };
  let Some(target) = target else {
    return Vec::new();
  };
  let mut out = Vec::new();
  for (table_id, version) in once(target).chain(plan.node_li.iter().filter_map(|node| match node {
    PlanNode::Insert(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    PlanNode::Update(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    PlanNode::Delete(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    PlanNode::Merge(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    PlanNode::Scan(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    PlanNode::IndexScan(node) if node.schema_sig != 0 => Some((node.table_id, node.schema_sig)),
    _ => None,
  })) {
    let Some(meta) = catalog.table_by_id(table_id).map(|table| &table.meta) else {
      continue;
    };
    let fence = SchemaFence {
      org_id: meta.org_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id,
      version,
    };
    if !out.contains(&fence) {
      out.push(fence);
    }
  }
  out
}

/// Owned output of one statement in a multi-statement simple query.
type MultiOut = PortalCache;

/// Table metadata plus the identity column, policies and foreign keys.
#[derive(Debug, Clone)]
pub struct EmbedTable {
  /// Catalog descriptor.
  pub meta: TableMeta,
  /// Generated identity column.
  pub identity_col: Option<ColId>,
  /// Owning session of a temporary table, `None` for a persistent table.
  pub temp_owner: Option<u32>,
  /// Row-level security policies attached to this table.
  pub policy_li: Vec<PolicyMeta>,
  /// Foreign keys declared on this table.
  pub fk_li: Vec<ForeignKey>,
}

/// Owned result of one embedded statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryOutcome {
  /// Column names in result order.
  pub col_li: Vec<String>,
  /// Rows in record order; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Completion tag.
  pub tag: String,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// SQLSTATE reported when a `COPY` input stream cannot be decoded.
const SQLSTATE_BAD_COPY: &str = "22P04";
/// SQLSTATE reported when `DECLARE` reuses an open cursor name.
const SQLSTATE_DUPLICATE_CURSOR: &str = "42P03";
/// SQLSTATE reported when `FETCH` or `CLOSE` names an unknown cursor.
const SQLSTATE_INVALID_CURSOR_NAME: &str = "34000";

/// Buffered `COPY FROM STDIN` input and its target statement.
struct CopyInState {
  /// Statement, wire format and column count of the open copy.
  payload: CopyInPayload,
  /// Incremental decoder of the incoming `CopyData` payloads.
  decoder: copy_stream::CopyInDecoder,
}

/// One materialized SQL cursor opened by `DECLARE`.
///
/// Rows are encoded with the text format at declaration time; `FETCH` copies
/// the requested slice back into the statement output.
struct SqlCursor {
  /// Column names of the cursor query.
  col_name_li: Option<Rc<Vec<String>>>,
  /// Column types of the cursor query.
  col_ty_li: Option<Rc<Vec<SqlType>>>,
  /// Column type modifiers of the cursor query.
  col_tymod_li: Option<Rc<Vec<i32>>>,
  /// Text-encoded result cells.
  cell_li: Vec<Option<Vec<u8>>>,
  /// Cells per row.
  col_cnt: usize,
  /// Row count materialized at declaration time.
  row_cnt: usize,
  /// Index of the next row returned by `FETCH NEXT`.
  pos: usize,
}

/// Direction and row count of one `FETCH` or `MOVE`.
#[derive(Debug, Clone, Copy)]
enum FetchDir {
  /// One row after the current position.
  Next,
  /// One row before the current position.
  Prior,
  /// First row.
  First,
  /// Last row.
  Last,
  /// Every remaining row.
  All,
  /// `FORWARD [count]`; `None` means one row.
  Forward(Option<usize>),
  /// `BACKWARD [count]`; `None` means one row.
  Backward(Option<usize>),
  /// `ABSOLUTE count`.
  Absolute(i64),
}

impl SqlCursor {
  /// Advances the cursor and returns the `[start, end)` row range to emit.
  fn range_of(&mut self, dir: FetchDir) -> (usize, usize) {
    let total = self.row_cnt;
    match dir {
      FetchDir::Next => {
        let start = self.pos.min(total);
        let end = (start + 1).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Prior => self.step_back(1),
      FetchDir::First => {
        if total == 0 {
          self.pos = 0;
          (0, 0)
        } else {
          self.pos = 1;
          (0, 1)
        }
      }
      FetchDir::Last => {
        if total == 0 {
          (0, 0)
        } else {
          self.pos = total;
          (total - 1, total)
        }
      }
      FetchDir::All => {
        let start = self.pos.min(total);
        self.pos = total;
        (start, total)
      }
      FetchDir::Forward(None) => {
        let start = self.pos.min(total);
        let end = (start + 1).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Forward(Some(count)) => {
        let start = self.pos.min(total);
        let end = start.saturating_add(count).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Backward(None) => self.step_back(1),
      FetchDir::Backward(Some(count)) => self.step_back(count),
      FetchDir::Absolute(count) => {
        if count == 0 || total == 0 {
          self.pos = if count > 0 { total } else { 0 };
          (0, 0)
        } else if count > 0 {
          let idx = usize::try_from(count - 1).unwrap_or(usize::MAX);
          if idx >= total {
            self.pos = total;
            (0, 0)
          } else {
            self.pos = idx + 1;
            (idx, idx + 1)
          }
        } else {
          let back = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
          if back > total {
            self.pos = 0;
            (0, 0)
          } else {
            let idx = total - back;
            self.pos = idx + 1;
            (idx, idx + 1)
          }
        }
      }
    }
  }

  /// Moves back up to `count` rows and returns the rows crossed.
  fn step_back(&mut self, count: usize) -> (usize, usize) {
    let end = self.pos;
    let start = end.saturating_sub(count);
    self.pos = start;
    (start, end)
  }
}

/// Embedded executor bound to one authenticated session.
pub struct EmbedSqlSession<B: KvStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  /// Effective and login identity of the session.
  identity: IdentityPlane,
  /// Transaction state and staged commit effects.
  txn: TxnPlane<B>,
  /// Wire identity and shared worker handles.
  env: EnvPlane,
  /// Session GUC values and their undo log.
  guc: GucPlane,
  /// Catalog snapshots, plans, portals and cursors.
  plan: PlanPlane<B>,
  /// Rendered statement output of the running statement.
  output: OutputPlane<B>,
  /// Billing accumulation forwarded to the Infra core.
  usage: UsagePlane,
  /// Per-session sequence state isolating `eval_depth`, replay buffers, and `currval`.
  pub(super) sequence: Rc<RefCell<SequenceState>>,
}

/// One `SET LOCAL` undo entry, restored in reverse order at transaction end.
enum LocalGucUndo {
  /// Previous text value of one GUC key.
  Guc { key: String, old: Option<String> },
  /// Previous timeout configuration.
  Timeout(TimeoutCfg),
  /// Previous `on_conflict_defer_autoid` flag.
  DeferAutoId(bool),
  /// Previous effective role and its row-security bypass privilege.
  Role(Box<SessionIdentity>, bool),
}

/// One `CREATE FUNCTION` / `CREATE PROCEDURE` staged for commit.
struct PendingRoutine {
  /// Original statement text, recompiled when the transaction commits.
  text: String,
  /// Canonical routine signature.
  sig_text: String,
  /// Schema name resolved from creation SQL or session `search_path`.
  schema_name: String,
  /// Schema owning the routine.
  schema_id: SchemaId,
  /// Catalog identity persisted by another node, reused when replacing.
  live_object_id: Option<u64>,
  /// Creator role captured when the definition was staged.
  ///
  /// A later `SET ROLE` in the same transaction must not transfer ownership.
  owner_role_id: RoleId,
}

impl<B: KvStore + Clone + 'static> Drop for EmbedSqlSession<B> {
  fn drop(&mut self) {
    self.rollback_plugin_in_memory();
    self.rollback_index_overlay();
    // A throttled statement may leave a read-row delta pending; report it
    // before the session leaves the worker.
    self.flush_usage();
    self.engine.tier2.drop_session(self.env.tier2_id);
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    // A disconnect during an explicit block must release the snapshot pin even
    // when the rollback below cannot reach storage in time.
    self.engine.release_active_txn(pid);
    self.engine.unregister_session(pid);
    self.release_table_locks();
    let org = engine::OrgId::new(self.identity.auth.tenant_id.get());
    let db = DatabaseId::new(self.identity.auth.db_id.get());
    let _ = self.engine.unpin_db(org, db);
    let session = self.advisory_session();
    let has_adv = self.engine.take_advisory_on_drop(session);
    if has_adv {
      let advisory = Rc::clone(&self.engine.cluster.advisory);
      let wake = Rc::clone(&self.engine.cluster.lock_wake);
      // Clear the local counts synchronously so a reconnecting client cannot
      // observe the disconnected session's leases; the durable rows are flushed
      // before the next advisory operation or on the reactor that owns this
      // session.
      let was_held = advisory.held_cnt() > 0;
      advisory.stage_release_all(org.get(), db.get(), session);
      // Only signal on the >0 -> 0 edge so unrelated disconnects never wake or
      // perturb the renewal loop while other leases remain held.
      if was_held && advisory.held_cnt() == 0 {
        self.engine.cluster.advisory_activity.notify_one();
      }
      if try_current_driver().is_some() {
        spawn_local(async move {
          let _ = advisory.flush_pending(TimeoutBudget::empty()).await;
          wake.signal();
        });
      } else {
        // Without a reactor the pending release is flushed by the next advisory
        // operation on this core; still wake local waiters as table locks do.
        wake.signal();
      }
    }
    if try_current_driver().is_some() {
      if self.plan.has_temp_table {
        let engine = Rc::clone(&self.engine);
        let auth = self.identity.auth.clone();
        let temp_owner = u32::try_from(session).unwrap_or(0);
        if temp_owner != 0 {
          spawn_local(pinned(|| async move {
            if let Err(err) =
              drop_session_temp_tables(&engine, &auth, temp_owner, TimeoutBudget::empty()).await
            {
              log::warn!("temporary table cleanup failed: {}", err.message);
            }
          }));
        }
      }
      if let Some(txn_rc) = self.txn.shared.take() {
        spawn_local(async move {
          let _ = txn_rc.lock().await.rollback().await;
        });
      }
    } else if self.plan.has_temp_table {
      let owner = u32::try_from(session).unwrap_or(0);
      if owner != 0 {
        self
          .engine
          .catalog
          .dir
          .borrow_mut()
          .remove_temp_table_li(org, db, owner);
      }
    }
  }
}

struct DispatchReq<'a> {
  sql: &'a str,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  max_row: Option<usize>,
  param_li: Vec<OwnedDatum>,
  result_fmt_li: &'a [FormatCode],
}

// Submodules split from this facade by responsibility.
mod copy;
mod copy_stream;
mod cursor_exec;
mod diag;
mod dispatch;
mod format;
mod guc;
mod lock_table;
#[doc(hidden)]
pub use dml_host::HnswBufferForTest;
#[doc(hidden)]
pub use dml_host::is_persistable_type;
pub(crate) use lock_table::flush_engine_table_locks;
#[doc(hidden)]
pub use lock_table::{LockTargetKind, statement_lock_reqs};
#[doc(hidden)]
pub use session::sql_reads_replication_slots;
mod maintenance;
mod notify;
mod output;
pub use output::{
  OUTPUT_HIGH_WATER_BYTES, shrink_flat_buf, shrink_flat_span_li, shrink_out_row_li,
};
mod param;
mod plan_cache;
mod plan_run;
pub(crate) mod plane;
mod plugin;
mod portal_exec;
mod prelude;
mod retry;
mod session;
mod simple_exec;
mod spi;
mod sql_type;
mod text;
mod tier2;
mod tier2_lit;
mod txn;

pub(crate) use self::{
  format::value_type,
  plugin::reconcile_plugin_undo,
  sql_type::{resolve_exact_type_and_elem, resolve_type_and_elem},
  text::clean_ident,
  tier2_lit::{ParsedRoutineArg, parse_routine_call_ast},
  txn::publish_index_overlay_in,
};
