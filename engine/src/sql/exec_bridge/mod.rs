//! Unified query execution and `EXPLAIN` bridge over `PushdownSplitter` + `anydb_exec`.
//!
//! Every `SELECT` statement, subquery, `LATERAL`, `GROUPING SETS`, `WINDOW`,
//! recursive CTE, `TableFunc`, `ViewScan`, `SysViewScan`, and `EXPLAIN [ANALYZE | SCAN]`
//! plan compiles through [`Compiler`] into a vectorized [`PhysExec<B>`] pipeline.

use core::{cell::RefCell, fmt, future::Future, ops::Range, pin::Pin};
use std::{rc::Rc, time::Instant};

/// Enclosing-row stack forwarded to a leaf builder.
pub(super) type LeafOuter<'a> = Option<&'a OuterRowCell>;

#[doc(hidden)]
pub use analyze::{check_temp_schema_usage, insert_temp_schema_for_test};
use anydb_base::{
  ColId, Error, IndexId, KeyBound, KeyRange, LockStrength as AstLockStrength,
  LockStrength as StoreLockStrength, LockWait as AstLockWait, LockWait, OidMap, OrgId, OwnedDatum,
  PgDiag, RoleId, SqlDiag, SqlType, TableId, TierPolicy, TimeoutBudget, now_us,
};
use anydb_catalog::{ConstraintKind, IndexMeta, TableMeta};
use anydb_exec::{
  AnalyzeExec, ChunkRowsExec, Compiler, CteStateMap, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow,
  Error as ExecError, EvalEnv, ExecContext, FilterExec, IndexLookUpExec, LeafBuilder, OuterRowCell,
  PhysExec, PointGetExec, Predicate, RowChunkSource, ScalarExpr, ScanExec, SlotValue, SysEvalHost,
  SysScanExec, TableFuncExec, TableFuncSpec, TableRangeLi, TableScanExec, ValuesExec,
  dialect_policy, eval_expr_env, ext_srf_out_ty, table_func_out_ty,
};
use anydb_expr::{BinaryOp, EvalEffect, ExprId, ExprIr, ExprNode, FuncId};
use anydb_fts::store::{GinStore, KvGinStore};
use anydb_fts_core::{
  TsConfig, TsQuery, phraseto_tsquery, plainto_tsquery, to_tsquery, websearch_to_tsquery,
};
use anydb_gen::{
  ExplainName, ExplainOption, ExplainStat, NodeStat, RelationName, ScanExplain, explain,
};
use anydb_index::{Handle, IndexKeyBuf, index_prefix};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{
  PgErr, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_plpgsql::{FunctionKind, RetKind, Volatility};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  AvailableExtensionMeta, ExtensionMeta, RELATION_LI, RoutineMeta,
  SessionAuth as AnyDbSysviewSessionIdentity, SnapshotSource, SysContext, UsageCounter,
  UsageSnapshot, is_billing_view, relation_by_oid, schema_pg_oid,
};
use anydb_plan::{
  Assignment, BindContext, Error as PlanError, PlanId, PlanIr, PlanNode, PlanRef, RoleContext,
  Slot, StmtKind, SysViewScanNode, SystemColumn, TableFunc,
  opt::{
    AnalyzePlan, IndexPredicate, IndexProbe, LeafPushdown, OptimizerPipeline, PushdownPlan,
    PushdownSplitter, ScanRuntimeStat, SplitterCtx, elide_conjunct, prune_columns,
    prune_columns_narrow_filters,
  },
};
use anydb_plugin_core::{PluginFuncDef, PluginRegistry};
use anydb_spi_plugin::{PluginScope, PluginVolatility};
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_sql_ir::{JoinKind as AstJoinKind, SortDir};
use anydb_store::{SqlTxn, TableStore};
use anydb_tenant::CAP_TENANT_ADMIN;
use hio_sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::prefix_end;
#[doc(hidden)]
pub use pred::ScanPredContext as ScanPredContextForTest;
#[doc(hidden)]
pub use range::build_composite_key_bound as build_composite_key_bound_for_test;
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
pub use scalar_cache::{TrgmGucProbeStat, reset_trgm_guc_probe_stat, trgm_guc_probe_stat};
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
pub use sys_host::build_trgm_probe_host_for_test;

use super::{pinned, resolve_exact_type_and_elem, util, util::pg_config_name};
use crate::{
  engine::{EmbedCatalog, EngineCtx, ViewEntry, seed_oid},
  tier2::{
    AfterTriggerState, GinPending, GinSearchReq, SharedTransitionSource, SqlRoutine, Tier2State,
    type_pg_oid,
  },
};

mod analyze;
mod ctx;
mod ctx_key;
mod diag;
mod dml_correlated;
mod exec_provider;
mod explain;
mod fast_select;
mod fast_update;
mod gin;
mod host;
mod index_scan;
mod leaf;
mod leaf_sub;
mod pk;
mod pk_bound;
mod pred;
mod prelude;
mod range;
mod row;
mod scalar_cache;
mod splitter_ctx;
mod sql_srf;
mod stats;
mod stream;
mod sys_host;

pub(crate) use self::{
  analyze::{
    AnalyzeTarget, ObjPrivReq, check_billing_privilege, check_obj_priv, check_one_table_priv,
    check_plan_table_priv, check_plan_table_priv_with_transition, execute_analyze,
  },
  ctx::{
    BridgeCtx, FlatStreamOut, GucUpdateLi, PgHost, PgQueryHost, TransitionTableMap,
    exec_query_tracker, exec_spill_dir, execute_query_plan, execute_query_plan_rc,
    execute_query_plan_with_cte, execute_select_into_flat_or_rows, prepare_exec_host,
  },
  diag::{
    catalog_diag, engine_diag, exec_diag, internal, is_schema_fence_err, kv_diag, store_diag,
  },
  dml_correlated::{build_dml_correlated, compile_dml_input},
  exec_provider::{
    EngineHooks, PgExecProvider, PgHostProvider, PgQueryProvider, UnavailableAdvisory,
    UnavailableRefill,
  },
  explain::execute_explain,
  fast_select::{
    AutocommitSelectCtx, FastFlatOut, PointSelectFastPlan, execute_point_select_autocommit,
    execute_point_select_fast,
  },
  fast_update::{FastFence, PointUpdateFastPlan, execute_point_update_fast},
  host::{PartSysHostReq, build_sys_host_for_part, plan_uses_ext},
  pk::{extract_dml_pk_range_li, extract_pk_point_handle_li, select_dml_secondary_index},
  row::{
    assignment_li, build_usage_snapshot, col_ref_li, encode_pk_handle, expr_ref_li, handle_col,
    pk_col_li, row_handle_for_insert, target_pk_col_li,
  },
  stream::{PortalStream, StreamInit, prepare_query_stream_rc, pull_portal_fut},
};
