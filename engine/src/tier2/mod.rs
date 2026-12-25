//! Tier-2 engine state wired into embedded sessions.
//!
//! The module owns the process-local pieces the SQL front end needs above the
//! planner: compiled PL/pgSQL routines, trigger descriptors, partition
//! directories, row-security policies and the `LISTEN`/`NOTIFY` fan-out. Every
//! map is a per-core `RefCell`, so no lock or atomic reaches the session path.

mod function;
mod gin_pending;
mod hnsw_usage;
mod index_lifecycle;
mod invalidate;
mod model;
mod partition;
mod pg_oid;
mod policy;
mod routine_acl;
mod routine_auth;
mod routine_call;
mod search;
mod session;
mod spill;
mod sql_routine;
mod state;
mod trigger;
mod trigger_host;
mod util;

use core::{
  cell::{Cell, RefCell},
  error::Error as CoreError,
  fmt,
  mem::take,
  str::from_utf8,
};
use std::{env, fs as std_fs, path::PathBuf, process, rc::Rc, thread, time::Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, OidMap, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{GeneratedKind, TableMeta};
use anydb_exec::AutoIdCache;
use anydb_expr::FuncId;
use anydb_fts::{
  error::Result as GinResult,
  gin::ShardedGin,
  key::GinConfig,
  store::{GinDocAlloc, GinDocKey, GinStore, GinWriteKey},
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, parse_or_tokenize_vector};
use anydb_index::{Handle, KvHnswIndex, VectorMetric};
use anydb_partition::{
  PartBound, PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionStrategy, SchemeCfg, ValueKind,
};
use anydb_pg_parser::{
  AstArena, CreateObject, Expr, FunctionDef, Literal, Node, SetExpr, Stmt, parse as parse_pg,
};
use anydb_pg_plpgsql::{
  CallCfg, CallResult, CompiledFunction, Error, NoticeLevel, Record, RetKind, TriggerCtx,
  compile_do_block, invoke_async, invoke_trigger_async,
};
use anydb_pg_server::notify::Notification;
use anydb_plan::rls::{Cmd as RlsCmd, RlsPlan, RlsPlanner, RlsPolicy, RlsRequest, RlsRow};
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginVolatility;
use anydb_sql_dialect::PgDialect;
use anydb_tenant::encode_outbox_row;
use anydb_trigger::{
  AfterEvent, AfterQueue, AfterQueueCursor, DEFAULT_INVOKE_MAX_RETRY, DEFAULT_MAX_STACK_DEPTH,
  Enable, EngineError, Error as TriggerError, Event, EventSet, HostFailure, Level, ReplRole,
  RowImage, RowView, SpillHandle, StackGuard, Timing, TransitionCapture, TransitionName,
  TransitionSpill, TransitionTable, TriggerHost, TriggerMeta, TriggerRunner, TriggerSet,
  is_anydb_invoke_fn, parse_invoke_path,
};
pub(crate) use gin_pending::*;
use hio::fs as hio_fs;
use hio_sync::{AbortToken, Notify};
use hipstr::LocalHipStr;
pub(crate) use hnsw_usage::{HnswGraphConn, record_hnsw_index_usage};
use ihash::{HashMap, HashSet};
use index_lifecycle::build_hnsw_entry;
use itoa::Buffer as ItoaBuffer;
pub use model::*;
pub use partition::key_kind_li_for;
pub(crate) use pg_oid::{RetOidEntry, pl_ret_oid_cached};
pub(crate) use routine_acl::{
  PRIV_EXECUTE, apply_execute_delta, check_execute, copy_acl, drop_acl, ensure_default_acl,
  execute_grantee_li,
};
pub(crate) use routine_auth::{definer_identity, definer_identity_in, require_routine_owner};
pub(crate) use search::{PreparedTableTier2, RestoreHooks, build_gin_entry};
pub use spill::*;
pub(crate) use sql_routine::*;
pub use state::*;
pub use trigger::*;
pub(crate) use trigger_host::*;
pub use util::*;

use crate::{
  catalog_store::LoadedDb,
  engine::{EngineCtx, SequenceEvalGuard},
  pl_host::EmbedRoutineHost,
  sql::{
    dml_host::coerce_for_column,
    resolve_exact_type_and_elem,
    util::{parse_dollar_tag, split_top_level},
  },
};
