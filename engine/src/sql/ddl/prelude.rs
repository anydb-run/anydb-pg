//! Imports and constants shared by every DDL submodule.

pub(super) use std::{
  cell::RefCell,
  rc::Rc,
  str::from_utf8,
  time::{Duration, Instant},
};

pub(super) use anydb_base::{
  ColId, IndexId, OrgId, OwnedDatum, PgDiag, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutCeiling, TimeoutKind, tso_physical_ms,
};
pub(super) use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  IndexKeyAttr, IndexKind, IndexMeta, IndexState, MetaKind, SchemaFence, TableKey, TableMeta,
};
pub(super) use anydb_ddl::{DdlCall, HnswBuildCall, HnswBuildTarget, IndexBuildReq};
pub(super) use anydb_exec::DataRow;
pub(super) use anydb_fts_core::TsConfig;
pub(super) use anydb_index::{
  Handle, IndexSpec, KvHnsw, KvHnswIndex, Row as IndexRow, VectorMetric,
};
pub(super) use anydb_partition::{
  BoundValue, DetachPhase, DetachPoll, PartBound, PartValue, Partition, PartitionMeta,
  PartitionStrategy, begin_detach, poll_detach,
};
#[cfg(feature = "pg_abi")]
pub(super) use anydb_pg_abi::AbiScope;
#[cfg(feature = "pg_abi")]
pub(super) use anydb_pg_abi::parse_created_type_def;
pub(super) use anydb_pg_binder::{bind_sql, canonical_index_elem, index_elem_attr};
pub(super) use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_DUPLICATE_COLUMN, SQLSTATE_DUPLICATE_DATABASE,
  SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_OBJECT_IN_USE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR, SQLSTATE_T_R_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_SCHEMA, SQLSTATE_UNDEFINED_TABLE,
  SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WRONG_OBJECT_TYPE,
};
pub(super) use anydb_pg_parser::{
  AlterActionDetail, AlterActionKind, AlterDefaultPrivileges, AlterExtensionAction,
  AlterExtensionDef, AlterObject, AlterPublication, AlterSubscription, AlterTable, AlterTrigger,
  AlterTriggerAction, AstArena, Constraint, CreateExtensionDef, CreateObject,
  DefaultPrivilegeObject, DropBehavior, DropKind, DropStmt, Expr, ExprAstId, FunctionDef, IndexDef,
  Literal, Node, NodeId, NodeList, OperatorClassDef, PartitionBound, PartitionBy, PolicyDef,
  PublicationAction, PublicationDef, ReassignOwnedStmt, RoleDef, SchemaDef, Stmt, StmtOptionValue,
  SubscriptionAction, SubscriptionDef, TableDef, TablePartition, TriggerDef,
  TriggerEnable as ParserTriggerEnable, TriggerTarget as ParserTriggerTarget,
  TriggerTiming as ParserTriggerTiming, TruncateStmt, TypeDef, TypeDefKind, TypeName, UnaryOp,
  ViewDef, parse,
};
pub(super) use anydb_pg_proto::{PgResult, pg_error};
pub(super) use anydb_pg_sysview::relation as sysview_relation;
pub(super) use anydb_plan::{
  BindContext, ForeignKey, PolicyMeta, RoleContext, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta,
  rls::RlsPolicy,
};
#[cfg(feature = "pg_abi")]
pub(super) use anydb_plugin_core::{FuncSig, InstalledExtension};
pub(super) use anydb_plugin_core::{
  InstallExtOpt, PluginDelta, PluginRegistry, PluginUndoOp, normalize_ext_name,
};
pub(super) use anydb_spi_plugin::PluginScope;
#[cfg(feature = "pg_abi")]
pub(super) use anydb_spi_plugin::PluginTypeDef;
pub(super) use anydb_spi_tenant::SessionIdentity;
pub(super) use anydb_sql_ir::{PolicyCommand, PolicyCommand as PolicyCmd};
pub(super) use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
pub(super) use anydb_trigger::{
  ANYDB_INVOKE_FN, Enable as TriggerEnable, Event as TriggerEvent, Level as TriggerLevel,
  Timing as TriggerTiming, TriggerMeta, is_anydb_invoke_parts, parse_invoke_path,
};
pub(super) use hio_exec::sleep;
pub(super) use hio_sync::{AbortSource, Mutex};
pub(super) use hipstr::LocalHipStr;
pub(super) use ihash::HashSet;

pub(super) use super::policy_trigger::AlterTriggerStateReq;
pub(super) type SharedTxn<B> = Rc<Mutex<SqlTxn<B>>>;
pub(super) use crate::{
  catalog_store,
  engine::{
    CreateRoleSpec, CreateTableSpec, DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx, PublicationEntry,
    SequenceEntry, SubscriptionEntry, TableExt, TableRef, ViewEntry,
  },
  partition_host::EmbedPartitionHost,
  plugin_host::{PersistedCFunc, PersistedExtension},
  plugin_txn::{CFuncLoadReq, DbUndoOp, PluginTxnState},
  sql::{
    EmbedTable, clean_ident,
    exec_bridge::{
      BridgeCtx, catalog_diag, engine_diag, execute_query_plan, handle_col, internal, store_diag,
    },
    pinned, resolve_type_and_elem,
    util::{effective_search_path, has_kw_prefix, pg_config_name},
  },
  tier2::{
    GinDocAllocator, GinSpec, GinWriteCtx, HnswBuiltReq, HnswGraphConn, PartitionChild,
    PartitionRoot, SigArgTy, key_kind_li_for, sql_routine_from_source_in, trigger_event_set,
    trigger_transition_name, update_trigger_enable, view_trigger_rel_id,
  },
};
