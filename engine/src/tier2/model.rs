//! Type definitions shared by Tier-2 modules.

use std::{borrow::Cow, rc::Rc};

use anydb_base::PgDiag;
use anydb_plugin_core::PluginFuncDef as CorePluginFuncDef;
use anydb_spi_plugin::{PluginFuncDef, PluginOutCol};
use anydb_spi_type::OwnedDatum;

use super::*;
use crate::{engine::PendingKvStore, pl_host::catalog_sqlstate, static_rel::base_to_spi_sql_type};

/// Messages raised by one `DO` block.
pub type NoticeList = Vec<(NoticeLevel, String)>;

/// Failure of a Tier-2 host operation.
#[derive(Debug)]
pub enum Tier2Error {
  /// A human-readable failure without a specific SQLSTATE.
  Message(String),
  /// A failure carrying its exact PostgreSQL SQLSTATE.
  Sql {
    /// Fixed five-character PostgreSQL SQLSTATE code.
    sqlstate: &'static str,
    /// Primary message.
    message: String,
  },
  /// A synchronous `nextval` awaits a distributed reservation.
  ///
  /// The async trigger path reserves the value and reruns the failed phase;
  /// this variant never reaches a client diagnostic.
  SequenceRefill,
}

impl Tier2Error {
  /// Builds one message failure.
  pub(crate) fn message(message: impl Into<String>) -> Self {
    Self::Message(message.into())
  }

  /// Returns the PostgreSQL SQLSTATE code attached to this failure.
  pub(crate) fn sqlstate_code(&self) -> &'static str {
    match self {
      Self::Sql { sqlstate, .. } => sqlstate,
      Self::Message(_) => "XX000",
      Self::SequenceRefill => "25P04",
    }
  }

  /// Builds one failure carrying its SQLSTATE.
  pub(crate) fn sql(sqlstate: &'static str, message: impl Into<String>) -> Self {
    Self::Sql {
      sqlstate,
      message: message.into(),
    }
  }

  /// Maps one PL/pgSQL failure, preserving the cooperative refill signal and
  /// the original SQLSTATE.
  pub(crate) fn from_pl(error: anydb_pg_plpgsql::Error) -> Self {
    match error {
      Error::SequenceRefill => Self::SequenceRefill,
      other => {
        let sqlstate = catalog_sqlstate(&other.sqlstate());
        Self::sql(sqlstate, other.to_string())
      }
    }
  }

  /// Converts this failure into one client diagnostic.
  pub(crate) fn to_diag(&self) -> anydb_base::PgDiag {
    match self {
      Self::Message(message) => PgDiag::new("XX000", message.clone()),
      Self::Sql { sqlstate, message } => PgDiag::new(sqlstate, message.clone()),
      Self::SequenceRefill => PgDiag::new("25P04", String::from("sequence refill required")),
    }
  }
}

impl fmt::Display for Tier2Error {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Message(message) | Self::Sql { message, .. } => out.write_str(message),
      Self::SequenceRefill => out.write_str("sequence refill required"),
    }
  }
}

impl CoreError for Tier2Error {}

impl HostFailure for Tier2Error {
  fn sqlstate(&self) -> &'static str {
    self.sqlstate_code()
  }
}

/// Target child partition selected by routing a tuple key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRoute {
  /// Child partition table name.
  pub child_name: String,
  /// Child logical table identifier.
  pub table_id: u64,
  /// Child physical table identifier.
  pub phys_table_id: i64,
}

/// Registered declarative partition scheme and its child partitions.
pub(crate) struct PartitionEntry {
  pub(crate) dir: PartitionDirectory,
  pub(crate) org_id: u64,
  pub(crate) db_id: u64,
  pub(crate) parent: String,
  pub(crate) root_table_id: u64,
  pub(crate) root_phys_table_id: i64,
  pub(crate) key_col_li: Vec<ColId>,
  pub(crate) key_kind_li: Vec<ValueKind>,
  pub(crate) strategy: PartitionStrategy,
  pub(crate) child_li: Vec<(String, PartitionMeta, PartBound)>,
}

/// Inverted `ShardedGin` index state for one indexed text column.
pub(crate) struct GinEntry {
  pub(crate) gin: Rc<ShardedGin>,
  pub(crate) col_id: ColId,
  pub(crate) phys_table_id: i64,
  pub(crate) tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  ///
  /// Expression indexes and plain text columns hold raw documents, while a
  /// stored `tsvector` column already holds a serialized vector to parse.
  pub(crate) expression: bool,
  pub(crate) index_name: String,
}

/// One GIN index selected for an upsert and the text it indexes.
pub(crate) struct GinTextEntry {
  /// Index operator.
  pub(crate) gin: Rc<ShardedGin>,
  /// Tokenizer of the indexed column.
  pub(crate) tokenizer: TsConfig,
  /// Whether the column value is raw text.
  pub(crate) expression: bool,
  /// Captured column value.
  pub(crate) text: String,
}

/// Snapshot of one declarative partition scheme.
pub(crate) struct PartEntrySnapshot {
  pub parent: String,
  pub root_table_id: u64,
  pub root_phys_table_id: i64,
  pub key_col_li: Vec<ColId>,
  /// Declared value family of every key column.
  pub key_kind_li: Vec<ValueKind>,
  pub strategy: PartitionStrategy,
  pub schema_epoch: u64,
  pub child_li: Vec<(String, PartitionMeta, PartBound)>,
}

/// Snapshot of one registered GIN index definition.
pub(crate) struct GinEntrySnapshot {
  pub table_id: u64,
  pub index_id: u64,
  pub phys_table_id: i64,
  pub col_id: ColId,
  pub tokenizer: TsConfig,
  pub index_name: String,
}

/// Snapshot of one registered HNSW index definition.
pub(crate) struct HnswEntrySnapshot {
  pub table_id: u64,
  pub index_id: u64,
  pub phys_table_id: i64,
  pub col_id: ColId,
  pub metric: VectorMetric,
  pub index_name: String,
}

/// Argument type pair `(base_type, optional_array_element_type)` in routine signatures.
pub(crate) type SigArgTy = (SqlType, Option<SqlType>);

/// Canonical overload key `(schema, name, arg_ty_li)` for user routines.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FuncSigKey {
  /// Lower-case schema name (default `"public"`).
  pub schema: String,
  /// Lower-case routine name.
  pub name: String,
  /// Argument `(SqlType, element_type)` pairs.
  pub arg_ty_li: Vec<SigArgTy>,
}

impl FuncSigKey {
  /// Canonical string representation used for `func_src_map` and runtime dispatch.
  pub fn sig_text(&self) -> String {
    let mut out = String::with_capacity(self.schema.len() + self.name.len() + 16);
    out.push_str(&self.schema);
    out.push('.');
    out.push_str(&self.name);
    out.push('(');
    for (idx, (ty, elem)) in self.arg_ty_li.iter().enumerate() {
      if idx != 0 {
        out.push(',');
      }
      if *ty == SqlType::AnyArray
        && let Some(elem_ty) = elem
      {
        out.push_str(elem_ty.name());
        out.push_str("[]");
      } else {
        out.push_str(ty.name());
      }
    }
    out.push(')');
    out
  }
}

/// Maps `(SqlType, Option<elem>)` to the PostgreSQL `pg_type.oid`, preserving typed arrays.
pub(crate) fn type_pg_oid(ty: SqlType, elem: Option<SqlType>) -> u32 {
  if ty == SqlType::AnyArray {
    elem
      .and_then(OidMap::array_oid)
      .unwrap_or_else(|| OidMap::oid(ty))
      .0
  } else {
    OidMap::oid(ty).0
  }
}

/// One registered `LANGUAGE sql` routine.
#[derive(Debug, Clone)]
pub struct SqlRoutine {
  /// Lower-case schema name (default `"public"`).
  pub schema: String,
  /// Lower-case function name.
  pub name: String,
  /// Argument names used by named-parameter substitution.
  pub arg_name_li: Vec<String>,
  /// Declared argument types.
  pub arg_ty_li: Vec<SqlType>,
  /// Element types when an argument is `SqlType::AnyArray`.
  pub arg_elem_ty_li: Vec<Option<SqlType>>,
  /// Declared result type.
  pub ret_ty: SqlType,
  /// Element type when result is `SqlType::AnyArray`.
  pub ret_elem_ty: Option<SqlType>,
  /// Multi-column output schema for `RETURNS TABLE(...)`.
  pub out_col_li: Vec<(String, SqlType)>,
  /// Whether `RETURNS SETOF` or `RETURNS TABLE` was declared.
  pub returns_set: bool,
  /// PostgreSQL `STRICT` (`RETURNS NULL ON NULL INPUT`).
  pub strict: bool,
  /// Whether the routine runs under its owner instead of the caller.
  pub security_definer: bool,
  /// Volatility marker (`'i'`, `'s'`, `'v'`).
  pub volatile: char,
  /// Raw SQL body from `CREATE FUNCTION ... AS ...`.
  pub body: String,
  /// Normalized SQL body using `$1..$N` positional parameters.
  pub exec_body: String,
  /// Original `CREATE FUNCTION` text.
  pub src: String,
}

impl SqlRoutine {
  /// Normalized overload signature key.
  pub fn sig_key(&self) -> FuncSigKey {
    let arg_ty_li = self
      .arg_ty_li
      .iter()
      .copied()
      .enumerate()
      .map(|(idx, ty)| (ty, self.arg_elem_ty_li.get(idx).copied().flatten()))
      .collect();
    FuncSigKey {
      schema: self.schema.clone(),
      name: self.name.clone(),
      arg_ty_li,
    }
  }

  /// Canonical signature string.
  pub fn sig_text(&self) -> String {
    self.sig_key().sig_text()
  }

  /// Unique runtime dispatch key stored in `PlanIr` and `PluginRegistry`.
  pub fn runtime_key(&self) -> String {
    format!("__sql_udf:{}", self.sig_text())
  }

  /// PostgreSQL `pg_type.oid` list for arguments, preserving typed arrays.
  pub fn pg_arg_oid_li(&self) -> Vec<u32> {
    self
      .arg_ty_li
      .iter()
      .copied()
      .enumerate()
      .map(|(idx, ty)| type_pg_oid(ty, self.arg_elem_ty_li.get(idx).copied().flatten()))
      .collect()
  }

  /// PostgreSQL `pg_type.oid` for return type, preserving typed arrays.
  pub fn pg_ret_oid(&self) -> u32 {
    type_pg_oid(self.ret_ty, self.ret_elem_ty)
  }

  /// Converts metadata into a [`PluginFuncDef`] for binder resolution.
  pub fn to_plugin_def(&self) -> PluginFuncDef {
    let vol = match self.volatile {
      'i' => PluginVolatility::Immutable,
      's' => PluginVolatility::Stable,
      _ => PluginVolatility::Volatile,
    };
    let arg_ty_li: Vec<_> = self
      .arg_ty_li
      .iter()
      .copied()
      .map(base_to_spi_sql_type)
      .collect();
    let ret_ty = base_to_spi_sql_type(self.ret_ty);
    let mut def = if self.returns_set {
      let out_col_li: Vec<_> = self
        .out_col_li
        .iter()
        .map(|(name, ty)| PluginOutCol {
          name: Cow::Owned(name.clone()),
          ty: base_to_spi_sql_type(*ty),
        })
        .collect();
      CorePluginFuncDef::set(
        self.runtime_key(),
        arg_ty_li,
        ret_ty,
        out_col_li,
        Rc::new(|_, _| Ok(Vec::new())),
      )
    } else {
      CorePluginFuncDef::scalar(
        self.runtime_key(),
        arg_ty_li,
        ret_ty,
        Rc::new(|_, _| Ok(OwnedDatum::Null)),
      )
    };
    def = def.with_strict(self.strict).with_volatility(vol);
    def.to_spi_def()
  }
}

pub(crate) type GinKey = (u64, u64);

/// `(org, database, object name)` key of one Tier-2 object.
pub(crate) type ScopeKey = (OrgId, DatabaseId, String);
/// Memoized `pg_proc.prorettype` entries keyed by `(body digest, return shape)`.
pub(crate) type RetOidMap = HashMap<(u64, u8), RetOidEntry>;
/// Catalog object identifiers keyed by `(table_id, lower_name)`.
pub(crate) type ObjectIdMap = HashMap<(u64, String), u64>;
/// Declarative partition schemes keyed by `(org_id, db_id, parent_table_id)`.
pub(crate) type PartMap = HashMap<(OrgId, DatabaseId, anydb_base::TableId), PartitionEntry>;

/// Arguments for firing statement-level triggers with an external [`EmbedRoutineHost<B>`].
pub(crate) struct StmtTriggerReq<'a, B: KvStore + Clone + 'static> {
  pub table_id: u64,
  pub meta: &'a TableMeta,
  pub event: Event,
  pub timing: Timing,
  pub host: &'a mut EmbedRoutineHost<B>,
  pub capture: Option<&'a mut TransitionCapture>,
  pub spill: &'a mut HioSpill,
  pub engine: &'a EngineCtx<B>,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// Arguments for firing `BEFORE` row triggers.
pub(crate) struct BeforeRowReq<'a, B: KvStore + Clone + 'static> {
  pub set: &'a TriggerSet,
  pub meta: &'a TableMeta,
  pub event: Event,
  pub old: Option<&'a RowImage>,
  pub new: RowImage,
  pub target_col_li: &'a [ColId],
  pub host: &'a mut EmbedRoutineHost<B>,
  pub engine: &'a EngineCtx<B>,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// Arguments for running the unified `AFTER` phase (`AFTER ROW` + `AFTER STATEMENT`).
pub(crate) struct AfterPhaseReq<'a, B: KvStore + Clone + 'static> {
  pub table_id: u64,
  pub meta: &'a TableMeta,
  pub target_col_set_li: Vec<Vec<ColId>>,
  pub after_queue: AfterQueue,
  pub after_spill: HioSpill,
  pub capture: TransitionCapture,
  pub capture_spill: HioSpill,
  pub host: &'a mut EmbedRoutineHost<B>,
  pub after_trigger: &'a Rc<RefCell<AfterTriggerState>>,
  pub role: ReplRole,
  pub engine: &'a EngineCtx<B>,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// One statement-trigger phase invocation.
pub(crate) struct StatementFire<'a, B: KvStore + Clone + 'static> {
  pub(crate) set: &'a TriggerSet,
  pub(crate) meta: &'a TableMeta,
  pub(crate) event: Event,
  pub(crate) timing: Timing,
  pub(crate) host: &'a mut EmbedRoutineHost<B>,
  pub(crate) capture: Option<&'a TransitionCapture>,
  pub(crate) spill: &'a mut HioSpill,
  pub(crate) transition_old: Option<Rc<SharedTransitionSource>>,
  pub(crate) transition_new: Option<Rc<SharedTransitionSource>>,
  pub(crate) phase_mounted: bool,
  pub(crate) role: ReplRole,
  pub(crate) abort: &'a AbortToken,
  pub(crate) budget: TimeoutBudget,
}

/// Root relation of one declarative partition scheme.
#[derive(Clone, Copy)]
pub struct PartitionRoot<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Parent relation name.
  pub table: &'a str,
  /// Logical id of the parent relation.
  pub root_table_id: u64,
  /// Physical id of the parent relation.
  pub root_phys_table_id: i64,
}

/// One child partition attached to a declarative scheme.
pub struct PartitionChild {
  /// Child relation name.
  pub name: String,
  /// Logical id of the child relation.
  pub table_id: u64,
  /// Physical id of the child relation.
  pub phys_table_id: i64,
  /// Partition bound of the child.
  pub bound: PartBound,
}

/// Pre-built KV HNSW index registration.
pub(crate) struct HnswBuiltReq<B: KvStore + Clone + 'static = PendingKvStore> {
  /// Owning organization.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning table id.
  pub table_id: u64,
  /// Owning index id.
  pub index_id: u64,
  /// Indexed column.
  pub col_id: ColId,
  /// Distance metric.
  pub metric: VectorMetric,
  /// Index name.
  pub index_name: String,
  /// Built index instance.
  pub index: KvHnswIndex<HnswGraphConn<B>>,
}

/// One GIN index lookup.
pub struct GinSearchReq<'a> {
  /// Owning table id.
  pub table_id: u64,
  /// Indexed column.
  pub col_id: ColId,
  /// Optional text-search configuration required by the caller.
  pub cfg: Option<TsConfig>,
  /// Parsed text-search query.
  pub query: &'a TsQuery,
  /// Statement timeout budget.
  pub budget: TimeoutBudget,
}
