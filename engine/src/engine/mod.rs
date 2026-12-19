//! Per-core engine wiring: catalog, auto-increment cache and executor state.

mod acl;
mod acl_types;
mod auth_lookup;
mod catalog_view;
mod database;
mod directory;
mod directory_db;
mod id;
mod invalidation;
mod lazy;
mod org;
mod org_cache;
mod persist;
mod plane;
mod provision;
mod runtime;
mod sequence;
mod sidecar_reconcile;
mod storage_usage;
mod subscription;
mod table;
mod util;

use core::{cell::RefCell, result::Result as StdResult, str};
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
  time::Instant,
};

pub(crate) use acl::PgAclState;
pub(crate) use id::NodeCoreSlot;
pub(crate) use acl_types::{
  DefaultAclKey, DefaultAclPayload, LoadedAclState, ObjAclKind, ObjAclPayload, ObjAclTarget,
  ObjOwnerPayload, PRIV_ALL_TABLE, PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP,
  PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE,
  PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE,
  PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE, PRIV_UPDATE, PUBLIC_ROLE_ID,
  RoleDefaultPayload, TableAclGrant, TableAclPayload,
};
use anydb_autoid::{
  AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, SysIdAllocator, TiKvAutoIdStore,
};
use anydb_base::{
  AuthCredential, ColId, DatabaseId, EngineKind, IndexId, KeyspaceSlot, LeaseOwnerId, NodeId,
  OrgId, RoleId, RoleScope, RootScope, SchemaId, SqlType, TableId, TierPolicy, TimeoutBudget,
  TimeoutCeiling, Tso, UsageSlice, cpu::GroupPolicy, now_ms,
};
use anydb_catalog::{
  AdvisoryLockManager, CancelReason, Catalog, CatalogInvalidation, ColumnMeta, ConstraintMeta,
  DatabaseMeta, EnumTypeMeta, Error as CatalogError, FIRST_USER_OID, IndexMeta, MeshLockWake,
  MetaKind, OrgPolicy, RenameDatabaseReq, ReplicaIdentity, SchemaFence, SchemaValidator,
  TableExtList, TableMeta, TxIdAllocator, sub_lease_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, GcTask};
use anydb_exec::AutoIdCache;
use anydb_expr::{CastContext, can_cast};
use anydb_index::{KvHnsw, KvHnswIndex};
use anydb_kv::{
  CoprClient, KeyspaceCodec, KvClient, KvResult, PdClient, TiKvClient, TiKvTransport,
  connect_transport, resolve_keyspace,
};
use anydb_net::{PID_CORE_MAX, pid_core};
use anydb_org::{
  EnabledEngineSet, EngineAllocation, OrgInvalidation, OrgMeta, OrgRole, RoleMember, TiKvOrgStore,
};
use anydb_pg_sysview::{
  BackendSignal, PublicationMeta, PublicationTableMeta, ReplicationSlotMeta, SequenceState,
  SetvalRequest, SubscriptionMeta, TriggerMeta,
};
use anydb_plan::{
  CatalogView, ForeignKey, SchemaMeta, SequenceMeta, SharedPlanCache, TableSnapshot, ViewMeta,
  plan_cache::shared_plan_cache, resolve_role_member,
};
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginRegistry, PluginSet, PluginTypeDef};
use anydb_runtime::{AnyDbConfig, Error, Result, RuntimeMetric};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use anydb_trigger::{Event, Level, Timing};
use anydb_usage::{TiKvUsageStore, UsageSink};
pub(crate) use auth_lookup::{
  DbLookupKey, OrgSnapshot, StartupRoleReject, role_can_access_db, role_member_pair_li,
  startup_role_diag, validate_startup_role,
};
pub(crate) use catalog_view::EmbedCatalog;
use hio::chan::{MAsyncTx, mpmc};
use hio_sync::{AbortSource, AbortToken, Notify};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, hash64};
pub use invalidation::{RuntimeInvalidation, UserRevoke};
#[cfg(test)]
pub(crate) use org_cache::OrgCacheStat;
pub(crate) use org_cache::{PgDbAuth, PgRoleDefault};
pub use provision::PgProvision;
pub(crate) use sidecar_reconcile::SidecarKeyReconcileReq;
pub(crate) use storage_usage::{
  IndexUsageSyncReq, SidecarKind, SidecarReconcileReq, StorageTransitionBatch, StorageTransitionRx,
  StorageTransitionTx, drain_storage_rx,
};
pub use util::{normalize_db_name, seed_id};
pub(crate) use util::{overload_match_score, seed_oid};

use crate::{
  auth::EmbedOrgPlane,
  catalog_store::{self, LoadedDb},
  cluster::{ClusterViewState, LocalAbortHook, PeerDbHook, SessionActivity},
  plugin_host::EmbedPluginHost,
  repl::EmbedReplBackend,
  sql::{CachedPlanEntry, EmbedTable},
  tier2::{PartEntrySnapshot, SqlRoutine, Tier2State},
};

/// Lease lifetime granted to one advisory-lock holder, in milliseconds.
pub(crate) const ADVISORY_LOCK_TTL_MS: u64 = 60_000;

/// Lease lifetime granted to one materialized-view refresh holder, in milliseconds.
pub(crate) const MATVIEW_REFRESH_LEASE_TTL_MS: u64 = 30_000;

/// Renewal interval of a materialized-view refresh lease, in milliseconds.
pub(crate) const MATVIEW_REFRESH_RENEW_MS: u64 = MATVIEW_REFRESH_LEASE_TTL_MS / 3;

/// Lifetime of one locally verified descriptor proof, in milliseconds.
///
/// The proof only skips the commit-time catalog read; it never weakens the
/// durable fence, which a live lease still rechecks on expiry.
pub(crate) const SCHEMA_VALIDATOR_TTL_MS: u64 = 200;

/// Logical identifier of the default `public` schema.
pub const PUBLIC_SCHEMA_ID: u64 = 1;
/// Default schema identifier used by embedded DDL.
pub const DEFAULT_SCHEMA_ID: SchemaId = SchemaId::new(1);
/// High bit reserved for per-session temporary schemas.
pub const TEMP_SCHEMA_FLAG: u64 = 1 << 63;

/// Synthetic schema identifier of one session's `pg_temp` namespace.
#[inline]
pub const fn temp_schema_id(pid: u32) -> SchemaId {
  SchemaId::new(TEMP_SCHEMA_FLAG | pid as u64)
}

/// Relation-name visible schema of one session's temporary namespace.
#[must_use]
pub fn temp_schema_name(pid: u32) -> String {
  format!("pg_temp_{pid}")
}

/// Registered view or materialized view inside one database.
#[derive(Debug, Clone)]
pub struct ViewEntry {
  /// Planner-facing view metadata.
  pub meta: ViewMeta,
  /// Defining `SELECT` query SQL.
  pub query_sql: String,
  /// Whether this entry is a `MATERIALIZED VIEW`.
  pub materialized: bool,
  /// Backing physical table identifier when materialized.
  pub backing_table: Option<TableId>,
  /// Whether the materialized view has been populated.
  pub populated: bool,
  /// Durable monotonic refresh epoch.
  pub refresh_epoch: u64,
  /// Leased exclusive per-view refresh fence while a refresh runs.
  pub refresh_fence: Option<ViewRefreshLease>,
}

/// Leased exclusive materialized-view refresh holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ViewRefreshLease {
  /// Process-unique owner nonce of the refreshing node.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical millisecond when the lease expires.
  pub expire_ms: u64,
  /// Unique fence token guarding one refresh generation.
  pub fence_token: u64,
}

/// Sequence state registered in one database.
#[derive(Debug, Clone)]
pub struct SequenceEntry {
  /// Planner-facing sequence metadata.
  pub meta: SequenceMeta,
  /// Owning `(table_id, col_id)` of a `SERIAL`/identity sequence.
  ///
  /// Persisted at creation so `nextval`/`setval` resolve the shared DML column
  /// key without scanning tables or reconstructing the sequence name.
  pub owned_by: Option<(TableId, ColId)>,
  /// Whether this sequence is the allocator of a `SERIAL`/identity column
  /// created together with its table.
  ///
  /// Only such a sequence shares the durable column watermark. An independent
  /// sequence attached later through `ALTER SEQUENCE ... OWNED BY` records
  /// [`Self::owned_by`] for dependency cascades alone and keeps its own
  /// `(0, pg_oid)` allocation key, so it never rewinds the owning column.
  pub binds_column_auto_id: bool,
  /// Last allocated value (`nextval`).
  pub current_val: i64,
  /// Whether `nextval` has already advanced once.
  pub called: bool,
  /// Persisted revision of the durable cursor and options.
  pub revision: u64,
}

/// One incremental privilege update of a single role on one object.
///
/// The catalog applies it to the latest committed bitmap, so concurrent
/// `GRANT`/`REVOKE` statements compose instead of overwriting each other.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableAclDelta {
  /// Updated grantee.
  pub role_id: RoleId,
  /// Role that issued this grant or revocation.
  pub grantor: RoleId,
  /// Privilege bits to add.
  pub grant_bits: u16,
  /// Grant-option bits to add.
  pub grant_option_bits: u16,
  /// Privilege bits to remove.
  pub revoke_bits: u16,
  /// Grant-option bits to remove without revoking the base privilege.
  pub revoke_grant_option_bits: u16,
  /// Whether a revocation by owner/superuser applies across all grantors.
  pub match_any_grantor: bool,
}

/// One write of a table's single ACL record.
#[derive(Debug)]
pub(crate) enum TableAclUpdate {
  /// Whole-record replacement used by table creation and database cloning.
  Full(Vec<TableAclGrant>),
  /// Per-role bit merges applied against the latest stored bitmap.
  DeltaList(Vec<TableAclDelta>),
  /// Seeds `seed_li` when no record exists yet, then applies `delta_li`.
  SeedAndDelta {
    seed_li: Vec<TableAclGrant>,
    delta_li: Vec<TableAclDelta>,
  },
}

/// Logical replication publication registered in one database.
#[derive(Debug, Clone)]
pub struct PublicationEntry {
  /// Persisted PostgreSQL object identifier (`SYS_META_PUB`).
  pub pg_oid: u32,
  /// Publication name.
  pub name: String,
  /// Whether `FOR ALL TABLES` was specified.
  pub all_table: bool,
  /// Explicit table names when not `FOR ALL TABLES`.
  pub table_name_li: Vec<String>,
}

/// Logical replication subscription registered in one database.
#[derive(Debug, Clone)]
pub struct SubscriptionEntry {
  /// Persisted PostgreSQL object identifier (`SYS_META_SUB`).
  pub pg_oid: u32,
  /// Subscription name.
  pub name: String,
  /// Connection string supplied to `CREATE SUBSCRIPTION`.
  pub conninfo: String,
  /// Subscribed publication names.
  pub pub_li: Vec<String>,
  /// Whether replication is enabled.
  pub enabled: bool,
  /// Whether `binary = true` was requested.
  pub binary: bool,
  /// Whether initial `COPY` (`copy_data = true`) was requested.
  pub copy_data: bool,
  /// Whether slot creation (`create_slot = true`) was requested.
  pub create_slot: bool,
  /// Logical replication slot name on the remote publisher.
  pub slot_name: String,
}

/// Initial-copy synchronization phase of one replicated table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubTablePhase {
  /// Table discovered and not yet copied.
  Init,
  /// Snapshot `COPY` is in progress.
  DataCopy,
  /// Snapshot `COPY` finished and incremental streaming applies.
  Ready,
}

impl SubTablePhase {
  /// Stable one-byte wire tag.
  #[inline]
  const fn code(self) -> u8 {
    match self {
      Self::Init => 0,
      Self::DataCopy => 1,
      Self::Ready => 2,
    }
  }

  /// Decodes one wire tag.
  #[inline]
  fn from_code(code: u8) -> Option<Self> {
    match code {
      0 => Some(Self::Init),
      1 => Some(Self::DataCopy),
      2 => Some(Self::Ready),
      _ => None,
    }
  }
}

/// Durable synchronization phase of one subscription table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubTableSyncState {
  /// Schema name reported by the publisher.
  pub schema: String,
  /// Table name reported by the publisher.
  pub table: String,
  /// Current initial-copy phase.
  pub phase: SubTablePhase,
}

/// Durable per-table phases and applied LSN of one inbound subscription.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubscriptionSyncState {
  /// Last publisher LSN acknowledged by a committed inbound transaction.
  pub applied_lsn: u64,
  /// Synchronization phases of the tables known to this subscription.
  pub table_li: Vec<SubTableSyncState>,
}

/// Wire version of a persisted subscription sync row.
const SUB_SYNC_WIRE_VER: u8 = 1;
/// Marker suffix distinguishing sync rows from `SYS_SUB_LEASE` lease rows.
const SUB_SYNC_KEY_TAG: &[u8] = b"sync";
/// Fixed bytes of one serialized table entry besides its two names.
const SUB_SYNC_ENTRY_MIN_LEN: usize = 2 * 4 + 1;

/// Raw TiKV key of one subscription's durable synchronization row.
///
/// The row lives beside inbound subscription leases in `SYS_SUB_LEASE`, with a
/// distinct suffix so it can never alias a lease key. It sits outside the CDC
/// metadata window because every applied transaction advances it.
#[must_use]
pub fn subscription_state_key(org_id: OrgId, db_id: DatabaseId, sub_oid: u32) -> Vec<u8> {
  let mut key = sub_lease_key(org_id.get(), db_id.get(), u64::from(sub_oid));
  key.extend_from_slice(SUB_SYNC_KEY_TAG);
  key
}

impl SubscriptionSyncState {
  /// Phase recorded for one table, or `None` before the table is registered.
  #[must_use]
  pub fn table_phase(&self, schema: &str, table: &str) -> Option<SubTablePhase> {
    self
      .table_li
      .iter()
      .find(|entry| entry.schema == schema && entry.table == table)
      .map(|entry| entry.phase)
  }

  /// Records one table's phase, inserting the table row when absent.
  pub fn set_table_phase(&mut self, schema: &str, table: &str, phase: SubTablePhase) {
    if let Some(entry) = self
      .table_li
      .iter_mut()
      .find(|entry| entry.schema == schema && entry.table == table)
    {
      entry.phase = phase;
      return;
    }
    self.table_li.push(SubTableSyncState {
      schema: schema.to_owned(),
      table: table.to_owned(),
      phase,
    });
  }

  /// Whether one table already completed its snapshot copy.
  #[must_use]
  pub fn is_table_ready(&self, schema: &str, table: &str) -> bool {
    self.table_phase(schema, table) == Some(SubTablePhase::Ready)
  }

  /// Tables of `table_li` that still need the initial snapshot copy.
  #[must_use]
  pub fn pending_table_li(&self, table_li: &[(String, String)]) -> Vec<(String, String)> {
    table_li
      .iter()
      .filter(|(schema, table)| !self.is_table_ready(schema, table))
      .cloned()
      .collect()
  }

  /// Resets every table phase so a recreated slot recopies from the start.
  pub fn reset_phases(&mut self) {
    self.table_li.clear();
  }

  /// Serializes this row into a versioned binary payload.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut w = Vec::with_capacity(13 + self.table_li.len() * 32);
    w.push(SUB_SYNC_WIRE_VER);
    w.extend_from_slice(&self.applied_lsn.to_be_bytes());
    let cnt = u32::try_from(self.table_li.len()).unwrap_or(u32::MAX);
    w.extend_from_slice(&cnt.to_be_bytes());
    for entry in &self.table_li {
      for text in [entry.schema.as_str(), entry.table.as_str()] {
        let len = u32::try_from(text.len()).unwrap_or(u32::MAX);
        w.extend_from_slice(&len.to_be_bytes());
        if len != u32::MAX {
          w.extend_from_slice(text.as_bytes());
        }
      }
      w.push(entry.phase.code());
    }
    w
  }

  /// Decodes a binary payload produced by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns a static description when the payload is truncated, carries an
  /// unknown version or phase, or contains invalid UTF-8.
  pub fn decode(raw: &[u8]) -> StdResult<Self, &'static str> {
    let mut pos = 0_usize;
    match next_u8(raw, &mut pos)? {
      SUB_SYNC_WIRE_VER => {}
      _ => return Err("unsupported subscription sync version"),
    }
    let applied_lsn = next_u64(raw, &mut pos)?;
    let cnt = next_u32(raw, &mut pos)? as usize;
    if cnt > (raw.len().saturating_sub(pos)) / SUB_SYNC_ENTRY_MIN_LEN {
      return Err("subscription sync table count exceeds payload");
    }
    let mut table_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let schema = next_str(raw, &mut pos)?;
      let table = next_str(raw, &mut pos)?;
      let code = next_u8(raw, &mut pos)?;
      let phase = SubTablePhase::from_code(code).ok_or("invalid subscription sync phase")?;
      table_li.push(SubTableSyncState {
        schema,
        table,
        phase,
      });
    }
    if pos != raw.len() {
      return Err("trailing bytes in subscription sync payload");
    }
    Ok(Self {
      applied_lsn,
      table_li,
    })
  }
}

fn next_u8(raw: &[u8], pos: &mut usize) -> StdResult<u8, &'static str> {
  let byte = raw
    .get(*pos)
    .copied()
    .ok_or("truncated subscription sync payload")?;
  *pos += 1;
  Ok(byte)
}

fn next_u32(raw: &[u8], pos: &mut usize) -> StdResult<u32, &'static str> {
  let end = pos
    .checked_add(4)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  Ok(u32::from_be_bytes(
    slice
      .try_into()
      .map_err(|_| "truncated subscription sync payload")?,
  ))
}

fn next_u64(raw: &[u8], pos: &mut usize) -> StdResult<u64, &'static str> {
  let end = pos
    .checked_add(8)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  Ok(u64::from_be_bytes(
    slice
      .try_into()
      .map_err(|_| "truncated subscription sync payload")?,
  ))
}

fn next_str(raw: &[u8], pos: &mut usize) -> StdResult<String, &'static str> {
  let len = next_u32(raw, pos)? as usize;
  let end = pos
    .checked_add(len)
    .ok_or("subscription sync payload offset overflow")?;
  let slice = raw
    .get(*pos..end)
    .ok_or("truncated subscription sync payload")?;
  *pos = end;
  str::from_utf8(slice)
    .map(str::to_owned)
    .map_err(|_| "invalid utf8 in subscription sync payload")
}

/// Schema plus unqualified name of one directory object.
type TableName = (SchemaId, LocalHipStr<'static>);
/// One child foreign key referencing a parent table by folded name and schema.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FkParentKey {
  /// Lower-cased referenced schema name when the constraint is qualified.
  schema: Option<LocalHipStr<'static>>,
  /// Lower-cased referenced table name.
  table: LocalHipStr<'static>,
}

/// One foreign key edge collected in the parent-name lookup index.
#[derive(Debug, Clone)]
struct ChildFkRef {
  child_id: TableId,
  fk: ForeignKey,
}

/// One incoming foreign key reference of a parent table.
///
/// The child descriptor and constraint are snapshotted so DML validation can
/// inspect every referencing table without rescanning the directory.
#[derive(Debug, Clone)]
pub struct IncomingFk {
  /// Referencing child table.
  pub child: TableMeta,
  /// Foreign key declared on the child.
  pub fk: ForeignKey,
}

/// One parent-name lookup key together with the child edge stored under it.
type FkRefMap = HashMap<FkParentKey, Vec<ChildFkRef>>;

/// Indexed objects of one `(OrgId, DatabaseId)` directory domain.
#[derive(Debug, Default)]
struct DbCatalogDomain {
  name: Option<LocalHipStr<'static>>,
  meta: Option<DatabaseMeta>,
  schema_map: HashMap<SchemaId, SchemaMeta>,
  schema_by_name: HashMap<LocalHipStr<'static>, SchemaId>,
  schema_by_name_fold: HashMap<LocalHipStr<'static>, SchemaId>,
  table_by_name: HashMap<TableName, EmbedTable>,
  table_id_index: HashMap<TableId, TableName>,
  table_by_name_fold: HashMap<(SchemaId, LocalHipStr<'static>), TableId>,
  table_any_name_fold: HashMap<LocalHipStr<'static>, Vec<TableId>>,
  table_phys_index: HashMap<(i64, Option<u64>), TableId>,
  view_map: HashMap<TableName, ViewEntry>,
  sequence_map: HashMap<TableName, SequenceEntry>,
  enum_map: HashMap<TableName, EnumTypeMeta>,
  publication_map: HashMap<LocalHipStr<'static>, PublicationEntry>,
  subscription_map: HashMap<LocalHipStr<'static>, SubscriptionEntry>,
  incoming_fk: HashMap<TableId, Vec<IncomingFk>>,
  fk_ref_map: FkRefMap,
  child_fk_key_li: HashMap<TableId, Vec<FkParentKey>>,
  child_parent_li: HashMap<TableId, Vec<TableId>>,
}

/// Allocation policy signature of a sequence.
///
/// Comparing these fields of the resident entry with a freshly loaded one
/// detects remote `ALTER SEQUENCE` and `setval` changes without a parallel
/// signature cache. The local allocation cursor is deliberately excluded: it
/// advances without being persisted, so comparing it would drop healthy
/// `AutoIdCache` windows after every local `nextval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceSpecSig {
  pub pg_oid: u32,
  pub start: i64,
  pub increment_by: i64,
  pub min_value: i64,
  pub max_value: i64,
  pub revision: u64,
}

impl SequenceSpecSig {
  pub(crate) fn from_entry(entry: &SequenceEntry) -> Self {
    Self {
      pg_oid: entry.meta.pg_oid.get(),
      start: entry.meta.start,
      increment_by: entry.meta.increment,
      min_value: entry.meta.min_value,
      max_value: entry.meta.max_value,
      revision: entry.revision,
    }
  }
}

/// Lazily populated per-database catalog view of one core.
///
/// The catalog keys orgs and databases by id, while a login names them. This
/// view holds only the databases a session actually touched; every entry is
/// loaded on demand from [`catalog_store::load_database`]. A scope-local
/// invalidation only marks the scope stale, so the resident rows stay readable
/// until the next entry point replaces them atomically.
#[derive(Debug, Default)]
pub struct OrgCatalog {
  org_by_name: HashMap<LocalHipStr<'static>, OrgId>,
  org_name: HashMap<OrgId, LocalHipStr<'static>>,
  db_by_name: HashMap<(OrgId, LocalHipStr<'static>), DatabaseId>,
  db_map: HashMap<(OrgId, DatabaseId), DbCatalogDomain>,
  /// Orgs whose complete database list has been loaded into this view.
  ///
  /// A single lazy `ensure_db_loaded` inserts one database row without proving
  /// that the org's whole list is resident, so the marker is the only sound
  /// signal for [`EngineCtx::ensure_org_dbs_loaded`].
  org_dbs_loaded: HashSet<OrgId>,
  /// Number of whole-database loads applied by this core.
  full_load_cnt: u64,
  /// Number of incremental refresh batches applied by this core.
  incremental_refresh_cnt: u64,
  /// Number of single-table point refreshes applied by this core.
  table_refresh_cnt: u64,
  /// Number of schema-scoped refreshes applied by this core.
  schema_refresh_cnt: u64,
  /// Number of database-row point refreshes applied by this core.
  database_refresh_cnt: u64,
}

/// Catalog descriptor of one embedded `CREATE TABLE`.
pub struct CreateTableSpec {
  /// Target schema.
  pub schema_id: SchemaId,
  /// Relation name.
  pub name: String,
  /// Column descriptors.
  pub column_li: Vec<ColumnMeta>,
  /// Constraint descriptors.
  pub constraint_li: Vec<ConstraintMeta>,
  /// Secondary indexes.
  pub index_li: Vec<IndexMeta>,
  /// Owning role written into the catalog row.
  pub owner: RoleId,
  /// Whether this is a session-private temporary table.
  pub temporary: bool,
  /// Whether the table is unlogged.
  pub unlogged: bool,
}

/// Fully-qualified name of one relation inside an org database.
#[derive(Clone, Copy)]
pub(crate) struct TableRef<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Relation name.
  pub name: &'a str,
}

/// Optional embedded extensions of one table descriptor.
pub struct TableExt<'a> {
  /// Identity column, when the table declares one.
  pub identity_col: Option<ColId>,
  /// Foreign-key constraints.
  pub fk_li: &'a [ForeignKey],
  /// Owning session of a temporary table.
  pub temp_owner: Option<u32>,
}

/// Login role fields of one `CREATE ROLE`.
pub struct CreateRoleSpec<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Database the role may connect to, when the catalog grants one up front.
  pub allowed_db_id: Option<DatabaseId>,
  /// Role name.
  pub name: &'a str,
  /// Privilege scope.
  pub scope: RoleScope,
  /// Whether the role may log in.
  pub can_login: bool,
  /// `rolcreatedb` equivalent.
  pub can_create_db: bool,
  /// `rolcreaterole` equivalent.
  pub can_create_role: bool,
  /// `rolbypassrls` equivalent.
  pub bypass_rls: bool,
  /// `rolreplication` equivalent.
  pub can_replicate: bool,
  /// SCRAM verifier, when the role can log in.
  pub scram_verifier: Option<Vec<u8>>,
}

/// Builds the shared distributed identity of one serial column.
pub(crate) fn auto_id_key_for_column(
  table: &TableMeta,
  col: ColId,
) -> Result<(AutoIdKey, AutoIdKind)> {
  let kind = table
    .column(col)
    .map_or(AutoIdKind::Int8, |meta| match meta.pg_type {
      SqlType::Int4 => AutoIdKind::Int4,
      _ => AutoIdKind::Int8,
    });
  let key = AutoIdKey::column(
    table.org_id.get(),
    table.db_id.get(),
    table.table_id.get(),
    col.get(),
  );
  Ok((key, kind))
}

use plane::{
  CatalogPlane, ClusterPlane, InvalPlane, LeasePlane, PluginPlane, RuntimePlane, StorePlane,
};
pub(crate) use sequence::{SequenceEvalGuard, SequenceRuntime};

/// One core's engine handles.
type UsageBucketMap = BTreeMap<(u64, u64), UsageSlice>;
/// Local DDL invalidation producer forwarded to the Infra core.
type InvalidationTx = MAsyncTx<mpmc::Ring<CatalogInvalidation>>;
/// Lazy load state of every database a session touched.
type DbStateMap = HashMap<(OrgId, DatabaseId), DbState>;
type SubAbortMap = HashMap<(OrgId, DatabaseId, LocalHipStr<'static>), (u64, AbortSource)>;

/// Lazy load state and invalidation epochs of one `(org_id, db_id)`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DbState {
  /// Monotonic epoch bumped by every scoped invalidation.
  epoch: u64,
  /// Monotonic generation bumped by every invalidation of this database.
  ///
  /// A loader captures the generation before its storage read and only marks
  /// the scope loaded when the generation is unchanged, so an invalidation
  /// arriving across the read is never lost.
  inv_gen: u64,
  /// Generation whose snapshot was last written to the resident view.
  ///
  /// A load that finishes after a newer generation already applied is skipped
  /// instead of rolling the resident view back to its older snapshot.
  applied_inv_gen: Option<u64>,
  /// Generation at which `evict_db_scope_at` evicted this scope.
  evicted_inv_gen: Option<u64>,
  /// Highest storage TSO that observed this database existing in TiKV.
  exist_ts: Tso,
  /// Highest `DatabaseDropped` commit TSO applied to this scope.
  dropped_ts: Tso,
  /// Whether the resident objects match the latest committed catalog.
  loaded: bool,
  /// Whether a full database reload is required.
  needs_full: bool,
  /// Pending point refreshes keyed by `(schema_id, table_id)` with their epoch.
  pending_table: HashMap<(SchemaId, TableId), u64>,
  /// Pending schema-scoped refreshes.
  pending_schema: HashSet<SchemaId>,
  /// Whether the database descriptor itself must be point-refreshed.
  pending_database: bool,
}

/// One local backend registered for cross-node cancellation.
pub(crate) struct CancelReg {
  /// Abort source observed by the owning session.
  pub source: Rc<AbortSource>,
}
pub struct EngineCtx<B: KvClient = TiKvClient> {
  /// Full compute-node ID for leases and usage. Only backend PIDs project it.
  pub node_id: NodeId,
  /// Active storage backend of this core.
  ///
  /// The handle is a static generic, so an injected client keeps monomorphised
  /// storage calls and no storage enum dispatch.
  pub backend: B,
  /// Worker counters exposed by `/metrics`.
  pub metric: Rc<RuntimeMetric>,
  /// PL/pgSQL, trigger, partition, row-security and `NOTIFY` state of this core.
  pub tier2: Tier2State<B>,
  /// Resident catalog, allocators and open stores of this core.
  pub(crate) catalog: CatalogPlane<B>,
  /// Storage wiring of this core: backends, keyspaces and the timestamp source.
  pub(crate) store: StorePlane<B>,
  /// Cluster and session coordination of this core.
  pub(crate) cluster: ClusterPlane<B>,
  /// Runtime knobs, billing and GC control of this core.
  pub(crate) runtime: RuntimePlane,
  /// Node lease, schema proofs and transaction snapshot pins of this core.
  pub(crate) lease: LeasePlane,
  /// Catalog invalidation and org snapshot plumbing of this core.
  pub(crate) inval: InvalPlane<B>,
  /// Plugin registry and native host of this core.
  pub(crate) plugin: PluginPlane,
}

/// Full 32-bit compute-node ID. The PID encoder applies the wire mask.
#[inline]
pub(crate) const fn node_id_wire(node_id: NodeId) -> u32 {
  node_id.get() as u32
}

/// Whether the lease map still holds a verification younger than the lease.
impl<B: KvClient> EngineCtx<B> {
  /// Whether the node-local lease proof accepts `fence` at `now`.
  ///
  /// The validator is zero-RPC: a live lease whose applied version equals the
  /// planned descriptor version skips the commit-time catalog read entirely.
  pub fn is_schema_fence_fresh(&self, fence: &SchemaFence, _now: Instant) -> bool {
    self
      .lease
      .schema_validator
      .check(fence, self.lease_now_ms())
      .is_ok()
  }

  /// Records one successful commit-time verification of `fence`.
  ///
  /// The proof is a short-lived node lease carrying the verified version, so a
  /// later commit can reuse it until the TTL elapses or an invalidation raises
  /// the applied floor.
  pub fn record_schema_fence_verified(&self, fence: &SchemaFence, _now: Instant) {
    let now = self.lease_now_ms();
    // A rejected proof record only costs the next commit one catalog read, so a
    // rejection is reported instead of silently disabling the zero-RPC path.
    if !self.lease.schema_validator.record_table_verified(
      LeaseOwnerId::new(self.node_owner_raw()),
      fence,
      now,
      now.saturating_add(SCHEMA_VALIDATOR_TTL_MS),
    ) {
      log::debug!("anydb: schema proof record was rejected");
    }
  }

  /// Whether the node-local schema proof lease is still live.
  #[cfg(test)]
  pub(crate) fn schema_validator_live(&self) -> bool {
    self.lease.schema_validator.lease_live(self.lease_now_ms())
  }

  /// Current PD TSO physical millisecond projected from the wall clock.
  fn lease_now_ms(&self) -> u64 {
    (now_ms() as i64 + self.lease.tso_wall_offset_ms.get()).max(0) as u64
  }

  /// Attaches the current node-local fence proof to a transaction.
  pub(crate) fn attach_schema_validator(&self, txn: &mut SqlTxn<B>) {
    txn.attach_schema_validator(Rc::clone(&self.lease.schema_validator));
  }

  /// Registers the start timestamp of one live explicit transaction.
  pub(crate) fn register_active_txn(&self, pid: u32, start_ts: u64) {
    if start_ts != 0 {
      id::register_node_snapshot(
        self.node_id.get(),
        self.cluster.core_id.get() as u64,
        u64::from(pid),
        start_ts,
      );
      self.lease.active_txn_ts.borrow_mut().insert(pid, start_ts);
    }
  }

  /// Forgets one transaction that committed or rolled back.
  pub(crate) fn release_active_txn(&self, pid: u32) {
    id::release_node_snapshot(
      self.node_id.get(),
      self.cluster.core_id.get() as u64,
      u64::from(pid),
    );
    self.lease.active_txn_ts.borrow_mut().remove(&pid);
  }

  /// Oldest start timestamp still pinned by a live transaction, or zero.
  ///
  /// Zero means this core holds no explicit snapshot, so it never constrains
  /// the cluster safe point beyond the GC lifetime horizon.
  #[must_use]
  pub fn oldest_active_start_ts(&self) -> u64 {
    let local = self
      .lease
      .active_txn_ts
      .borrow()
      .values()
      .copied()
      .min();
    let node = id::node_oldest_snapshot_ts(self.node_id.get());
    match (local, node) {
      (Some(local), Some(node)) => local.min(node),
      (Some(ts), None) | (None, Some(ts)) => ts,
      (None, None) => 0,
    }
  }

  /// Bound-plan cache shared by every session of this core.
  #[inline]
  pub(crate) fn plan_cache(&self) -> &SharedPlanCache<CachedPlanEntry> {
    &self.runtime.plan_cache
  }

  /// Generation counter incremented whenever the shared plan cache is cleared.
  #[inline]
  pub(crate) fn plan_cache_gen(&self) -> u64 {
    self.runtime.plan_cache_gen.get()
  }

  /// Drops cached plans whose table versions changed in one database.
  pub(crate) fn prune_plan_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    let table_ver_li: Vec<(TableId, u64)> = self
      .catalog
      .dir
      .borrow()
      .table_li(org_id, db_id)
      .map(|(_, table)| (table.meta.table_id, table.meta.table_version))
      .collect();
    self
      .runtime
      .plan_cache
      .borrow_mut()
      .retain_table_versions(org_id, db_id, &table_ver_li);
  }

  /// Drops every cached plan of this core.
  pub(crate) fn clear_plan_cache(&self) {
    self.runtime.plan_cache.borrow_mut().clear();
    self
      .runtime
      .plan_cache_gen
      .set(self.runtime.plan_cache_gen.get().wrapping_add(1));
  }

  /// Observation counters of the shared plan cache: `(hit, miss, len)`.
  #[cfg(test)]
  #[must_use]
  pub(crate) fn plan_cache_stat(&self) -> (u64, u64, usize) {
    let cache = self.runtime.plan_cache.borrow();
    (cache.hit_cnt(), cache.miss_cnt(), cache.len())
  }
}

/// White-box observation handle over one engine's planes.
pub struct EngineProbe<'a, B: KvClient> {
  /// Resident catalog bound to this core.
  pub kv: &'a Rc<Catalog<B>>,
  /// Lazily loaded per-database catalog view of this core.
  pub dir: &'a Rc<RefCell<OrgCatalog>>,
  /// Per-core auto-increment windows.
  pub auto_id: &'a Rc<AutoIdCache<B>>,
  /// Shared coprocessor client when targeting real TiKV.
  pub copr_client: &'a Option<Rc<CoprClient<B>>>,
  /// Resolved keyspace.
  pub keyspace: &'a KeyspaceCodec,
  /// Timestamp source of this core.
  pub tso: &'a EmbedTso<B>,
  /// Advisory-lease manager of this core.
  pub advisory: &'a Rc<AdvisoryLockManager<B>>,
  /// Per-core replay buffer of reserved sequence values.
  pub sequence: &'a Rc<RefCell<SequenceState>>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: &'a RefCell<ClusterViewState>,
  /// Shared per-core transport behind every real TiKV client.
  pub real_transport: &'a Option<TiKvTransport>,
  /// Extension registry of this core.
  pub plugin_reg: &'a Rc<RefCell<PluginRegistry>>,
  /// Table stores opened by DDL and DML of this core.
  pub table_store: &'a RefCell<HashMap<TableId, TableStore>>,
}

impl<B: KvClient> EngineCtx<B> {
  /// Projects the observed handles of this engine's planes.
  pub fn probe(&self) -> EngineProbe<'_, B> {
    EngineProbe {
      kv: &self.catalog.kv,
      dir: &self.catalog.dir,
      auto_id: &self.catalog.auto_id,
      copr_client: &self.store.copr_client,
      keyspace: &self.store.keyspace,
      tso: &self.store.tso,
      advisory: &self.cluster.advisory,
      sequence: &self.catalog.sequence,
      cluster_view: &self.cluster.cluster_view,
      real_transport: &self.store.real_transport,
      plugin_reg: &self.plugin.reg,
      table_store: &self.catalog.table_store,
    }
  }

  /// Returns the plugin registry of this core.
  ///
  /// The registry is core-local state shared by the DDL, executor and catalog
  /// views; callers borrow it only for the duration of one lookup or mutation.
  pub fn plugin_reg(&self) -> &Rc<RefCell<PluginRegistry>> {
    &self.plugin.reg
  }

  /// Installs the shared coprocessor client of this core.
  pub fn install_copr_client(&mut self, copr_client: Rc<CoprClient<B>>) {
    self.store.copr_client = Some(copr_client);
  }
}

/// Registry and lifecycle host of the builtin plugin set.
type PluginPair = (Rc<RefCell<PluginRegistry>>, Rc<EmbedPluginHost>);

/// Builds the builtin plugin registry and host of one core.
///
/// # Errors
///
/// Returns a configuration failure when an auto-installed plugin cannot be
/// registered; a silently empty registry would hide the broken builtin set.
fn init_plugin_set() -> Result<PluginPair> {
  let set = builtin_plugin_set();
  let mut reg = PluginRegistry::new();
  let host = EmbedPluginHost::new();
  host.configure_from_set(&set);
  set
    .populate(&mut reg)
    .map_err(|err| Error::Config(Box::new(err.message.to_string())))?;
  Ok((Rc::new(RefCell::new(reg)), Rc::new(host)))
}

/// Timestamp source of one embedded engine.
///
/// The client owns the single micro-batcher of its transport, so every backend
/// allocates timestamps through the same static `KvClient::tso` seam.
#[derive(Clone)]
pub struct EmbedTso<B: KvClient = TiKvClient>(B);

impl<B: KvClient> EmbedTso<B> {
  /// Wraps one backend as this core's timestamp source.
  #[must_use]
  pub const fn new(client: B) -> Self {
    Self(client)
  }

  /// Allocates one timestamp from the active source.
  ///
  /// # Errors
  ///
  /// Forwards the transport or simulator allocation failure.
  pub async fn tso(&self) -> KvResult<u64> {
    self.0.tso().await
  }
}

#[cfg(test)]
mod tests;
