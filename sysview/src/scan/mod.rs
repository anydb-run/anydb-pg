//! Streaming virtual system table scanner.
//!
//! [`VirtualSysTableScan`] resolves an OID or `(relnamespace, relname)`
//! predicate to a single catalog point read before producing any row. Without
//! such a predicate it walks scopes one object at a time, emitting bounded
//! chunks, so memory stays constant while a schema with millions of tables is
//! enumerated.

use core::{
  cell::RefCell,
  fmt::Write as _,
  future::Future,
  mem::{replace, size_of, take},
};
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, IndexId, OidMap, OrgId, OwnedDatum, RoleId, SchemaId, SqlArray, SqlType,
  TimeoutCeiling,
};
use anydb_catalog::{
  ConstraintKind, ConstraintMeta, EnumTypeMeta, FkAction, FkMatch, GeneratedKind, IndexKind,
  IndexMeta, TableMeta, oid_key,
};
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_sql_ir::PolicyCommand;
use hio_sync::Notify;
use ihash::{HashMap, HashSet};

use crate::{
  acl_item::{AclBitKind, format_acl_array_datum},
  advisory::AdvisoryLockState,
  datum::{self, Row},
  dict::{self, DictRowList, PROC_LI, type_by_oid},
  error::{Error, Result},
  guc::GucState,
  oid::{DbOidCache, DerivedOidMap, cached_db_oid_map, missing_pk_constraint},
  relation::{
    ANYDB_SCHEMA, ANYDB_SCHEMA_ID, BillingKind, CRON_SCHEMA, CRON_SCHEMA_ID, CatalogKind, DictKind,
    FIRST_NORMAL_OBJECT_ID, INFORMATION_SCHEMA, InfoKind, PG_CATALOG, RELATION_LI, RelKind,
    RelSource, RelationSpec, relation, relation_by_oid, relation_in,
  },
  source::{
    ActivityMeta, DefaultAclMeta, ExtensionMeta, MetaSource, OBJ_ACL_DB, OBJ_ACL_SCHEMA,
    OBJ_ACL_SEQUENCE, OBJ_ACL_VIEW, ReplicationMeta, RoutineMeta, SessionAuth, TriggerMeta,
    UsageBucket, UsageCounter, UsageSnapshot, schema_pg_oid,
  },
};

/// Host callback reserving values for queued sequence requests.
///
/// A static generic trait keeps the engine's reservation runtime monomorphized
/// into the host without a `dyn` table or a boxed future.
pub trait SequenceRefill {
  /// Reserves the value requested by a failed `nextval` call.
  fn refill(&self) -> impl Future<Output = Result<()>>;
}

/// One `set_config` write staged for the owning session.
///
/// The scanner never mutates session state directly: a successful statement
/// drains these writes into the session GUC map, and a failed one discards them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GucWrite {
  /// Lower-cased setting name.
  pub key: String,
  /// New value, or `None` when the setting was reset.
  pub value: Option<String>,
  /// Whether the write is transaction-local (`SET LOCAL`).
  pub is_local: bool,
}

/// Session-local metadata the scanner needs beyond the catalog.
#[derive(Debug, Clone)]
pub struct SysContext {
  /// Immutable authenticated identity and its physical clamp.
  pub session: SessionAuth,
  /// Current wall clock in seconds since the Unix epoch.
  pub now_ts: i64,
  /// Backend process id.
  pub backend_pid: i32,
  /// Current GUC values.
  pub setting_li: Vec<(String, String)>,
  /// Shared session and transaction-local GUC overlay.
  pub(crate) guc: Rc<RefCell<GucState>>,
  /// Metering counters.
  pub usage: UsageSnapshot,
  /// Advisory lock table of the owning engine core.
  pub advisory: Option<Rc<RefCell<AdvisoryLockState>>>,
  /// Cluster lease-store replay state used instead of the local table.
  pub(crate) advisory_remote: Option<Rc<crate::AdvisoryRemote>>,
  /// Sequence counters of the owning engine core.
  pub sequence: Option<Rc<RefCell<crate::SequenceState>>>,
  /// Contended advisory lock notifier stashed for the async executor.
  pub advisory_wait: Rc<RefCell<Option<Rc<Notify>>>>,
  /// Staged `set_config` writes forwarded to the owning session.
  pub(crate) guc_write_li: Option<Rc<RefCell<Vec<GucWrite>>>>,
  /// Role membership pairs `(granted role, member role)` of the org.
  pub(crate) role_member_li: Vec<(String, String)>,
  /// Channels this session is currently `LISTEN`ing on.
  pub listening_channel_li: Vec<String>,
  /// Derived-OID maps cached per `(org_id, db_id)` and catalog epoch.
  pub(crate) oid_cache: RefCell<DbOidCache>,
}

impl SysContext {
  /// Builds a context with the default settings a fresh session sees.
  pub fn new(session: SessionAuth, now_ts: i64, backend_pid: i32) -> Self {
    Self {
      session,
      now_ts,
      backend_pid,
      setting_li: vec![
        (String::from("server_version"), String::from("19.0")),
        (String::from("server_version_num"), String::from("190000")),
        (String::from("server_encoding"), String::from("UTF8")),
        (String::from("client_encoding"), String::from("UTF8")),
        (String::from("DateStyle"), String::from("ISO, MDY")),
        (String::from("TimeZone"), String::from("UTC")),
        (String::from("search_path"), String::from("public")),
        (
          String::from("standard_conforming_strings"),
          String::from("on"),
        ),
        (String::from("integer_datetimes"), String::from("on")),
        (String::from("max_identifier_length"), String::from("63")),
        (
          String::from("transaction_isolation"),
          String::from("read committed"),
        ),
        (
          String::from("default_transaction_isolation"),
          String::from("read committed"),
        ),
        (String::from("transaction_read_only"), String::from("off")),
        (
          String::from("default_transaction_read_only"),
          String::from("off"),
        ),
        (
          String::from("session_replication_role"),
          String::from("origin"),
        ),
        (String::from("max_connections"), String::from("100")),
        (String::from("application_name"), String::new()),
      ],
      guc: Rc::new(RefCell::new(GucState::default())),
      usage: UsageSnapshot::default(),
      advisory: None,
      advisory_remote: None,
      sequence: None,
      advisory_wait: Rc::new(RefCell::new(None)),
      guc_write_li: None,
      role_member_li: Vec::new(),
      listening_channel_li: Vec::new(),
      oid_cache: RefCell::new(HashMap::default()),
    }
  }

  /// Attaches the session sink that receives `set_config` writes.
  #[must_use]
  pub fn with_guc_sink(mut self, guc_write_li: Rc<RefCell<Vec<GucWrite>>>) -> Self {
    self.guc_write_li = Some(guc_write_li);
    self
  }

  /// Attaches the org role membership pairs used to validate `SET ROLE`.
  #[must_use]
  pub fn with_role_member_li(mut self, role_member_li: Vec<(String, String)>) -> Self {
    self.role_member_li = role_member_li;
    self
  }

  /// Attaches the channels this session is currently listening on.
  #[must_use]
  pub fn with_listening_channel_li(mut self, listening_channel_li: Vec<String>) -> Self {
    self.listening_channel_li = listening_channel_li;
    self
  }

  /// Attaches the per-core advisory lock table.
  #[must_use]
  pub fn with_advisory(mut self, advisory: Rc<RefCell<AdvisoryLockState>>) -> Self {
    self.advisory = Some(advisory);
    self
  }

  /// Attaches the cluster lease-store facade that supersedes the local table.
  #[must_use]
  pub fn with_advisory_remote(mut self, advisory_remote: Rc<crate::AdvisoryRemote>) -> Self {
    self.advisory_remote = Some(advisory_remote);
    self
  }

  /// Attaches the per-core sequence counters.
  #[must_use]
  pub fn with_sequence(mut self, sequence: Rc<RefCell<crate::SequenceState>>) -> Self {
    self.sequence = Some(sequence);
    self
  }

  /// Replaces the GUC list.
  pub fn with_setting_li(mut self, setting_li: Vec<(String, String)>) -> Self {
    self.setting_li = setting_li;
    self.guc = Rc::new(RefCell::new(GucState::default()));
    self
  }

  /// Attaches metering counters.
  pub fn with_usage(mut self, usage: UsageSnapshot) -> Self {
    self.usage = usage;
    self
  }

  /// One visible `(org, database)` pair.
  pub(crate) fn scope_li<S: MetaSource>(&self, source: &S) -> Vec<(OrgId, DatabaseId)> {
    let clamp = self.session.clamp();
    let mut scope_li = Vec::new();
    if self.session.is_superuser {
      let mut org_index = 0;
      while let Some(org) = source.org_at(org_index) {
        let mut db_index = 0;
        while let Some(db) = source.database_at(org, db_index) {
          scope_li.push((org, db.db_id));
          db_index += 1;
        }
        org_index += 1;
      }
    } else if self.session.cap_mask.raw() != 0 {
      let mut db_index = 0;
      while let Some(db) = source.database_at(self.session.org_id, db_index) {
        scope_li.push((self.session.org_id, db.db_id));
        db_index += 1;
      }
      if scope_li.is_empty() {
        scope_li.push((self.session.org_id, self.session.db_id));
      }
    } else if clamp.admits(self.session.org_id, self.session.db_id) {
      scope_li.push((self.session.org_id, self.session.db_id));
    }
    scope_li
  }
}

/// Predicate facts pushed into the scanner before any row is produced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Lookup {
  /// `WHERE oid = $1`.
  pub oid: Option<u32>,
  /// `WHERE attrelid = $1`.
  pub attrelid: Option<u32>,
  /// `WHERE relname = $1`.
  pub relname: Option<String>,
  /// `WHERE relnamespace = $1`.
  pub relnamespace: Option<u32>,
}

impl Lookup {
  /// No predicate pushed down.
  pub const fn none() -> Self {
    Self {
      oid: None,
      attrelid: None,
      relname: None,
      relnamespace: None,
    }
  }

  /// `WHERE oid = oid`.
  pub const fn by_oid(oid: u32) -> Self {
    let mut lookup = Self::none();
    lookup.oid = Some(oid);
    lookup
  }

  /// `WHERE attrelid = attrelid`.
  pub const fn by_attrelid(attrelid: u32) -> Self {
    let mut lookup = Self::none();
    lookup.attrelid = Some(attrelid);
    lookup
  }

  /// `WHERE relname = name AND relnamespace = oid`.
  pub fn by_name(name: impl Into<String>, relnamespace: u32) -> Self {
    Self {
      oid: None,
      attrelid: None,
      relname: Some(name.into()),
      relnamespace: Some(relnamespace),
    }
  }

  /// Whether this lookup can resolve one object without enumeration.
  pub const fn is_point(&self) -> bool {
    self.oid.is_some()
      || self.attrelid.is_some()
      || (self.relname.is_some() && self.relnamespace.is_some())
  }

  /// Physical `SYS_META_OID` key that the point lookup must read.
  pub fn sys_meta_oid_key(&self, org: OrgId, db: DatabaseId) -> Option<Vec<u8>> {
    self
      .oid
      .or(self.attrelid)
      .map(|oid| oid_key(org.get(), db.get(), oid))
  }
}

/// Predicate expression the binder can hand to the scanner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SysPredicate {
  /// Always true.
  True,
  /// `oid = value`.
  OidEq(u32),
  /// `attrelid = value`.
  AttrelidEq(u32),
  /// `relname = name`.
  RelnameEq(String),
  /// `relnamespace = oid`.
  RelnamespaceEq(u32),
  /// Conjunction.
  And(Vec<SysPredicate>),
  /// Disjunction; never used for point pruning by itself.
  Or(Vec<SysPredicate>),
}

impl SysPredicate {
  /// Extracts the facts a scan may use for point pruning.
  pub fn lookup(&self) -> Lookup {
    let mut lookup = Lookup::none();
    self.accumulate(&mut lookup);
    lookup
  }

  fn accumulate(&self, lookup: &mut Lookup) {
    match self {
      Self::True | Self::Or(_) => {}
      Self::OidEq(oid) => lookup.oid = Some(*oid),
      Self::AttrelidEq(oid) => lookup.attrelid = Some(*oid),
      Self::RelnameEq(name) => lookup.relname = Some(name.clone()),
      Self::RelnamespaceEq(oid) => lookup.relnamespace = Some(*oid),
      Self::And(item_li) => {
        for item in item_li {
          item.accumulate(lookup);
        }
      }
    }
  }
}

/// One resolved `(org, database)` scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scope {
  pub(crate) org: OrgId,
  pub(crate) db: DatabaseId,
}

/// Cursor of `information_schema.triggers`.
#[derive(Debug, Clone)]
pub(crate) struct InfoTriggerCursor {
  pub(crate) scope: usize,
  pub(crate) index: usize,
  pub(crate) table: Option<Box<TableSnapshot>>,
  pub(crate) fk: usize,
  pub(crate) event: usize,
  pub(crate) phase: u8,
  pub(crate) triggers: Option<Rc<Vec<TriggerMeta>>>,
  pub(crate) trigger: usize,
  pub(crate) trigger_event: usize,
}

/// Cursor of `pg_auth_members` streaming one org at a time.
#[derive(Debug, Clone)]
pub(crate) struct AuthMemberCursor {
  pub(crate) org_li: Vec<OrgId>,
  pub(crate) org_index: usize,
  pub(crate) index: usize,
  pub(crate) oid_by_name: HashMap<String, u32>,
  pub(crate) loaded: bool,
}

/// Cursor of `pg_roles`, `pg_user` or `pg_authid` streaming one org at a time.
#[derive(Debug, Clone)]
pub(crate) struct RoleCursor {
  pub(crate) kind: CatalogKind,
  pub(crate) org_li: Vec<OrgId>,
  pub(crate) org_index: usize,
  pub(crate) index: usize,
}

/// Cursor of `pg_db_role_setting` streaming databases then roles across deduped orgs.
#[derive(Debug, Clone)]
pub(crate) struct DbRoleSettingCursor {
  pub(crate) db_org_li: Vec<OrgId>,
  pub(crate) role_org_li: Vec<OrgId>,
  pub(crate) org_index: usize,
  pub(crate) index: usize,
  pub(crate) in_roles: bool,
}

/// Cursor of streaming billing and usage views with precomputed scope sets.
#[derive(Debug, Clone)]
pub(crate) struct BillingCursor {
  pub(crate) kind: BillingKind,
  pub(crate) scope_index: usize,
  pub(crate) index: usize,
  pub(crate) org_li: Vec<OrgId>,
  pub(crate) scope_set: HashSet<(u64, u64)>,
}

/// Cursor of `pg_class` streaming relations on demand.
#[derive(Debug, Clone)]
pub(crate) struct ClassCursor {
  pub(crate) scope: usize,
  pub(crate) phase: u8,
  pub(crate) index: usize,
  pub(crate) table: Option<Box<TableSnapshot>>,
  pub(crate) inner: usize,
}

/// Cursor of `information_schema.role_table_grants`.
#[derive(Debug, Clone)]
pub(crate) struct InfoRoleGrantCursor {
  pub(crate) scope: usize,
  pub(crate) index: usize,
  pub(crate) table: Option<Box<TableSnapshot>>,
  pub(crate) phase: u8,
  pub(crate) entry: usize,
  pub(crate) privilege: usize,
}

/// Cursor over one relation.
#[derive(Debug, Clone)]
enum State {
  /// Pre-materialized small row set (point lookups and single-row views).
  Buffer { row_li: Vec<Row>, next: usize },
  /// Static dictionary slice.
  Dict { row_li: DictRowList, index: usize },
  /// `pg_class` streaming enumeration.
  Class(Box<ClassCursor>),
  /// `pg_auth_members` streaming enumeration.
  AuthMember(Box<AuthMemberCursor>),
  /// `pg_roles` / `pg_user` / `pg_authid` streaming enumeration.
  Role(Box<RoleCursor>),
  /// `pg_db_role_setting` streaming enumeration.
  DbRoleSetting(Box<DbRoleSettingCursor>),
  /// Billing and usage streaming enumeration.
  Billing(Box<BillingCursor>),
  /// `pg_database`.
  Database { org_index: usize, db_index: usize },
  /// Schema enumeration.
  Schema { scope: usize, index: usize },
  /// Table enumeration with an inner row index.
  Table {
    kind: CatalogKind,
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    inner: usize,
  },
  /// View enumeration.
  View {
    kind: CatalogKind,
    scope: usize,
    index: usize,
  },
  /// View-owned trigger enumeration following table triggers in one scope.
  TriggerView {
    scope: usize,
    index: usize,
    triggers: Option<Rc<Vec<TriggerMeta>>>,
    inner: usize,
  },
  /// Sequence enumeration.
  Sequence {
    kind: CatalogKind,
    scope: usize,
    index: usize,
  },
  /// `information_schema` table enumeration.
  Info {
    kind: InfoKind,
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    inner: usize,
  },
  /// `information_schema.schemata`.
  InfoSchema { scope: usize, index: usize },
  /// `information_schema.views`.
  InfoView { scope: usize, index: usize },
  /// `information_schema.tables`.
  InfoTable {
    scope: usize,
    index: usize,
    phase: u8,
  },
  /// `information_schema.columns`.
  InfoColumn {
    scope: usize,
    index: usize,
    phase: u8,
    table: Option<Box<TableSnapshot>>,
    inner: usize,
  },
  /// `information_schema.key_column_usage`.
  InfoKeyColumn {
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    constraint: usize,
    column: usize,
  },
  /// `information_schema.referential_constraints`.
  InfoReferential {
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    fk: usize,
  },
  /// `information_schema.triggers`.
  InfoTrigger(Box<InfoTriggerCursor>),
  /// `information_schema.sequences`.
  InfoSequence { scope: usize, index: usize },
  /// `information_schema.routines`.
  InfoRoutine {
    scope: usize,
    index: usize,
    phase: u8,
    routines: Option<Rc<Vec<RoutineMeta>>>,
  },
  /// `information_schema.parameters`.
  InfoParameter {
    scope: usize,
    index: usize,
    arg: usize,
    phase: u8,
    routines: Option<Rc<Vec<RoutineMeta>>>,
  },
  /// `information_schema.role_table_grants`.
  InfoRoleGrant(Box<InfoRoleGrantCursor>),
  /// `pg_stat_database` enumeration, one row per visible database.
  StatDatabase { scope: usize },
  /// Nothing to emit.
  Done,
}

impl State {
  /// Rewrites the scope cursor of a per-scope state.
  fn with_scope(self, scope: usize) -> Self {
    match self {
      Self::Schema { index, .. } => Self::Schema { scope, index },
      Self::View { kind, index, .. } => Self::View { kind, scope, index },
      Self::TriggerView {
        index,
        triggers,
        inner,
        ..
      } => Self::TriggerView {
        scope,
        index,
        triggers,
        inner,
      },
      Self::Sequence { kind, index, .. } => Self::Sequence { kind, scope, index },
      Self::InfoSchema { index, .. } => Self::InfoSchema { scope, index },
      Self::InfoView { index, .. } => Self::InfoView { scope, index },
      Self::InfoTable { index, phase, .. } => Self::InfoTable {
        scope,
        index,
        phase,
      },
      Self::InfoColumn {
        index,
        phase,
        table,
        inner,
        ..
      } => Self::InfoColumn {
        scope,
        index,
        phase,
        table,
        inner,
      },
      Self::InfoKeyColumn {
        index,
        table,
        constraint,
        column,
        ..
      } => Self::InfoKeyColumn {
        scope,
        index,
        table,
        constraint,
        column,
      },
      Self::InfoReferential {
        index, table, fk, ..
      } => Self::InfoReferential {
        scope,
        index,
        table,
        fk,
      },
      Self::InfoTrigger(mut cursor) => {
        cursor.scope = scope;
        Self::InfoTrigger(cursor)
      }
      Self::InfoSequence { index, .. } => Self::InfoSequence { scope, index },
      Self::InfoRoutine {
        index,
        phase,
        routines,
        ..
      } => Self::InfoRoutine {
        scope,
        index,
        phase,
        routines,
      },
      Self::InfoParameter {
        index,
        arg,
        phase,
        routines,
        ..
      } => Self::InfoParameter {
        scope,
        index,
        arg,
        phase,
        routines,
      },
      Self::InfoRoleGrant(mut cursor) => {
        cursor.scope = scope;
        Self::InfoRoleGrant(cursor)
      }
      Self::Table {
        kind,
        index,
        table,
        inner,
        ..
      } => Self::Table {
        kind,
        scope,
        index,
        table,
        inner,
      },
      Self::Info {
        kind,
        index,
        table,
        inner,
        ..
      } => Self::Info {
        kind,
        scope,
        index,
        table,
        inner,
      },
      other => other,
    }
  }
}

/// Cached derived-OID map for one database scope.
pub(crate) type ScopeOidMap = (Scope, Rc<DerivedOidMap>);

/// Streaming scan over one virtual relation.
pub struct VirtualSysTableScan<'s, S: MetaSource> {
  source: &'s S,
  ctx: &'s SysContext,
  spec: &'static RelationSpec,
  scope_li: Vec<Scope>,
  lookup: Lookup,
  state: State,
  error: Option<Error>,
  point: bool,
  oid_map: RefCell<Option<ScopeOidMap>>,
}

mod billing;
mod billing_time;
mod catalog_row;
mod class_row;
mod cluster;
mod column_row;
mod composite_row;
mod dict_state;
mod info_row;
mod info_stream;
mod info_stream_extra;
mod oid_state;
mod policy_row;
mod replication;
pub(crate) mod rewrite;
mod role_member;
mod role_row;
mod stream;
mod stream_billing;
mod timezone;
mod type_row;

use self::{
  billing::*, billing_time::*, catalog_row::*, class_row::*, cluster::*, column_row::*,
  info_row::*, oid_state::*, policy_row::*, replication::*, role_member::*, role_row::*,
  stream_billing::*, type_row::*,
};
pub(crate) use self::{catalog_row::effective_index_li, stream::owned_exec_error};
pub use self::{
  info_row::{billing_scan, count_row},
  stream::OwnedVirtualSysTableScan,
};

/// A scan state stays within one cache line.
const _: [(); 1] = [(); (size_of::<State>() <= 48) as usize];
