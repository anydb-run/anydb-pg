use super::*;
use crate::deparse::TriggerMeta as DeparseTriggerMeta;

/// Physical org/database clamp derived from [`SessionAuth`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalClamp {
  /// Pinned org, or `None` for a cluster-wide superuser.
  pub org: Option<OrgId>,
  /// Pinned database, or `None` when every database of the org is visible.
  pub db: Option<DatabaseId>,
}

impl PhysicalClamp {
  /// Whether a row owned by `(org, db)` is visible.
  pub fn admits(self, org: OrgId, db: DatabaseId) -> bool {
    let org_ok = self.org.is_none_or(|pinned| pinned == org);
    let db_ok = self.db.is_none_or(|pinned| pinned == db);
    org_ok && db_ok
  }
}

/// PostgreSQL-projected role metadata exposed in `pg_roles` / `pg_authid`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRoleMeta {
  /// Role identifier inside the tenant.
  pub role_id: RoleId,
  /// Owning tenant identifier.
  pub org_id: OrgId,
  /// Derived PostgreSQL OID in `pg_roles`.
  pub pg_oid: u32,
  /// Role name.
  pub name: String,
  /// Whether this role has cluster superuser authority.
  pub superuser: bool,
  /// Administrative capability bit mask.
  pub cap_mask: CapMask,
  /// Optional database boundary pinned to the role.
  pub allowed_db_id: Option<DatabaseId>,
  /// `ROL CANLOGIN` flag.
  pub can_login: bool,
  /// `ROL CREATEDB` flag.
  pub can_create_db: bool,
  /// `ROL CREATEROLE` flag.
  pub can_create_role: bool,
  /// `ROL BYPASSRLS` flag.
  pub bypass_rls: bool,
  /// `ROL REPLICATION` flag.
  pub can_replicate: bool,
  /// Connection limit (`-1` means unlimited).
  pub conn_limit: i32,
  /// Optional expiration timestamp in microseconds since UNIX epoch.
  pub valid_until_us: Option<i64>,
  /// Timeout ceiling attached to the role.
  pub timeout_ceiling: TimeoutCeiling,
}

impl PgRoleMeta {
  /// Whether this role has cluster-wide or tenant-wide administrative breadth.
  pub const fn is_tenant_admin(&self) -> bool {
    self.superuser || self.cap_mask.raw() != 0
  }
}

/// Immutable authenticated identity of one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionAuth {
  /// Org owning the session.
  pub org_id: OrgId,
  /// Database owning the session.
  pub db_id: DatabaseId,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Capability mask granting tenant-wide operations when non-empty.
  pub cap_mask: CapMask,
  /// Bare database name matching `pg_database.datname`.
  pub db_name: String,
  /// Org name.
  pub org_name: String,
  /// Role name of the effective role (`current_user`).
  pub user_name: String,
  /// Login role name preserved across `SET ROLE` (`session_user`).
  pub login_user_name: String,
  /// Platform user identifier bound to the login, when one exists.
  pub user_id: Option<u64>,
  /// Whether the role is a superuser.
  pub is_superuser: bool,
  /// Whether the role carries `BYPASSRLS`.
  pub bypass_rls: bool,
}

impl SessionAuth {
  /// Builds a database-scoped session.
  pub fn database_scoped(
    org_id: OrgId,
    db_id: DatabaseId,
    role_id: RoleId,
    db_name: impl Into<String>,
    org_name: impl Into<String>,
    user_name: impl Into<String>,
  ) -> Self {
    let user_name = user_name.into();
    Self {
      org_id,
      db_id,
      role_id,
      cap_mask: CapMask::EMPTY,
      db_name: db_name.into(),
      org_name: org_name.into(),
      login_user_name: user_name.clone(),
      user_name,
      user_id: None,
      is_superuser: false,
      bypass_rls: false,
    }
  }

  /// Sets `BYPASSRLS`.
  #[must_use]
  pub const fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.bypass_rls = bypass_rls;
    self
  }

  /// Sets the session capability mask.
  #[must_use]
  pub const fn with_cap_mask(mut self, cap_mask: CapMask) -> Self {
    self.cap_mask = cap_mask;
    self
  }

  /// Records the login role name that `session_user` must keep after `SET ROLE`.
  #[must_use]
  pub fn with_login_user(mut self, login_user_name: impl Into<String>) -> Self {
    self.login_user_name = login_user_name.into();
    self
  }

  /// Records the platform user identifier bound to the login.
  #[must_use]
  pub const fn with_user_id(mut self, user_id: u64) -> Self {
    self.user_id = Some(user_id);
    self
  }

  /// Marks the role as a superuser.
  #[must_use]
  pub const fn with_superuser(mut self, is_superuser: bool) -> Self {
    self.is_superuser = is_superuser;
    self
  }

  /// Whether this session spans all databases of its tenant (either superuser or cap-scoped).
  pub const fn is_tenant_admin(&self) -> bool {
    self.is_superuser || self.cap_mask.raw() != 0
  }

  /// Whether this session is strictly clamped to its current database.
  pub const fn is_db_scoped(&self) -> bool {
    !self.is_superuser && self.cap_mask.raw() == 0
  }

  /// Derives the immutable physical clamp.
  pub const fn clamp(&self) -> PhysicalClamp {
    if self.is_superuser {
      PhysicalClamp {
        org: None,
        db: None,
      }
    } else if self.cap_mask.raw() != 0 {
      PhysicalClamp {
        org: Some(self.org_id),
        db: None,
      }
    } else {
      PhysicalClamp {
        org: Some(self.org_id),
        db: Some(self.db_id),
      }
    }
  }

  /// Whether this session may read rows owned by `(org, db)`.
  pub fn admits(&self, org: OrgId, db: DatabaseId) -> bool {
    self.clamp().admits(org, db)
  }

  /// Rejects every write against a virtual relation.
  pub fn reject_write(&self, relation: &str) -> Result<()> {
    Err(Error::ReadOnly(String::from(relation)))
  }
}

/// One per-node live raw usage counter row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageCounter {
  /// Org owning the counter.
  pub org_id: OrgId,
  /// Database owning the counter.
  pub db_id: DatabaseId,
  /// TiKV node that accumulated it.
  pub node_id: u32,
  /// Signed logical storage byte change.
  pub storage_byte: i64,
  /// Committed user rows read from storage.
  pub read_row_cnt: u64,
  /// Committed user rows written to storage.
  pub write_row_cnt: u64,
  /// Logical bytes read from storage.
  pub read_byte: u64,
  /// Logical bytes written to storage.
  pub write_byte: u64,
}

/// One hourly raw usage bucket row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageBucket {
  /// Org owning the bucket.
  pub org_id: OrgId,
  /// Database owning the bucket.
  pub db_id: DatabaseId,
  /// TiKV node that accumulated it.
  pub node_id: u32,
  /// Bucket start, in seconds since the Unix epoch.
  pub bucket_start: i64,
  /// Signed logical storage byte change in the bucket.
  pub storage_byte: i64,
  /// Committed user rows read in the bucket.
  pub read_row_cnt: u64,
  /// Committed user rows written in the bucket.
  pub write_row_cnt: u64,
}

/// One per-table storage row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TableUsage {
  /// Org owning the table.
  pub org_id: OrgId,
  /// Database owning the table.
  pub db_id: DatabaseId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Heap bytes.
  pub storage_byte: u64,
  /// Index bytes.
  pub index_byte: u64,
}

/// Raw metering snapshot consumed by the usage views and size functions.
#[derive(Debug, Clone, Default)]
pub struct UsageSnapshot {
  /// Current per-node counters.
  pub current_li: Vec<UsageCounter>,
  /// Hourly buckets.
  pub bucket_li: Vec<UsageBucket>,
  /// Per-table counters.
  pub table_li: Vec<TableUsage>,
  /// Materialized database summaries loaded in O(1) per database.
  pub db_summary_li: Vec<UsageDbSummary>,
  /// Materialized user summaries visible to the session.
  pub user_summary_li: Vec<UsageUserSummary>,
  /// Materialized organization summaries visible to the session.
  pub org_summary_li: Vec<UsageOrgSummary>,
}

impl UsageSnapshot {
  /// Sums the current counters visible under `session`.
  pub fn current_for(
    &self,
    session: &SessionAuth,
    org: OrgId,
    db: DatabaseId,
    _now_ts: i64,
  ) -> UsageCounter {
    let mut total = UsageCounter {
      org_id: org,
      db_id: db,
      ..UsageCounter::default()
    };
    if !session.admits(org, db) {
      return total;
    }
    for counter in &self.current_li {
      if counter.org_id != org || counter.db_id != db {
        continue;
      }
      total.node_id = counter.node_id;
      total.storage_byte = total.storage_byte.saturating_add(counter.storage_byte);
      total.read_row_cnt = total.read_row_cnt.saturating_add(counter.read_row_cnt);
      total.write_row_cnt = total.write_row_cnt.saturating_add(counter.write_row_cnt);
      total.read_byte = total.read_byte.saturating_add(counter.read_byte);
      total.write_byte = total.write_byte.saturating_add(counter.write_byte);
    }
    total
  }

  /// Storage bytes of one table.
  pub fn table_byte(&self, org: OrgId, db: DatabaseId, table_id: TableId) -> u64 {
    self
      .table_li
      .iter()
      .filter(|row| row.org_id == org && row.db_id == db && row.table_id == table_id)
      .map(|row| row.storage_byte.saturating_add(row.index_byte))
      .fold(0_u64, u64::saturating_add)
  }

  /// Materialized summary of one database, when preloaded.
  #[must_use]
  pub fn db_summary_for(&self, org: OrgId, db: DatabaseId) -> Option<&UsageDbSummary> {
    self
      .db_summary_li
      .iter()
      .find(|row| row.org_id == org && row.db_id == db)
  }

  /// Materialized summary of one organization, when preloaded.
  #[must_use]
  pub fn org_summary_for(&self, org: OrgId) -> Option<&UsageOrgSummary> {
    self.org_summary_li.iter().find(|row| row.org_id == org)
  }

  /// Heap plus index bytes of one database.
  pub fn database_byte(
    &self,
    session: &SessionAuth,
    org: OrgId,
    db: DatabaseId,
    now_ts: i64,
  ) -> u64 {
    let counter = self.current_for(session, org, db, now_ts);
    u64::try_from(counter.storage_byte).unwrap_or(0)
  }

  /// Hourly buckets visible under `session`, clamped to a time range.
  pub fn bucket_li_for(
    &self,
    session: &SessionAuth,
    org: OrgId,
    db: DatabaseId,
    range: Option<Range<i64>>,
  ) -> impl Iterator<Item = &UsageBucket> {
    self.bucket_li.iter().filter(move |row| {
      row.org_id == org
        && row.db_id == db
        && session.admits(org, db)
        && range
          .as_ref()
          .is_none_or(|window| window.contains(&row.bucket_start))
    })
  }
}

/// One user-defined routine exposed through `pg_proc`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutineMeta {
  /// `pg_proc.oid`.
  pub oid: u32,
  /// `pg_proc.proname`.
  pub name: String,
  /// `pg_proc.pronamespace`.
  pub namespace_oid: u32,
  /// `pg_proc.proargtypes`, one type OID per input argument.
  pub arg_ty_li: Vec<u32>,
  /// `pg_proc.proallargtypes`; empty when every argument is `IN`.
  pub all_arg_ty_li: Vec<u32>,
  /// `pg_proc.proargmodes`; parallel to `all_arg_ty_li`.
  pub arg_mode_li: Vec<char>,
  /// `pg_proc.proargnames`, one name per argument.
  pub arg_name_li: Vec<String>,
  /// `pg_proc.proargdefaults` expression texts, in declaration order.
  pub arg_default_li: Vec<String>,
  /// `pg_proc.pronargdefaults`; may exceed `arg_default_li.len()` when the
  /// catalog retains the count but not the expression text.
  pub narg_defaults: i16,
  /// `pg_proc.proconfig` settings in `name=value` form.
  pub config_li: Vec<String>,
  /// `pg_proc.prorettype`.
  pub rettype: u32,
  /// `pg_proc.prokind`.
  pub kind: char,
  /// `pg_proc.proretset`.
  pub retset: bool,
  /// `pg_proc.provolatile`.
  pub volatile: char,
  /// `pg_proc.proisstrict`.
  pub strict: bool,
  /// `pg_proc.prosecdef`.
  pub secdef: bool,
  /// `pg_proc.prolang`.
  pub lang: u32,
  /// `pg_proc.prosrc`.
  pub src: String,
  /// Roles holding `EXECUTE`; role `0` is `PUBLIC`.
  ///
  /// An empty vector is the fully revoked ACL and denies every role. A
  /// routine that keeps PostgreSQL's implicit `PUBLIC` grant must record the
  /// explicit `PUBLIC_ROLE_ID(0)` entry instead, so the engine registration
  /// point has to send `vec![PUBLIC_ROLE_ID]` for such routines (r4e2b2).
  pub execute_grantee_li: Vec<RoleId>,
}

/// Installed extension row backing `pg_extension`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionMeta {
  /// Catalog OID (`pg_extension.oid`).
  pub oid: u32,
  /// Extension name (`extname`).
  pub name: String,
  /// Owner role OID (`extowner`).
  pub owner: u32,
  /// Target schema OID (`extnamespace`).
  pub schema_oid: u32,
  /// Relocatable flag (`extrelocatable`).
  pub relocatable: bool,
  /// Installed version (`extversion`).
  pub version: String,
}

/// Available extension row backing `pg_available_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableExtensionMeta {
  /// Extension name (`name`).
  pub name: String,
  /// Default version (`default_version`).
  pub default_version: String,
  /// Currently installed version (`installed_version`).
  pub installed_version: Option<String>,
  /// Comment string (`comment`).
  pub comment: String,
}

/// One table listed by a publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationTableMeta {
  /// Schema owning the table.
  pub schema: String,
  /// Table name.
  pub name: String,
  /// Optional published column list (`pg_publication_tables.attnames`).
  pub attnames: Option<String>,
  /// Optional row filter (`pg_publication_tables.rowfilter`).
  pub rowfilter: Option<String>,
}

/// Publication descriptor backing `pg_publication`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationMeta {
  /// `pg_publication.oid`.
  pub oid: u32,
  /// `pg_publication.pubname`.
  pub name: String,
  /// `pg_publication.pubowner`.
  pub owner_oid: u32,
  /// `pg_publication.puballtables`.
  pub all_tables: bool,
  /// Explicitly listed tables.
  pub table_li: Vec<PublicationTableMeta>,
}

/// Subscription descriptor backing `pg_subscription` and `pg_stat_subscription`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionMeta {
  /// `pg_subscription.oid`.
  pub oid: u32,
  /// `pg_subscription.subname`.
  pub name: String,
  /// `pg_subscription.subowner`.
  pub owner_oid: u32,
  /// `pg_subscription.subenabled`.
  pub enabled: bool,
  /// `pg_subscription.subslotname`.
  pub slot_name: Option<String>,
  /// `pg_subscription.subconninfo`.
  pub conninfo: String,
  /// `pg_subscription.subpublications`.
  pub pub_li: Vec<String>,
  /// `pg_subscription.subbinary`.
  pub binary: bool,
  /// Whether a worker is attached and receiving changes.
  pub active: bool,
  /// Backend pid of the attached worker, or zero.
  pub worker_pid: i32,
  /// Last position received from the publisher.
  pub received_lsn: u64,
  /// Latest position reached by the worker.
  pub latest_end_lsn: u64,
}

/// Logical replication slot descriptor backing `pg_replication_slots`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationSlotMeta {
  /// `slot_name`.
  pub name: String,
  /// Output plugin.
  pub plugin: String,
  /// `slot_type`, always `logical` here.
  pub slot_type: String,
  /// Database OID the slot belongs to.
  pub datoid: u32,
  /// Database name.
  pub database: Option<String>,
  /// Whether the slot is temporary.
  pub temporary: bool,
  /// Whether a stream currently owns the slot.
  pub active: bool,
  /// Backend pid of the active stream.
  pub active_pid: Option<i32>,
  /// `restart_lsn`.
  pub restart_lsn: u64,
  /// `confirmed_flush_lsn`.
  pub confirmed_flush_lsn: u64,
  /// Whether two-phase decoding was negotiated.
  pub two_phase: bool,
  /// Whether the slot survives failover.
  pub failover: bool,
  /// Wall-clock seconds when the slot went inactive.
  pub inactive_since: Option<i64>,
}

/// User-defined trigger descriptor backing `pg_trigger` and `pg_get_triggerdef`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerMeta {
  /// `pg_trigger.oid`.
  pub oid: u32,
  /// `pg_trigger.tgrelid`.
  pub table_oid: u32,
  /// `pg_trigger.tgfoid`.
  pub function_oid: u32,
  /// `pg_trigger.tgname`.
  pub name: String,
  /// Schema owning the target relation.
  pub schema: String,
  /// Target relation name.
  pub table: String,
  /// `B` before, `A` after or `I` instead of.
  pub timing: char,
  /// Whether the trigger fires once per row.
  pub for_each_row: bool,
  /// Watched events in `I`, `U`, `D`, `T` notation.
  pub event_li: Vec<char>,
  /// `UPDATE OF` column attribute numbers (`pg_trigger.tgattr`).
  pub update_col_li: Vec<i16>,
  /// `UPDATE OF` column names for `pg_get_triggerdef`.
  pub update_col_name_li: Vec<String>,
  /// `WHEN (...)` predicate source.
  pub when_expr: Option<String>,
  /// Trigger function, optionally schema-qualified.
  pub function: String,
  /// Function arguments in source notation.
  pub arg_li: Vec<String>,
  /// `pg_trigger.tgenabled`.
  pub enabled: char,
  /// `pg_trigger.tgoldtable`.
  pub old_table: Option<String>,
  /// `pg_trigger.tgnewtable`.
  pub new_table: Option<String>,
  /// Whether declared with `CREATE CONSTRAINT TRIGGER`.
  pub is_constraint: bool,
  /// `pg_trigger.tgconstraint`.
  pub constraint_oid: u32,
  /// `pg_trigger.tgconstrrelid`.
  pub constr_rel_oid: u32,
  /// Schema of `FROM` referenced table for `pg_get_triggerdef`.
  pub constr_rel_schema: Option<String>,
  /// Name of `FROM` referenced table for `pg_get_triggerdef`.
  pub constr_rel_table: Option<String>,
  /// `pg_trigger.tgdeferrable`.
  pub deferrable: bool,
  /// `pg_trigger.tginitdeferred`.
  pub initially_deferred: bool,
}

impl TriggerMeta {
  /// `pg_trigger.tgtype` bitmap.
  pub fn tgtype(&self) -> i16 {
    let mut flag = 0i16;
    if self.for_each_row {
      flag |= 1;
    }
    flag |= match self.timing {
      'B' => 2,
      'I' => 64,
      _ => 0,
    };
    for event in &self.event_li {
      flag |= match event {
        'I' => 4,
        'D' => 8,
        'U' => 16,
        'T' => 32,
        _ => 0,
      };
    }
    flag
  }
}

/// Projects one catalog trigger onto the deparser's descriptor.
pub(crate) fn trigger_deparse_meta(trigger: &TriggerMeta) -> DeparseTriggerMeta {
  let timing = match trigger.timing {
    'B' => TriggerTiming::Before,
    'I' => TriggerTiming::InsteadOf,
    _ => TriggerTiming::After,
  };
  let event_li = trigger
    .event_li
    .iter()
    .filter_map(|event| match event {
      'I' => Some(TriggerEvent::Insert),
      'U' => Some(TriggerEvent::Update),
      'D' => Some(TriggerEvent::Delete),
      'T' => Some(TriggerEvent::Truncate),
      _ => None,
    })
    .collect();
  DeparseTriggerMeta {
    is_constraint: trigger.is_constraint,
    name: trigger.name.clone(),
    schema: trigger.schema.clone(),
    table: trigger.table.clone(),
    timing,
    event_li,
    update_col_li: trigger.update_col_name_li.clone(),
    for_each_row: trigger.for_each_row,
    old_table: trigger.old_table.clone(),
    new_table: trigger.new_table.clone(),
    constr_rel_schema: trigger.constr_rel_schema.clone(),
    constr_rel_table: trigger.constr_rel_table.clone(),
    deferrable: trigger.deferrable,
    initially_deferred: trigger.initially_deferred,
    when_expr: trigger.when_expr.clone(),
    function: trigger.function.clone(),
    arg_li: trigger.arg_li.clone(),
  }
}

/// One live backend visible in cluster-wide `pg_stat_activity`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityMeta {
  /// Org owning the backend.
  pub org_id: OrgId,
  /// Database owning the backend.
  pub db_id: DatabaseId,
  /// `pg_stat_activity.datid`.
  pub datid: u32,
  /// `pg_stat_activity.datname`.
  pub datname: String,
  /// Backend process identifier.
  pub pid: i32,
  /// Parallel leader pid.
  pub leader_pid: Option<i32>,
  /// `usesysid` of the authenticated role.
  pub usesysid: u32,
  /// `usename` of the authenticated role.
  pub usename: String,
  /// Client-reported application name.
  pub application_name: String,
  /// Client address.
  pub client_addr: Option<String>,
  /// Resolved client host name.
  pub client_hostname: Option<String>,
  /// Client port.
  pub client_port: Option<i32>,
  /// Unix seconds when the backend started.
  pub backend_start: i64,
  /// Unix seconds when the current transaction started.
  pub xact_start: Option<i64>,
  /// Unix seconds when the current query started.
  pub query_start: Option<i64>,
  /// Unix seconds of the last state change.
  pub state_change: Option<i64>,
  /// Wait event category.
  pub wait_event_type: Option<String>,
  /// Wait event name.
  pub wait_event: Option<String>,
  /// Backend state such as `active` or `idle`.
  pub state: String,
  /// Current transaction id.
  pub backend_xid: Option<u32>,
  /// Oldest retained transaction id.
  pub backend_xmin: Option<u32>,
  /// Query identifier.
  pub query_id: Option<i64>,
  /// Current or last query text.
  pub query: String,
  /// Backend kind such as `client backend`.
  pub backend_type: String,
}

/// One WAL sender visible in cluster-wide `pg_stat_replication`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationMeta {
  /// Org owning the sender.
  pub org_id: OrgId,
  /// Database the sender replicates.
  pub db_id: DatabaseId,
  /// WAL sender pid.
  pub pid: i32,
  /// `usesysid` of the replication role.
  pub usesysid: u32,
  /// `usename` of the replication role.
  pub usename: String,
  /// Standby-reported application name.
  pub application_name: String,
  /// Client address.
  pub client_addr: Option<String>,
  /// Resolved client host name.
  pub client_hostname: Option<String>,
  /// Client port.
  pub client_port: Option<i32>,
  /// Unix seconds when the WAL sender started.
  pub backend_start: i64,
  /// Oldest transaction id the standby still needs.
  pub backend_xmin: Option<u32>,
  /// Streaming state such as `streaming`.
  pub state: String,
  /// Last LSN sent.
  pub sent_lsn: Option<u64>,
  /// Last LSN written by the standby.
  pub write_lsn: Option<u64>,
  /// Last LSN flushed by the standby.
  pub flush_lsn: Option<u64>,
  /// Last LSN replayed by the standby.
  pub replay_lsn: Option<u64>,
  /// Write lag in microseconds.
  pub write_lag: Option<i64>,
  /// Flush lag in microseconds.
  pub flush_lag: Option<i64>,
  /// Replay lag in microseconds.
  pub replay_lag: Option<i64>,
  /// Synchronous commit priority.
  pub sync_priority: i32,
  /// Synchronous commit state.
  pub sync_state: String,
  /// Unix seconds of the last standby reply.
  pub reply_time: Option<i64>,
}

/// Signal delivered to one backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendSignalKind {
  /// Cancel the running query but keep the session.
  Cancel,
  /// Terminate the session.
  Terminate,
}

/// One cross-node backend signal request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackendSignal {
  /// Org owning the target backend.
  pub org_id: OrgId,
  /// Database owning the target backend.
  pub db_id: DatabaseId,
  /// Target backend pid.
  pub pid: i32,
  /// Signal to deliver.
  pub kind: BackendSignalKind,
}
