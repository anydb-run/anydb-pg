//! Static definitions of every virtual system relation.
//!
//! Each [`RelationSpec`] owns its PostgreSQL 19 OID, schema, relation kind,
//! column list and synthesis source. The table is a compile-time slice, so
//! resolving a name costs a short linear scan and allocates nothing.

use anydb_base::{SchemaId, SqlType};

/// Builtin catalog schema.
pub const PG_CATALOG: &str = "pg_catalog";
/// SQL standard information schema.
pub const INFORMATION_SCHEMA: &str = "information_schema";
/// Dedicated AnyDB control-plane schema.
pub const ANYDB_SCHEMA: &str = "anydb";
/// Built-in `pg_cron`-compatible scheduler schema.
pub const CRON_SCHEMA: &str = "cron";

/// Relation kind shown in ``pg_class.relkind``.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelKind {
  /// Ordinary table.
  Table,
  /// View.
  View,
}

impl RelKind {
  /// `pg_class.relkind` character.
  pub const fn as_char(self) -> char {
    match self {
      Self::Table => 'r',
      Self::View => 'v',
    }
  }
}

/// Dictionary-backed relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictKind {
  /// `pg_type`.
  Type,
  /// `pg_operator`.
  Operator,
  /// `pg_proc`.
  Proc,
  /// `pg_am`.
  Am,
  /// `pg_cast`.
  Cast,
  /// `pg_language`.
  Language,
  /// `pg_collation`.
  Collation,
  /// `pg_tablespace`.
  TableSpace,
  /// `pg_aggregate`.
  Aggregate,
  /// `pg_opclass`.
  Opclass,
  /// `pg_opfamily`.
  Opfamily,
  /// `pg_amop`.
  Amop,
  /// `pg_amproc`.
  Amproc,
}

/// Catalog-backed relation synthesized from `SYS_META_*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
  /// `pg_class`.
  Class,
  /// `pg_attribute`.
  Attribute,
  /// `pg_namespace`.
  Namespace,
  /// `pg_index`.
  Index,
  /// `pg_indexes`.
  IndexView,
  /// `pg_statistic_ext`.
  StatisticExt,
  /// `pg_constraint`.
  Constraint,
  /// `pg_attrdef`.
  AttrDef,
  /// `pg_database`.
  Database,
  /// `pg_roles`.
  Role,
  /// `pg_authid`.
  AuthId,
  /// `pg_auth_members`.
  AuthMember,
  /// `pg_inherits`.
  Inherits,
  /// `pg_partitioned_table`.
  PartitionedTable,
  /// `pg_publication`.
  Publication,
  /// `pg_publication_tables`.
  PublicationTable,
  /// `pg_publication_rel`.
  PublicationRel,
  /// `pg_publication_namespace`.
  PublicationNamespace,
  /// `pg_subscription`.
  Subscription,
  /// `pg_subscription_rel`.
  SubscriptionRel,
  /// `pg_replication_slots`.
  ReplicationSlot,
  /// `pg_sequence`.
  Sequence,
  /// `pg_sequences`.
  SequenceView,
  /// `pg_views`.
  View,
  /// `pg_matviews`.
  MatView,
  /// `pg_tables`.
  TableView,
  /// `pg_trigger`.
  Trigger,
  /// `pg_policy`.
  Policy,
  /// `pg_policies`.
  PolicyView,
  /// `pg_rewrite`.
  Rewrite,
  /// `pg_settings`.
  SettingView,
  /// `pg_description`.
  Description,
  /// `pg_shdescription`.
  ShDescription,
  /// `pg_depend`.
  Depend,
  /// `pg_shdepend`.
  ShDepend,
  /// `pg_enum`.
  Enum,
  /// `pg_range`.
  Range,
  /// `pg_conversion`.
  Conversion,
  /// `pg_event_trigger`.
  EventTrigger,
  /// `pg_default_acl`.
  DefaultAcl,
  /// `pg_seclabel`.
  SecLabel,
  /// `pg_seclabels`.
  SecLabelView,
  /// `pg_shseclabel`.
  ShSecLabel,
  /// `pg_db_role_setting`.
  DbRoleSetting,
  /// `pg_extension`.
  Extension,
  /// `pg_available_extensions`.
  AvailableExtensionView,
  /// `pg_stats`.
  StatView,
  /// `pg_locks`.
  LockView,
  /// `pg_prepared_xacts`.
  PreparedXactView,
  /// `pg_foreign_data_wrapper`.
  ForeignDataWrapper,
  /// `pg_foreign_server`.
  ForeignServer,
  /// `pg_foreign_table`.
  ForeignTable,
  /// `pg_user_mapping`.
  UserMapping,
  /// `pg_ts_config`.
  TsConfig,
  /// `pg_ts_dict`.
  TsDict,
  /// `pg_ts_parser`.
  TsParser,
  /// `pg_ts_template`.
  TsTemplate,
  /// `pg_stat_activity`.
  Activity,
  /// `pg_stat_gssapi`.
  StatGssapi,
  /// `pg_stat_database`.
  StatDatabase,
  /// `pg_stat_all_tables`.
  StatAllTable,
  /// `pg_stat_user_tables`.
  StatUserTable,
  /// `pg_statio_all_tables`.
  StatioAllTable,
  /// `pg_stat_all_indexes`.
  StatAllIndex,
  /// `pg_statio_all_indexes`.
  StatioAllIndex,
  /// `pg_statio_all_sequences`.
  StatioAllSequence,
  /// `pg_stat_replication`.
  StatReplication,
  /// `pg_stat_subscription`.
  StatSubscription,
  /// `pg_stat_subscription_stats`.
  StatSubscriptionStats,
  /// `pg_stat_ssl`.
  StatSsl,
  /// `pg_timezone_names`.
  TimeZoneName,
}

/// `information_schema` relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfoKind {
  /// `tables`.
  Table,
  /// `columns`.
  Column,
  /// `views`.
  View,
  /// `schemata`.
  Schema,
  /// `table_constraints`.
  TableConstraint,
  /// `key_column_usage`.
  KeyColumnUsage,
  /// `referential_constraints`.
  ReferentialConstraint,
  /// `check_constraints`.
  CheckConstraint,
  /// `routines`.
  Routine,
  /// `parameters`.
  Parameter,
  /// `triggers`.
  Trigger,
  /// `sequences`.
  Sequence,
  /// `role_table_grants`.
  RoleTableGrant,
}

/// Billing / metering view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BillingKind {
  /// `pg_stat_org_usage` (9001).
  OrgUsage,
  /// `pg_stat_database_usage` (9002).
  DatabaseUsage,
  /// `pg_billing_usage_hourly` (9003).
  UsageHourly,
  /// `pg_billing_usage_daily` (9004).
  UsageDaily,
  /// `pg_billing_current` (9005).
  Current,
  /// `pg_stat_user_usage` (9006).
  UserUsage,
}

/// Shared control-plane relation under the `anydb` schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminKind {
  /// `anydb.org` (9301).
  Org,
  /// `anydb.db` (9302).
  Db,
  /// `anydb.org_user` (9303).
  OrgUser,
  /// `anydb.db_grant` (9304).
  DbGrant,
  /// `anydb.account_frozen` (9308).
  AccountFrozen,
  /// `anydb.usage` (9309).
  Usage,
  /// `cron.job` (9311).
  CronJob,
  /// `cron.job_run_details` (9312).
  CronJobRunDetails,
  /// `anydb.dns_zone` (9401).
  DnsZone,
  /// `anydb.dns_record` (9402).
  DnsRecord,
  /// `anydb.mail_cname_base` (9403).
  MailCnameBase,
  /// `anydb.mail_domain` (9404).
  MailDomain,
  /// `anydb.mail_domain_check` (9405).
  MailDomainCheck,
  /// `anydb.mail_dkim_key` (9406).
  MailDkimKey,
  /// `anydb.mail_account` (9407).
  MailAccount,
  /// `anydb.mail_route_rule` (9408).
  MailRouteRule,
  /// `anydb.mail_message` (9409).
  MailMessage,
  /// `anydb.mail_attachment` (9410).
  MailAttachment,
  /// `anydb.mail_outbox` (9411).
  MailOutbox,
  /// `anydb.mail_host_ip` (9412).
  MailHostIp,
  /// `anydb.mail_host_health` (9413).
  MailHostHealth,
  /// `anydb.mail_ip_pool` (9414).
  MailIpPool,
  /// `anydb.mail_ip_pool_member` (9415).
  MailIpPoolMember,
  /// `anydb.mail_v6_lease` (9416).
  MailV6Lease,
}

/// Where the scanner gets rows from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelSource {
  /// Compile-time dictionary.
  Dictionary(DictKind),
  /// Live catalog metadata.
  Catalog(CatalogKind),
  /// SQL standard information views.
  Information(InfoKind),
  /// Metering counters.
  Billing(BillingKind),
  /// Control-plane tables backed by `TiKvAdminPlane`.
  Admin(AdminKind),
}

/// One column of a virtual relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSpec {
  /// Column name.
  pub name: &'static str,
  /// Declared SQL type.
  pub sql_type: SqlType,
  /// Whether the column rejects `NULL`.
  pub not_null: bool,
}

/// One virtual relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationSpec {
  /// PostgreSQL OID.
  pub oid: u32,
  /// Owning schema.
  pub schema: &'static str,
  /// Relation name.
  pub name: &'static str,
  /// Relation kind.
  pub kind: RelKind,
  /// Columns in wire order.
  pub col_li: &'static [ColumnSpec],
  /// Row synthesis source.
  pub source: RelSource,
}

impl RelationSpec {
  /// Index of a column by name.
  pub fn column_index(&self, name: &str) -> Option<usize> {
    self.col_li.iter().position(|col| col.name == name)
  }

  /// Declared column by name.
  pub fn column(&self, name: &str) -> Option<&'static ColumnSpec> {
    self.col_li.iter().find(|col| col.name == name)
  }
}

macro_rules! c {
  ($name:literal, $ty:ident) => {
    ColumnSpec {
      name: $name,
      sql_type: SqlType::$ty,
      not_null: true,
    }
  };
  ($name:literal, $ty:ident, null) => {
    ColumnSpec {
      name: $name,
      sql_type: SqlType::$ty,
      not_null: false,
    }
  };
}

macro_rules! rel {
  ($oid:literal, $schema:ident, $name:literal, $kind:ident, $source:expr, [$($col:expr),* $(,)?]) => {
    RelationSpec {
      oid: $oid,
      schema: $schema,
      name: $name,
      kind: RelKind::$kind,
      col_li: &[$($col),*],
      source: $source,
    }
  };
}

mod data_0;
mod data_1;
mod data_2;
mod data_3;
mod data_4;
mod data_5;

use self::{data_0::*, data_1::*, data_2::*, data_3::*, data_4::*, data_5::*};

/// Every virtual relation exposed to clients.
pub static RELATION_LI: &[RelationSpec] = &concat_relation(
  RELATION_CHUNK_0,
  RELATION_CHUNK_1,
  RELATION_CHUNK_2,
  RELATION_CHUNK_3,
  RELATION_CHUNK_4,
  RELATION_CHUNK_5,
);

const RELATION_LEN: usize = RELATION_CHUNK_0.len()
  + RELATION_CHUNK_1.len()
  + RELATION_CHUNK_2.len()
  + RELATION_CHUNK_3.len()
  + RELATION_CHUNK_4.len()
  + RELATION_CHUNK_5.len();

const fn copy_relation_into(out: &mut [RelationSpec], at: usize, chunk: &[RelationSpec]) -> usize {
  let mut index = 0;
  while index < chunk.len() {
    out[at + index] = chunk[index];
    index += 1;
  }
  at + chunk.len()
}

const fn concat_relation(
  chunk_0: &[RelationSpec],
  chunk_1: &[RelationSpec],
  chunk_2: &[RelationSpec],
  chunk_3: &[RelationSpec],
  chunk_4: &[RelationSpec],
  chunk_5: &[RelationSpec],
) -> [RelationSpec; RELATION_LEN] {
  let mut out = [chunk_0[0]; RELATION_LEN];
  let at = copy_relation_into(&mut out, 0, chunk_0);
  let at = copy_relation_into(&mut out, at, chunk_1);
  let at = copy_relation_into(&mut out, at, chunk_2);
  let at = copy_relation_into(&mut out, at, chunk_3);
  let at = copy_relation_into(&mut out, at, chunk_4);
  let _ = copy_relation_into(&mut out, at, chunk_5);
  out
}
/// Looks up a relation by unqualified name, preferring `pg_catalog` and skipping `anydb`/`cron`.
pub fn relation(name: &str) -> Option<&'static RelationSpec> {
  RELATION_LI.iter().find(|rel| {
    !rel.schema.eq_ignore_ascii_case(ANYDB_SCHEMA)
      && !rel.schema.eq_ignore_ascii_case(CRON_SCHEMA)
      && rel.name.eq_ignore_ascii_case(name)
  })
}

/// Looks up a relation inside one virtual schema.
pub fn relation_in(schema: &str, name: &str) -> Option<&'static RelationSpec> {
  RELATION_LI
    .iter()
    .find(|rel| rel.schema.eq_ignore_ascii_case(schema) && rel.name.eq_ignore_ascii_case(name))
}

/// Synthetic schema id of `pg_catalog`.
pub const PG_CATALOG_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Synthetic schema id of `information_schema`.
pub const INFORMATION_SCHEMA_ID: SchemaId = SchemaId::new(u64::MAX);
/// Synthetic schema id of `anydb`.
pub const ANYDB_SCHEMA_ID: SchemaId = SchemaId::new(u64::MAX - 1);
/// Fixed `pg_namespace.oid` of `anydb`.
pub const ANYDB_SCHEMA_OID: u32 = 13_208;
/// Synthetic schema id of `cron`.
pub const CRON_SCHEMA_ID: SchemaId = SchemaId::new(u64::MAX - 2);
/// Fixed `pg_namespace.oid` of `cron`.
pub const CRON_SCHEMA_OID: u32 = 13_209;
/// First OID PostgreSQL reserves for user objects.
pub const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;

/// Whether `schema` is a synthesized system schema.
pub fn is_system_schema(schema: &str) -> bool {
  schema.eq_ignore_ascii_case(PG_CATALOG)
    || schema.eq_ignore_ascii_case(INFORMATION_SCHEMA)
    || schema.eq_ignore_ascii_case(ANYDB_SCHEMA)
    || schema.eq_ignore_ascii_case(CRON_SCHEMA)
}

/// Synthetic identifier of `schema` when it is a system schema.
pub const fn system_schema_of(schema: &str) -> Option<SchemaId> {
  if eq_ignore_ascii_case_const(schema, PG_CATALOG) {
    Some(PG_CATALOG_SCHEMA_ID)
  } else if eq_ignore_ascii_case_const(schema, INFORMATION_SCHEMA) {
    Some(INFORMATION_SCHEMA_ID)
  } else if eq_ignore_ascii_case_const(schema, ANYDB_SCHEMA) {
    Some(ANYDB_SCHEMA_ID)
  } else if eq_ignore_ascii_case_const(schema, CRON_SCHEMA) {
    Some(CRON_SCHEMA_ID)
  } else {
    None
  }
}

/// Whether `id` names a read-only system object.
pub const fn is_readonly_system_id(id: u32) -> bool {
  id < FIRST_NORMAL_OBJECT_ID
}

const fn eq_ignore_ascii_case_const(left: &str, right: &str) -> bool {
  let left = left.as_bytes();
  let right = right.as_bytes();
  if left.len() != right.len() {
    return false;
  }
  let mut index = 0;
  while index < left.len() {
    let a = left[index];
    let b = right[index];
    let a = if a.is_ascii_uppercase() { a + 32 } else { a };
    let b = if b.is_ascii_uppercase() { b + 32 } else { b };
    if a != b {
      return false;
    }
    index += 1;
  }
  true
}

/// Looks up a relation by OID.
pub fn relation_by_oid(oid: u32) -> Option<&'static RelationSpec> {
  RELATION_LI.iter().find(|rel| rel.oid == oid)
}

/// Fixed OID of `pg_stat_org_usage`.
pub const BILLING_ORG_USAGE_OID: u32 = 9001;
/// Fixed OID of `pg_stat_database_usage`.
pub const BILLING_DATABASE_USAGE_OID: u32 = 9002;
/// Fixed OID of `pg_billing_usage_hourly`.
pub const BILLING_USAGE_HOURLY_OID: u32 = 9003;
/// Fixed OID of `pg_billing_usage_daily`.
pub const BILLING_USAGE_DAILY_OID: u32 = 9004;
/// Fixed OID of `pg_billing_current`.
pub const BILLING_CURRENT_OID: u32 = 9005;
/// Fixed OID of `pg_stat_user_usage`.
pub const BILLING_USER_USAGE_OID: u32 = 9006;

/// Whether `oid` names a read-only billing view.
pub fn is_billing_view(oid: u32) -> bool {
  matches!(oid, BILLING_ORG_USAGE_OID..=BILLING_USER_USAGE_OID)
}

/// Whether `oid` names an org-wide metering view.
pub fn is_org_scope_view(oid: u32) -> bool {
  oid == BILLING_ORG_USAGE_OID
}

/// Fixed OID of `anydb.org`.
pub const ANYDB_ORG_OID: u32 = 9_301;
/// Fixed OID of `anydb.db`.
pub const ANYDB_DB_OID: u32 = 9_302;
/// Fixed OID of `anydb.org_user`.
pub const ANYDB_ORG_USER_OID: u32 = 9_303;
/// Fixed OID of `anydb.db_grant`.
pub const ANYDB_DB_GRANT_OID: u32 = 9_304;
/// Fixed OID of `anydb.account_frozen`.
pub const ANYDB_ACCOUNT_FROZEN_OID: u32 = 9_308;
/// Fixed OID of `anydb.usage`.
pub const ANYDB_USAGE_OID: u32 = 9_309;
/// Fixed OID of `cron.job`.
pub const CRON_JOB_OID: u32 = 9_311;
/// Fixed OID of `cron.job_run_details`.
pub const CRON_JOB_RUN_DETAILS_OID: u32 = 9_312;
/// Fixed OID of `anydb.dns_zone`.
pub const ANYDB_DNS_ZONE_OID: u32 = 9_401;
/// Fixed OID of `anydb.dns_record`.
pub const ANYDB_DNS_RECORD_OID: u32 = 9_402;
/// Fixed OID of `anydb.mail_cname_base`.
pub const ANYDB_MAIL_CNAME_BASE_OID: u32 = 9_403;
/// Fixed OID of `anydb.mail_domain`.
pub const ANYDB_MAIL_DOMAIN_OID: u32 = 9_404;
/// Fixed OID of `anydb.mail_domain_check`.
pub const ANYDB_MAIL_DOMAIN_CHECK_OID: u32 = 9_405;
/// Fixed OID of `anydb.mail_dkim_key`.
pub const ANYDB_MAIL_DKIM_KEY_OID: u32 = 9_406;
/// Fixed OID of `anydb.mail_account`.
pub const ANYDB_MAIL_ACCOUNT_OID: u32 = 9_407;
/// Fixed OID of `anydb.mail_route_rule`.
pub const ANYDB_MAIL_ROUTE_RULE_OID: u32 = 9_408;
/// Fixed OID of `anydb.mail_message`.
pub const ANYDB_MAIL_MESSAGE_OID: u32 = 9_409;
/// Fixed OID of `anydb.mail_attachment`.
pub const ANYDB_MAIL_ATTACHMENT_OID: u32 = 9_410;
/// Fixed OID of `anydb.mail_outbox`.
pub const ANYDB_MAIL_OUTBOX_OID: u32 = 9_411;
/// Fixed OID of `anydb.mail_host_ip`.
pub const ANYDB_MAIL_HOST_IP_OID: u32 = 9_412;
/// Fixed OID of `anydb.mail_host_health`.
pub const ANYDB_MAIL_HOST_HEALTH_OID: u32 = 9_413;
/// Fixed OID of `anydb.mail_ip_pool`.
pub const ANYDB_MAIL_IP_POOL_OID: u32 = 9_414;
/// Fixed OID of `anydb.mail_ip_pool_member`.
pub const ANYDB_MAIL_IP_POOL_MEMBER_OID: u32 = 9_415;
/// Fixed OID of `anydb.mail_v6_lease`.
pub const ANYDB_MAIL_V6_LEASE_OID: u32 = 9_416;

/// Whether `oid` names a relation in the `anydb` control-plane or `cron` schema.
pub const fn is_admin_view(oid: u32) -> bool {
  matches!(
    oid,
    ANYDB_ORG_OID
      | ANYDB_DB_OID
      | ANYDB_ORG_USER_OID
      | ANYDB_DB_GRANT_OID
      | ANYDB_ACCOUNT_FROZEN_OID
      | ANYDB_USAGE_OID
      | CRON_JOB_OID
      | CRON_JOB_RUN_DETAILS_OID
      | ANYDB_DNS_ZONE_OID
      | ANYDB_DNS_RECORD_OID
      | ANYDB_MAIL_CNAME_BASE_OID
      | ANYDB_MAIL_DOMAIN_OID
      | ANYDB_MAIL_DOMAIN_CHECK_OID
      | ANYDB_MAIL_DKIM_KEY_OID
      | ANYDB_MAIL_ACCOUNT_OID
      | ANYDB_MAIL_ROUTE_RULE_OID
      | ANYDB_MAIL_MESSAGE_OID
      | ANYDB_MAIL_ATTACHMENT_OID
      | ANYDB_MAIL_OUTBOX_OID
      | ANYDB_MAIL_HOST_IP_OID
      | ANYDB_MAIL_HOST_HEALTH_OID
      | ANYDB_MAIL_IP_POOL_OID
      | ANYDB_MAIL_IP_POOL_MEMBER_OID
      | ANYDB_MAIL_V6_LEASE_OID
  )
}

/// Maps an `anydb.*` or `cron.*` relation OID to its [`AdminKind`].
pub const fn admin_kind_of(oid: u32) -> Option<AdminKind> {
  match oid {
    ANYDB_ORG_OID => Some(AdminKind::Org),
    ANYDB_DB_OID => Some(AdminKind::Db),
    ANYDB_ORG_USER_OID => Some(AdminKind::OrgUser),
    ANYDB_DB_GRANT_OID => Some(AdminKind::DbGrant),
    ANYDB_ACCOUNT_FROZEN_OID => Some(AdminKind::AccountFrozen),
    ANYDB_USAGE_OID => Some(AdminKind::Usage),
    CRON_JOB_OID => Some(AdminKind::CronJob),
    CRON_JOB_RUN_DETAILS_OID => Some(AdminKind::CronJobRunDetails),
    ANYDB_DNS_ZONE_OID => Some(AdminKind::DnsZone),
    ANYDB_DNS_RECORD_OID => Some(AdminKind::DnsRecord),
    ANYDB_MAIL_CNAME_BASE_OID => Some(AdminKind::MailCnameBase),
    ANYDB_MAIL_DOMAIN_OID => Some(AdminKind::MailDomain),
    ANYDB_MAIL_DOMAIN_CHECK_OID => Some(AdminKind::MailDomainCheck),
    ANYDB_MAIL_DKIM_KEY_OID => Some(AdminKind::MailDkimKey),
    ANYDB_MAIL_ACCOUNT_OID => Some(AdminKind::MailAccount),
    ANYDB_MAIL_ROUTE_RULE_OID => Some(AdminKind::MailRouteRule),
    ANYDB_MAIL_MESSAGE_OID => Some(AdminKind::MailMessage),
    ANYDB_MAIL_ATTACHMENT_OID => Some(AdminKind::MailAttachment),
    ANYDB_MAIL_OUTBOX_OID => Some(AdminKind::MailOutbox),
    ANYDB_MAIL_HOST_IP_OID => Some(AdminKind::MailHostIp),
    ANYDB_MAIL_HOST_HEALTH_OID => Some(AdminKind::MailHostHealth),
    ANYDB_MAIL_IP_POOL_OID => Some(AdminKind::MailIpPool),
    ANYDB_MAIL_IP_POOL_MEMBER_OID => Some(AdminKind::MailIpPoolMember),
    ANYDB_MAIL_V6_LEASE_OID => Some(AdminKind::MailV6Lease),
    _ => None,
  }
}

/// All relations visible in one virtual schema.
pub fn relation_li_in(schema: &str) -> impl Iterator<Item = &'static RelationSpec> {
  RELATION_LI
    .iter()
    .filter(move |rel| rel.schema.eq_ignore_ascii_case(schema))
}
