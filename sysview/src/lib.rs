//! PostgreSQL 19 virtual system catalogs backed by live metadata.
//!
//! `pg_catalog` and `information_schema` are synthesized from the catalog and
//! metering counters instead of being physically copied per org. Static
//! dictionaries serve builtin rows with zero heap allocation, while dynamic
//! relations stream chunks and resolve `WHERE oid = ...` through the
//! `SYS_META_OID` point index. Every scan is clamped by the immutable
//! [`SessionAuth`], so no SQL predicate can widen an org's view.

mod acl_item;
mod advisory;
mod datum;
pub mod deparse;
mod dict;
mod error;
mod func;
mod guc;
mod oid;
mod plan_view;
mod provider;
mod relation;
mod scan;
mod sequence;
mod source;
mod usage;

pub use acl_item::{AclExplodeRow, eval_aclexplode};
pub use advisory::{
  AdvisoryCall, AdvisoryKey, AdvisoryLockState, AdvisoryOp, AdvisoryRemote, AdvisoryReply,
  AdvisoryScope,
};
pub use dict::{
  DictRowList, INT4_ARRAY, NAME_ARRAY, PROC_LI, PgProcRow, PgTypeRow, TYPE_LI, dict_row_li,
  proc_by_name, proc_by_oid, type_by_name, type_by_oid,
};
pub use error::{Error, Result};
pub use func::SysFuncEval;
pub use oid::{DerivedOidMap, OID_START, snapshot_oid_map};
pub use plan_view::{PgSysCatalog, virtual_relation};
pub use provider::PgSysViewProvider;
pub use relation::{
  ANYDB_ACCOUNT_FROZEN_OID, ANYDB_DB_GRANT_OID, ANYDB_DB_OID, ANYDB_ORG_OID, ANYDB_ORG_USER_OID,
  ANYDB_SCHEMA, ANYDB_SCHEMA_ID, ANYDB_SCHEMA_OID, ANYDB_USAGE_OID, AdminKind, BILLING_CURRENT_OID,
  BILLING_DATABASE_USAGE_OID, BILLING_ORG_USAGE_OID, BILLING_USAGE_DAILY_OID,
  BILLING_USAGE_HOURLY_OID, BILLING_USER_USAGE_OID, BillingKind, CRON_JOB_OID,
  CRON_JOB_RUN_DETAILS_OID, CRON_SCHEMA, CRON_SCHEMA_ID, CRON_SCHEMA_OID, CatalogKind,
  ColumnSpec, DictKind,
  FIRST_NORMAL_OBJECT_ID, INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, InfoKind, PG_CATALOG,
  PG_CATALOG_SCHEMA_ID, RELATION_LI, RelKind, RelSource, RelationSpec, admin_kind_of,
  is_admin_view, is_billing_view, is_org_scope_view, is_readonly_system_id, is_system_schema,
  relation, relation_by_oid, relation_in, relation_li_in, system_schema_of,
};
pub use scan::{
  GucWrite, Lookup, SequenceRefill, SysContext, SysPredicate, VirtualSysTableScan, billing_scan,
  count_row,
};
pub use sequence::{SequenceRequest, SequenceState, SetvalRequest};
pub use source::{
  ActivityMeta, AvailableExtensionMeta, BackendSignal, BackendSignalKind, DefaultAclMeta,
  ExtensionMeta, MetaSource, PRIV_ALL, PRIV_COLUMN_ALL, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES,
  PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, PhysicalClamp, PublicationMeta,
  PublicationTableMeta, ReplicationMeta, ReplicationSlotMeta, RoutineMeta, SessionAuth,
  SnapshotSource, SubscriptionMeta, TableAclEntry, TableUsage, TriggerMeta, UsageBucket,
  UsageCounter, UsageDbSummary, UsageOrgSummary, UsageSnapshot, UsageUserSummary, schema_pg_oid,
};
pub use usage::pg_size_pretty;
