use std::rc::Rc;

use super::*;
use crate::deparse::{
  PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta,
};

/// Read-only catalog contract backing one virtual scan.
///
/// `table_by_oid` is the `SYS_META_OID` point lookup: it must resolve
/// `(org_id, db_id, oid)` to one object without enumerating the namespace.
/// Every collection accessor takes `(org, database)` so a database-scoped
/// session never sees a sibling database.
///
/// Every accessor is mandatory: a source states exactly which metadata it
/// owns, and a missing object yields `None` or an empty collection instead of
/// inheriting a silent default.
pub trait MetaSource {
  /// Org at `index` in the cluster-wide list; only cluster superusers use it.
  fn org_at(&self, index: usize) -> Option<OrgId>;
  /// Human-readable org name, when the source stores one.
  fn org_name(&self, org: OrgId) -> Option<String>;
  /// Database at `index` in the caller's visible list.
  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta>;
  /// Database by identifier, resolved without enumerating the namespace.
  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta>;
  /// Schema at `index` inside `db`.
  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta>;
  /// Schema by identifier.
  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta>;
  /// Table at `index` inside `db`.
  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot>;
  /// Number of tables in one database, without enumerating them.
  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64;
  /// Table by PostgreSQL OID; this is the `SYS_META_OID` point lookup.
  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot>;
  /// Table by schema and unqualified name.
  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot>;
  /// Explicit ACL entries of one table, `(grantee role, privilege bits)`.
  ///
  /// An empty slice means no explicit grant was recorded, so only the owner
  /// and superusers hold privileges.
  fn table_acl_li(&self, org: OrgId, db: DatabaseId, table_id: TableId) -> &[TableAclEntry];
  /// Explicit ACL entries of one table with `grant_option_bits` and `grantor`.
  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[TableAclGrantEntry];
  /// Explicit ACL entries of one non-table object `(kind, obj_id)`.
  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[TableAclGrantEntry];
  /// Whether an explicit ACL record (even if empty) was persisted for `(kind, obj_id)`.
  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool;
  /// Persisted explicit owner of one non-table object `(kind, obj_id)`, if set.
  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId>;
  /// Persisted `ALTER DEFAULT PRIVILEGES` entries inside `db`.
  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[DefaultAclMeta];
  /// Catalog mutation epoch of one database.
  ///
  /// A derived-OID cache is valid while the epoch is unchanged.
  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64;
  /// View at `index` inside `db`.
  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta>;
  /// View by PostgreSQL OID.
  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta>;
  /// Sequence at `index` inside `db`.
  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta>;
  /// User-defined enum type at `index` inside `db`.
  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta>;
  /// User-defined enum type by `pg_type.oid`.
  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta>;
  /// User-defined enum type by schema and name.
  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta>;
  /// Role membership pairs `(granted role, member role)` of one org.
  fn role_member_li(&self, org: OrgId) -> &[(String, String)];
  /// Every role of `org`, in catalog order.
  fn role_li(&self, org: OrgId) -> &[PgRoleMeta];
  /// Role by PostgreSQL OID inside one org.
  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<PgRoleMeta>;
  /// Role by catalog role identifier, resolved through the role index.
  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<PgRoleMeta>;
  /// Defining SQL recorded for a view, if the catalog stores it.
  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String>;
  /// Trigger descriptor addressed by its PostgreSQL OID.
  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta>;
  /// Rewrite-rule descriptor addressed by its PostgreSQL OID.
  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta>;
  /// Partition key of one partitioned table.
  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)>;
  /// Bound of one partition.
  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound>;
  /// Inheritance edges visible in `pg_inherits`, as
  /// `(child oid, parent oid, sequence number, detach pending)`.
  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)>;
  /// User-defined triggers visible in `pg_trigger`.
  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta>;
  /// User-defined triggers of one table, resolved without scanning every trigger.
  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta>;
  /// Publications visible in `pg_publication` for one database.
  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<PublicationMeta>;
  /// Subscriptions visible in `pg_subscription` for one database.
  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<SubscriptionMeta>;
  /// Logical replication slots visible in `pg_replication_slots` for one database.
  fn replication_slot_li(&self, org: OrgId, db: DatabaseId) -> Vec<ReplicationSlotMeta>;
  /// User-defined routines visible in `pg_proc` for one database.
  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<RoutineMeta>;
  /// Installed extensions visible in `pg_extension` for one database.
  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<ExtensionMeta>;
  /// Available extensions visible in `pg_available_extensions` for one database.
  fn available_extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<AvailableExtensionMeta>;
  /// Live backends of every node, visible in `pg_stat_activity`.
  fn activity_li(&self) -> Vec<ActivityMeta>;
  /// WAL senders of every node, visible in `pg_stat_replication`.
  fn replication_li(&self) -> Vec<ReplicationMeta>;
  /// Delivers one backend signal to the node owning the target pid.
  fn signal_backend(&self, request: BackendSignal) -> bool;
}

// ---------------------------------------------------------------------------
// Cluster runtime slice
// ---------------------------------------------------------------------------

/// Cluster-wide activity slice backing `pg_stat_activity` and signaling.
pub trait ClusterSource {
  fn activity_li(&self) -> Vec<ActivityMeta>;
  fn replication_li(&self) -> Vec<ReplicationMeta>;
  fn signal_backend(&self, request: BackendSignal) -> bool;
}

/// Optional live runtime hook supplying mutable cluster views without cloning
/// them into epoch-cached catalog snapshots.
pub trait ClusterRuntime: ClusterSource {
  /// Resolves an organization's display name on demand.
  fn org_name(&self, org: OrgId) -> Option<String> {
    let _ = org;
    None
  }
}

impl<T: MetaSource + ?Sized> MetaSource for Rc<T> {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.as_ref().org_at(index)
  }
  fn org_name(&self, org: OrgId) -> Option<String> {
    self.as_ref().org_name(org)
  }
  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta> {
    self.as_ref().database_at(org, index)
  }
  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta> {
    self.as_ref().database_by_id(org, db)
  }
  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    self.as_ref().schema_at(org, db, index)
  }
  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta> {
    self.as_ref().schema_by_id(org, db, schema_id)
  }
  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    self.as_ref().table_at(org, db, index)
  }
  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.as_ref().table_count(org, db)
  }
  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    self.as_ref().table_by_oid(org, db, oid)
  }
  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    self.as_ref().table_by_name(org, db, schema_id, name)
  }
  fn table_acl_li(&self, org: OrgId, db: DatabaseId, table_id: TableId) -> &[TableAclEntry] {
    self.as_ref().table_acl_li(org, db, table_id)
  }
  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[TableAclGrantEntry] {
    self.as_ref().table_acl_grant_li(org, db, table_id)
  }
  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[TableAclGrantEntry] {
    self.as_ref().obj_acl_grant_li(org, db, kind, obj_id)
  }
  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self.as_ref().has_obj_acl_record(org, db, kind, obj_id)
  }
  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    self.as_ref().obj_owner_id(org, db, kind, obj_id)
  }
  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[DefaultAclMeta] {
    self.as_ref().default_acl_li(org, db)
  }
  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.as_ref().catalog_epoch(org, db)
  }
  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    self.as_ref().view_at(org, db, index)
  }
  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    self.as_ref().view_by_oid(org, db, oid)
  }
  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    self.as_ref().sequence_at(org, db, index)
  }
  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    self.as_ref().enum_at(org, db, index)
  }
  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    self.as_ref().enum_by_oid(org, db, oid)
  }
  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self.as_ref().enum_by_name(org, db, schema_id, name)
  }
  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    self.as_ref().role_member_li(org)
  }
  fn role_li(&self, org: OrgId) -> &[PgRoleMeta] {
    self.as_ref().role_li(org)
  }
  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<PgRoleMeta> {
    self.as_ref().role_by_oid(org, oid)
  }
  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<PgRoleMeta> {
    self.as_ref().role_by_id(org, role_id)
  }
  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.as_ref().view_definition(org, db, view_id)
  }
  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    self.as_ref().trigger_by_oid(org, db, oid)
  }
  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta> {
    self.as_ref().rule_by_oid(org, db, oid)
  }
  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    self.as_ref().partition_key(org, db, table_oid)
  }
  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound> {
    self.as_ref().partition_bound(org, db, table_oid)
  }
  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.as_ref().inherits_li(org, db)
  }
  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta> {
    self.as_ref().trigger_li(org, db)
  }
  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta> {
    self.as_ref().trigger_li_for_table(org, db, table_oid)
  }
  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<PublicationMeta> {
    self.as_ref().publication_li(org, db)
  }
  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<SubscriptionMeta> {
    self.as_ref().subscription_li(org, db)
  }
  fn replication_slot_li(&self, org: OrgId, db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    self.as_ref().replication_slot_li(org, db)
  }
  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<RoutineMeta> {
    self.as_ref().routine_li(org, db)
  }
  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<ExtensionMeta> {
    self.as_ref().extension_li(org, db)
  }
  fn available_extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<AvailableExtensionMeta> {
    self.as_ref().available_extension_li(org, db)
  }
  fn activity_li(&self) -> Vec<ActivityMeta> {
    self.as_ref().activity_li()
  }
  fn replication_li(&self) -> Vec<ReplicationMeta> {
    self.as_ref().replication_li()
  }
  fn signal_backend(&self, request: BackendSignal) -> bool {
    self.as_ref().signal_backend(request)
  }
}

impl<T: MetaSource + ?Sized> ClusterSource for T {
  fn activity_li(&self) -> Vec<ActivityMeta> {
    MetaSource::activity_li(self)
  }
  fn replication_li(&self) -> Vec<ReplicationMeta> {
    MetaSource::replication_li(self)
  }
  fn signal_backend(&self, request: BackendSignal) -> bool {
    MetaSource::signal_backend(self, request)
  }
}
