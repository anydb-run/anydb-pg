//! Counting metadata source used by point-lookup allocation tests.

use core::cell::Cell;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};
use anydb_pg_sysview::{
  MetaSource, SnapshotSource,
  deparse::{PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta},
};

pub struct CountingSource {
  pub inner: SnapshotSource,
  pub oid_read: Cell<usize>,
  pub enum_read: Cell<usize>,
  pub name_read: Cell<usize>,
}

impl CountingSource {
  pub fn new(inner: SnapshotSource) -> Self {
    Self {
      inner,
      oid_read: Cell::new(0),
      enum_read: Cell::new(0),
      name_read: Cell::new(0),
    }
  }
}

impl MetaSource for CountingSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.inner.org_at(index)
  }

  fn org_name(&self, org: OrgId) -> Option<String> {
    self.inner.org_name(org)
  }

  fn database_at(&self, org: OrgId, index: usize) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.database_at(org, index)
  }

  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.database_by_id(org, db)
  }

  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_at(org, db, index)
  }

  fn schema_by_id(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_by_id(org, db, schema_id)
  }

  fn table_at(
    &self,
    org: OrgId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.enum_read.set(self.enum_read.get() + 1);
    self.inner.table_at(org, db, index)
  }

  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.inner.table_count(org, db)
  }

  fn table_by_oid(
    &self,
    org: OrgId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.oid_read.set(self.oid_read.get() + 1);
    self.inner.table_by_oid(org, db, oid)
  }

  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.name_read.set(self.name_read.get() + 1);
    self.inner.table_by_name(org, db, schema_id, name)
  }

  fn table_acl_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[anydb_pg_sysview::TableAclEntry] {
    self.inner.table_acl_li(org, db, table_id)
  }

  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    self.inner.table_acl_grant_li(org, db, table_id)
  }

  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    self.inner.obj_acl_grant_li(org, db, kind, obj_id)
  }

  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self.inner.has_obj_acl_record(org, db, kind, obj_id)
  }

  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    self.inner.obj_owner_id(org, db, kind, obj_id)
  }

  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[anydb_pg_sysview::DefaultAclMeta] {
    self.inner.default_acl_li(org, db)
  }

  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.inner.catalog_epoch(org, db)
  }

  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_at(org, db, index)
  }

  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_by_oid(org, db, oid)
  }

  fn sequence_at(
    &self,
    org: OrgId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::SequenceMeta> {
    self.inner.sequence_at(org, db, index)
  }

  fn enum_at(
    &self,
    org: OrgId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_at(org, db, index)
  }

  fn enum_by_oid(
    &self,
    org: OrgId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_by_oid(org, db, oid)
  }

  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_by_name(org, db, schema_id, name)
  }

  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    self.inner.role_member_li(org)
  }

  fn role_li(&self, org: OrgId) -> &[anydb_pg_sysview::PgRoleMeta] {
    self.inner.role_li(org)
  }

  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.role_by_oid(org, oid)
  }

  fn role_by_id(
    &self,
    org: OrgId,
    role_id: anydb_base::RoleId,
  ) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.role_by_id(org, role_id)
  }

  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.inner.view_definition(org, db, view_id)
  }

  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    self.inner.trigger_by_oid(org, db, oid)
  }

  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta> {
    self.inner.rule_by_oid(org, db, oid)
  }

  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    self.inner.partition_key(org, db, table_oid)
  }

  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound> {
    self.inner.partition_bound(org, db, table_oid)
  }

  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.inner.inherits_li(org, db)
  }

  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::TriggerMeta> {
    self.inner.trigger_li(org, db)
  }

  fn trigger_li_for_table(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Vec<anydb_pg_sysview::TriggerMeta> {
    self.inner.trigger_li_for_table(org, db, table_oid)
  }

  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::PublicationMeta> {
    self.inner.publication_li(org, db)
  }

  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::SubscriptionMeta> {
    self.inner.subscription_li(org, db)
  }

  fn replication_slot_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::ReplicationSlotMeta> {
    self.inner.replication_slot_li(org, db)
  }

  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::RoutineMeta> {
    self.inner.routine_li(org, db)
  }

  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::ExtensionMeta> {
    self.inner.extension_li(org, db)
  }

  fn available_extension_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::AvailableExtensionMeta> {
    self.inner.available_extension_li(org, db)
  }

  fn activity_li(&self) -> Vec<anydb_pg_sysview::ActivityMeta> {
    self.inner.activity_li()
  }

  fn replication_li(&self) -> Vec<anydb_pg_sysview::ReplicationMeta> {
    self.inner.replication_li()
  }

  fn signal_backend(&self, request: anydb_pg_sysview::BackendSignal) -> bool {
    self.inner.signal_backend(request)
  }
}
