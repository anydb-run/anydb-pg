//! Instrumented `MetaSource` wrapper for OID-cache and scan-isolation tests.

use core::cell::{Cell, RefCell};

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_pg_sysview::{
  MetaSource, SnapshotSource, TriggerMeta,
  deparse::{PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta},
};
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use ihash::HashMap;

#[derive(Default)]
pub struct ProbeCounters {
  pub table_at_calls: Cell<usize>,
  pub table_by_db: RefCell<HashMap<u64, usize>>,
  pub table_by_oid_calls: Cell<usize>,
  pub view_at_calls: Cell<usize>,
  pub sequence_at_calls: Cell<usize>,
  pub schema_at_calls: Cell<usize>,
  pub enum_at_calls: Cell<usize>,
  pub trigger_li_calls: Cell<usize>,
  pub trigger_li_for_table_calls: Cell<usize>,
  pub routine_li_calls: Cell<usize>,
  pub extension_li_calls: Cell<usize>,
  pub publication_li_calls: Cell<usize>,
  pub subscription_li_calls: Cell<usize>,
}

pub struct ProbeSource {
  pub inner: RefCell<SnapshotSource>,
  pub epoch_by_db: RefCell<HashMap<u64, u64>>,
  pub counters: ProbeCounters,
}

impl ProbeSource {
  pub fn new(inner: SnapshotSource) -> Self {
    Self {
      inner: RefCell::new(inner),
      epoch_by_db: RefCell::new(HashMap::default()),
      counters: ProbeCounters::default(),
    }
  }

  pub fn reset_counters(&self) {
    self.counters.table_at_calls.set(0);
    self.counters.table_by_db.borrow_mut().clear();
    self.counters.table_by_oid_calls.set(0);
    self.counters.view_at_calls.set(0);
    self.counters.sequence_at_calls.set(0);
    self.counters.schema_at_calls.set(0);
    self.counters.enum_at_calls.set(0);
    self.counters.trigger_li_calls.set(0);
    self.counters.trigger_li_for_table_calls.set(0);
    self.counters.routine_li_calls.set(0);
    self.counters.extension_li_calls.set(0);
    self.counters.publication_li_calls.set(0);
    self.counters.subscription_li_calls.set(0);
  }

  pub fn table_reads_for(&self, db_id: u64) -> usize {
    self
      .counters
      .table_by_db
      .borrow()
      .get(&db_id)
      .copied()
      .unwrap_or(0)
  }

  pub fn set_epoch(&self, db: DatabaseId, epoch: u64) {
    self.epoch_by_db.borrow_mut().insert(db.get(), epoch);
  }
}

impl MetaSource for ProbeSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    self.inner.borrow().org_at(index)
  }

  fn org_name(&self, org: OrgId) -> Option<String> {
    self.inner.borrow().org_name(org)
  }

  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta> {
    self.inner.borrow().database_at(org, index)
  }

  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta> {
    self.inner.borrow().database_by_id(org, db)
  }

  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    self
      .counters
      .schema_at_calls
      .set(self.counters.schema_at_calls.get() + 1);
    self.inner.borrow().schema_at(org, db, index)
  }

  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta> {
    self.inner.borrow().schema_by_id(org, db, schema_id)
  }

  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    self
      .counters
      .table_at_calls
      .set(self.counters.table_at_calls.get() + 1);
    let mut map = self.counters.table_by_db.borrow_mut();
    *map.entry(db.get()).or_insert(0) += 1;
    self.inner.borrow().table_at(org, db, index)
  }

  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    self.inner.borrow().table_count(org, db)
  }

  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    self
      .counters
      .table_by_oid_calls
      .set(self.counters.table_by_oid_calls.get() + 1);
    self.inner.borrow().table_by_oid(org, db, oid)
  }

  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    self.inner.borrow().table_by_name(org, db, schema_id, name)
  }

  fn table_acl_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[anydb_pg_sysview::TableAclEntry] {
    let _ = (org, db, table_id);
    &[]
  }

  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    let _ = (org, db, table_id);
    &[]
  }

  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    let _ = (org, db, kind, obj_id);
    &[]
  }

  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self
      .inner
      .borrow()
      .has_obj_acl_record(org, db, kind, obj_id)
  }

  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    self.inner.borrow().obj_owner_id(org, db, kind, obj_id)
  }

  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[anydb_pg_sysview::DefaultAclMeta] {
    let _ = (org, db);
    &[]
  }

  fn catalog_epoch(&self, org: OrgId, db: DatabaseId) -> u64 {
    self
      .epoch_by_db
      .borrow()
      .get(&db.get())
      .copied()
      .unwrap_or_else(|| self.inner.borrow().catalog_epoch(org, db))
  }

  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    self
      .counters
      .view_at_calls
      .set(self.counters.view_at_calls.get() + 1);
    self.inner.borrow().view_at(org, db, index)
  }

  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    self.inner.borrow().view_by_oid(org, db, oid)
  }

  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    self
      .counters
      .sequence_at_calls
      .set(self.counters.sequence_at_calls.get() + 1);
    self.inner.borrow().sequence_at(org, db, index)
  }

  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    self
      .counters
      .enum_at_calls
      .set(self.counters.enum_at_calls.get() + 1);
    self.inner.borrow().enum_at(org, db, index)
  }

  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    self.inner.borrow().enum_by_oid(org, db, oid)
  }

  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self.inner.borrow().enum_by_name(org, db, schema_id, name)
  }

  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    let _ = org;
    &[]
  }

  fn role_li(&self, org: OrgId) -> &[anydb_pg_sysview::PgRoleMeta] {
    let _ = org;
    &[]
  }

  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.borrow().role_by_oid(org, oid)
  }

  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<anydb_pg_sysview::PgRoleMeta> {
    self.inner.borrow().role_by_id(org, role_id)
  }

  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.inner.borrow().view_definition(org, db, view_id)
  }

  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    self.inner.borrow().trigger_by_oid(org, db, oid)
  }

  fn rule_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<RuleMeta> {
    self.inner.borrow().rule_by_oid(org, db, oid)
  }

  fn partition_key(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    self.inner.borrow().partition_key(org, db, table_oid)
  }

  fn partition_bound(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<PartitionBound> {
    self.inner.borrow().partition_bound(org, db, table_oid)
  }

  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.inner.borrow().inherits_li(org, db)
  }

  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta> {
    self
      .counters
      .trigger_li_calls
      .set(self.counters.trigger_li_calls.get() + 1);
    self.inner.borrow().trigger_li(org, db)
  }

  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta> {
    self
      .counters
      .trigger_li_for_table_calls
      .set(self.counters.trigger_li_for_table_calls.get() + 1);
    self.inner.borrow().trigger_li_for_table(org, db, table_oid)
  }

  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::PublicationMeta> {
    self
      .counters
      .publication_li_calls
      .set(self.counters.publication_li_calls.get() + 1);
    self.inner.borrow().publication_li(org, db)
  }

  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::SubscriptionMeta> {
    self
      .counters
      .subscription_li_calls
      .set(self.counters.subscription_li_calls.get() + 1);
    self.inner.borrow().subscription_li(org, db)
  }

  fn replication_slot_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::ReplicationSlotMeta> {
    self.inner.borrow().replication_slot_li(org, db)
  }

  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::RoutineMeta> {
    self
      .counters
      .routine_li_calls
      .set(self.counters.routine_li_calls.get() + 1);
    self.inner.borrow().routine_li(org, db)
  }

  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<anydb_pg_sysview::ExtensionMeta> {
    self
      .counters
      .extension_li_calls
      .set(self.counters.extension_li_calls.get() + 1);
    self.inner.borrow().extension_li(org, db)
  }

  fn available_extension_li(
    &self,
    org: OrgId,
    db: DatabaseId,
  ) -> Vec<anydb_pg_sysview::AvailableExtensionMeta> {
    self.inner.borrow().available_extension_li(org, db)
  }

  fn activity_li(&self) -> Vec<anydb_pg_sysview::ActivityMeta> {
    self.inner.borrow().activity_li()
  }

  fn replication_li(&self) -> Vec<anydb_pg_sysview::ReplicationMeta> {
    self.inner.borrow().replication_li()
  }

  fn signal_backend(&self, request: anydb_pg_sysview::BackendSignal) -> bool {
    self.inner.borrow().signal_backend(request)
  }
}
