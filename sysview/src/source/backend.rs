use super::*;
use crate::deparse::{
  PartitionBound, PartitionStrategy, RuleMeta, TriggerMeta as DeparseTriggerMeta,
};

impl MetaSource for SnapshotSource {
  fn org_at(&self, index: usize) -> Option<OrgId> {
    (index == 0).then_some(self.org_id)
  }

  fn org_name(&self, org: OrgId) -> Option<String> {
    self.org_name_map.get(&org.get()).cloned()
  }

  fn database_at(&self, org: OrgId, index: usize) -> Option<DatabaseMeta> {
    if org != self.org_id {
      return None;
    }
    self.db_li.get(index).cloned()
  }

  fn database_by_id(&self, org: OrgId, db: DatabaseId) -> Option<DatabaseMeta> {
    if org != self.org_id {
      return None;
    }
    let index = self.db_index.get(&db.get()).copied()?;
    self.db_li.get(index).cloned()
  }

  fn schema_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.schema_index.get(&(org.get(), db.get()))?.get(index)?;
    self.schema_li.get(slot).cloned()
  }

  fn schema_by_id(&self, org: OrgId, db: DatabaseId, schema_id: SchemaId) -> Option<SchemaMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self
      .schema_id_index
      .get(&(org.get(), db.get(), schema_id.get()))?;
    self.schema_li.get(slot).cloned()
  }

  fn table_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.table_index.get(&(org.get(), db.get()))?.get(index)?;
    self.table_li.get(slot).cloned()
  }

  fn table_count(&self, org: OrgId, db: DatabaseId) -> u64 {
    if org != self.org_id {
      return 0;
    }
    self
      .table_index
      .get(&(org.get(), db.get()))
      .map_or(0, |table_li| table_li.len() as u64)
  }

  fn table_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    let index = self.oid_index.get(&(org.get(), db.get(), oid))?;
    self.table_li.get(*index).cloned()
  }

  fn table_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    let item_li = self.name_index.get(&name_hash(name))?;
    let slot = item_li
      .iter()
      .find(|(org_id, db_id, schema, table_name, _)| {
        *org_id == org.get()
          && *db_id == db.get()
          && *schema == schema_id.get()
          && table_name == name
      })
      .map(|(_, _, _, _, slot)| *slot)?;
    self.table_li.get(slot).cloned()
  }

  fn table_acl_li(&self, org: OrgId, db: DatabaseId, table_id: TableId) -> &[TableAclEntry] {
    if org != self.org_id {
      return &[];
    }
    self
      .table_acl
      .get(&(org.get(), db.get(), table_id.get()))
      .map_or(&[], Vec::as_slice)
  }

  fn table_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[TableAclGrantEntry] {
    if org != self.org_id {
      return &[];
    }
    self
      .table_acl_grant
      .get(&(org.get(), db.get(), table_id.get()))
      .map_or(&[], Vec::as_slice)
  }

  fn obj_acl_grant_li(
    &self,
    org: OrgId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[TableAclGrantEntry] {
    if org != self.org_id {
      return &[];
    }
    self
      .obj_acl_grant
      .get(&(org.get(), db.get(), kind, obj_id))
      .map_or(&[], Vec::as_slice)
  }

  fn has_obj_acl_record(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    org == self.org_id
      && self
        .obj_acl_explicit
        .contains(&(org.get(), db.get(), kind, obj_id))
  }

  fn obj_owner_id(&self, org: OrgId, db: DatabaseId, kind: u8, obj_id: u64) -> Option<RoleId> {
    if org != self.org_id {
      return None;
    }
    self
      .obj_owner_map
      .get(&(org.get(), db.get(), kind, obj_id))
      .copied()
  }

  fn default_acl_li(&self, org: OrgId, db: DatabaseId) -> &[DefaultAclMeta] {
    if org != self.org_id {
      return &[];
    }
    self
      .default_acl_map
      .get(&(org.get(), db.get()))
      .map_or(&[], Vec::as_slice)
  }

  fn catalog_epoch(&self, org: OrgId, _db: DatabaseId) -> u64 {
    if org != self.org_id {
      return 0;
    }
    self.catalog_epoch
  }

  fn view_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.view_index.get(&(org.get(), db.get()))?.get(index)?;
    self.view_li.get(slot).cloned()
  }

  fn view_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.view_oid_index.get(&(org.get(), db.get(), oid))?;
    self.view_li.get(slot).cloned()
  }

  fn sequence_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self
      .sequence_index
      .get(&(org.get(), db.get()))?
      .get(index)?;
    self.sequence_li.get(slot).cloned()
  }

  fn enum_at(&self, org: OrgId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.enum_index.get(&(org.get(), db.get()))?.get(index)?;
    self.enum_li.get(slot).cloned()
  }

  fn enum_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    if org != self.org_id {
      return None;
    }
    let slot = *self.enum_oid_index.get(&(org.get(), db.get(), oid))?;
    self.enum_li.get(slot).cloned()
  }

  fn enum_by_name(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    if org != self.org_id {
      return None;
    }
    let key = (org.get(), db.get(), schema_id.get(), name_hash(name));
    let slot_li = self.enum_name_index.get(&key)?;
    slot_li
      .iter()
      .filter_map(|slot| self.enum_li.get(*slot))
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
      .cloned()
  }

  fn role_member_li(&self, org: OrgId) -> &[(String, String)] {
    if org != self.org_id {
      return &[];
    }
    &self.role_member_li
  }

  fn role_li(&self, org: OrgId) -> &[PgRoleMeta] {
    if org != self.org_id {
      return &[];
    }
    &self.role_li
  }

  fn role_by_oid(&self, org: OrgId, oid: u32) -> Option<PgRoleMeta> {
    let slot = self.role_oid_index.get(&(org.get(), oid))?;
    self.role_li.get(*slot).cloned()
  }

  fn role_by_id(&self, org: OrgId, role_id: RoleId) -> Option<PgRoleMeta> {
    let slot = self.role_id_index.get(&(org.get(), role_id.get()))?;
    self.role_li.get(*slot).cloned()
  }

  fn view_definition(&self, org: OrgId, db: DatabaseId, view_id: u32) -> Option<String> {
    if org != self.org_id {
      return None;
    }
    self.view_def.get(&(db.get(), view_id)).cloned()
  }

  fn rule_by_oid(&self, _org: OrgId, _db: DatabaseId, _oid: u32) -> Option<RuleMeta> {
    None
  }

  fn partition_key(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<(PartitionStrategy, Vec<String>)> {
    None
  }

  fn partition_bound(
    &self,
    _org: OrgId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<PartitionBound> {
    None
  }

  fn inherits_li(&self, org: OrgId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    if org != self.org_id {
      return Vec::new();
    }
    self
      .inherit_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn trigger_li(&self, org: OrgId, db: DatabaseId) -> Vec<TriggerMeta> {
    self
      .trigger_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn trigger_li_for_table(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Vec<TriggerMeta> {
    self
      .trigger_table_map
      .get(&(org.get(), db.get(), table_oid))
      .cloned()
      .unwrap_or_default()
  }

  fn trigger_by_oid(&self, org: OrgId, db: DatabaseId, oid: u32) -> Option<DeparseTriggerMeta> {
    let slot = *self.trigger_oid_index.get(&(org.get(), db.get(), oid))?;
    self
      .trigger_map
      .get(&(org.get(), db.get()))?
      .get(slot)
      .map(trigger_deparse_meta)
  }

  fn publication_li(&self, org: OrgId, db: DatabaseId) -> Vec<PublicationMeta> {
    self
      .publication_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn subscription_li(&self, org: OrgId, db: DatabaseId) -> Vec<SubscriptionMeta> {
    self
      .subscription_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn replication_slot_li(&self, org: OrgId, db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    self
      .replication_slot_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn routine_li(&self, org: OrgId, db: DatabaseId) -> Vec<RoutineMeta> {
    self
      .routine_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<ExtensionMeta> {
    self
      .extension_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn available_extension_li(&self, org: OrgId, db: DatabaseId) -> Vec<AvailableExtensionMeta> {
    self
      .available_extension_map
      .get(&(org.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn activity_li(&self) -> Vec<ActivityMeta> {
    self.activity_li.clone()
  }

  fn replication_li(&self) -> Vec<ReplicationMeta> {
    self.replication_li.clone()
  }

  fn signal_backend(&self, request: BackendSignal) -> bool {
    let Some(signal_li) = &self.signal_li else {
      return false;
    };
    signal_li.borrow_mut().push(request);
    true
  }
}
