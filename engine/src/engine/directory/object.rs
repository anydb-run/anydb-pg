use super::*;

impl OrgCatalog {
  /// Registers or replaces a view / materialized view.
  pub fn insert_view(&mut self, org_id: OrgId, db_id: DatabaseId, entry: ViewEntry) -> u32 {
    let id = entry.meta.view_id;
    let key = (entry.meta.schema_id, entry.meta.name.clone());
    self.domain_mut(org_id, db_id).view_map.insert(key, entry);
    id
  }

  /// Looks up one view entry by schema and name.
  pub fn view_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&ViewEntry> {
    self
      .domain(org_id, db_id)?
      .view_map
      .get(&(schema_id, LocalHipStr::from(name)))
  }

  /// Removes one view entry by schema and name.
  pub fn drop_view_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<ViewEntry> {
    self
      .domain_mut(org_id, db_id)
      .view_map
      .remove(&(schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over every view in one database.
  pub fn view_li(&self, org_id: OrgId, db_id: DatabaseId) -> impl Iterator<Item = &ViewEntry> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.view_map.values())
  }

  /// Registers a sequence.
  pub fn insert_sequence(&mut self, org_id: OrgId, db_id: DatabaseId, entry: SequenceEntry) {
    let key = (entry.meta.schema_id, entry.meta.name.clone());
    self
      .domain_mut(org_id, db_id)
      .sequence_map
      .insert(key, entry);
  }

  /// Looks up a sequence state by schema and name.
  pub fn sequence_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&SequenceEntry> {
    self
      .domain(org_id, db_id)?
      .sequence_map
      .get(&(schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a mutable sequence state by schema and name.
  pub fn sequence_mut_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut SequenceEntry> {
    self
      .domain_mut(org_id, db_id)
      .sequence_map
      .get_mut(&(schema_id, LocalHipStr::from(name)))
  }

  /// Removes a sequence by schema and name.
  pub fn drop_sequence_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<SequenceEntry> {
    self
      .domain_mut(org_id, db_id)
      .sequence_map
      .remove(&(schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over all sequences in one database.
  pub fn sequence_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SequenceEntry> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.sequence_map.values())
  }

  /// Registers or replaces one user-defined enum type.
  pub fn insert_enum(&mut self, org_id: OrgId, db_id: DatabaseId, entry: EnumTypeMeta) {
    let key = (entry.schema_id, entry.name.clone());
    self.domain_mut(org_id, db_id).enum_map.insert(key, entry);
  }

  /// Looks up one enum type by schema and name.
  pub fn enum_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EnumTypeMeta> {
    self
      .domain(org_id, db_id)?
      .enum_map
      .get(&(schema_id, LocalHipStr::from(name)))
  }

  /// Looks up one enum type by `pg_type.oid`.
  pub fn enum_by_oid(&self, org_id: OrgId, db_id: DatabaseId, oid: u32) -> Option<&EnumTypeMeta> {
    self
      .domain(org_id, db_id)?
      .enum_map
      .values()
      .find(|item| item.pg_oid == oid || item.array_oid == oid)
  }

  /// Iterates over every enum type of one database.
  pub fn enum_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &EnumTypeMeta> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.enum_map.values())
  }

  /// Removes one enum type by schema and name.
  pub fn drop_enum_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self
      .domain_mut(org_id, db_id)
      .enum_map
      .remove(&(schema_id, LocalHipStr::from(name)))
  }

  /// Registers a replication publication.
  pub fn insert_publication(&mut self, org_id: OrgId, db_id: DatabaseId, entry: PublicationEntry) {
    let key = LocalHipStr::from(entry.name.as_str());
    self
      .domain_mut(org_id, db_id)
      .publication_map
      .insert(key, entry);
  }

  /// Drops a replication publication.
  pub fn drop_publication(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PublicationEntry> {
    self
      .domain_mut(org_id, db_id)
      .publication_map
      .remove(&LocalHipStr::from(name))
  }

  /// Whether one replication publication already exists in this database.
  pub fn has_publication(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    self.domain(org_id, db_id).is_some_and(|domain| {
      domain
        .publication_map
        .contains_key(&LocalHipStr::from(name))
    })
  }

  /// Iterates over publications in one database.
  pub fn publication_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &PublicationEntry> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.publication_map.values())
  }

  /// Registers a replication subscription.
  pub fn insert_subscription(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: SubscriptionEntry,
  ) {
    let key = LocalHipStr::from(entry.name.as_str());
    self
      .domain_mut(org_id, db_id)
      .subscription_map
      .insert(key, entry);
  }

  /// Drops a replication subscription.
  pub fn drop_subscription(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SubscriptionEntry> {
    self
      .domain_mut(org_id, db_id)
      .subscription_map
      .remove(&LocalHipStr::from(name))
  }

  /// Looks up whether a replication subscription exists in one database.
  #[must_use]
  pub fn has_subscription(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    self.domain(org_id, db_id).is_some_and(|domain| {
      domain
        .subscription_map
        .contains_key(&LocalHipStr::from(name))
    })
  }

  /// Iterates over subscriptions in one database.
  pub fn subscription_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SubscriptionEntry> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.subscription_map.values())
  }

  /// Returns every foreign key referencing `parent_table_id` inside one database.
  ///
  /// The reverse index is maintained on every directory mutation, so a parent
  /// `DELETE` or `UPDATE` never scans the whole database for referencing rows.
  pub fn incoming_fk_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    parent_table_id: TableId,
  ) -> Vec<IncomingFk> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.incoming_fk.get(&parent_table_id))
      .cloned()
      .unwrap_or_default()
  }

  /// Number of indexed orgs.
  #[inline]
  pub fn org_cnt(&self) -> usize {
    self.org_by_name.len()
  }

  /// Whether one database has a resident snapshot ready for incremental refresh.
  #[inline]
  pub fn database_resident(&self, org_id: OrgId, db_id: DatabaseId) -> bool {
    self
      .domain(org_id, db_id)
      .is_some_and(|domain| domain.meta.is_some())
  }
}
