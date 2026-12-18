use super::*;

impl OrgCatalog {
  /// Records one org.
  pub fn insert_org(&mut self, name: &str, org_id: OrgId) {
    self.org_by_name.insert(LocalHipStr::from(name), org_id);
    self.org_name.insert(org_id, LocalHipStr::from(name));
  }

  /// Removes every resident temporary table of one session.
  ///
  /// Used when a session disconnects outside a driver context, where the
  /// asynchronous physical teardown cannot be scheduled. The table identifiers
  /// are never reallocated, so the surviving rows stay unreachable.
  pub fn remove_temp_table_li(&mut self, org_id: OrgId, db_id: DatabaseId, owner: u32) -> usize {
    let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) else {
      return 0;
    };
    let key_li: Vec<TableName> = domain
      .table_by_name
      .iter()
      .filter(|(_, table)| table.temp_owner == Some(owner))
      .map(|(key, _)| key.clone())
      .collect();
    let mut schema_li: Vec<SchemaId> = Vec::new();
    for key in &key_li {
      domain.remove_table_by_key(key);
      if !schema_li.contains(&key.0) {
        schema_li.push(key.0);
      }
    }
    for schema_id in schema_li {
      domain.remove_schema_inner(schema_id);
    }
    key_li.len()
  }

  /// Looks up an org by name.
  #[inline]
  pub fn org(&self, name: &str) -> Option<OrgId> {
    self.org_by_name.get(&LocalHipStr::from(name)).copied()
  }

  /// Looks up an org name by identifier.
  #[inline]
  pub fn org_name(&self, org_id: OrgId) -> Option<&str> {
    self.org_name.get(&org_id).map(LocalHipStr::as_str)
  }

  /// Records one database under its org.
  pub fn insert_database(&mut self, org_id: OrgId, name: &str, db_id: DatabaseId) {
    let domain = self.db_map.entry((org_id, db_id)).or_default();
    let next_name = LocalHipStr::from(name);
    if let Some(prev) = domain.name.replace(next_name.clone())
      && prev != next_name
    {
      self.db_by_name.remove(&(org_id, prev));
    }
    self.db_by_name.insert((org_id, next_name), db_id);
    if domain.schema_map.is_empty() {
      domain.insert_schema_inner(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id: RoleId::new(1),
      });
    }
  }

  /// Caches full database descriptor for `pg_database` visibility.
  pub fn insert_database_meta(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    let db_id = meta.db_id;
    self.insert_database(org_id, meta.name.as_str(), db_id);
    self.domain_mut(org_id, db_id).meta = Some(meta);
  }

  /// Returns cached database descriptor if loaded.
  pub fn database_meta(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.meta.as_ref())
  }

  /// Registers or replaces one schema.
  pub fn insert_schema(&mut self, org_id: OrgId, schema: SchemaMeta) {
    let db_id = schema.db_id;
    self.domain_mut(org_id, db_id).insert_schema_inner(schema);
  }

  /// Looks up one schema by name.
  pub fn schema(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    let domain = self.domain(org_id, db_id)?;
    let schema_id = domain.schema_by_name.get(&LocalHipStr::from(name))?;
    domain.schema_map.get(schema_id)
  }

  /// Looks up one schema by identifier.
  pub fn schema_by_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<&SchemaMeta> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.schema_map.get(&schema_id))
  }

  /// Iterates over every schema of one database.
  pub fn schema_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SchemaMeta> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.schema_map.values())
  }

  /// Removes one schema by name.
  pub fn drop_schema(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaMeta> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let schema_id = domain.schema_by_name.remove(&LocalHipStr::from(name))?;
    domain.remove_schema_inner(schema_id)
  }

  /// Looks up a database name by identifier.
  #[inline]
  pub fn database_name(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&str> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.name.as_ref())
      .map(LocalHipStr::as_str)
  }

  /// Looks up a database by org and name.
  #[inline]
  pub fn database(&self, org_id: OrgId, name: &str) -> Option<DatabaseId> {
    self
      .db_by_name
      .get(&(org_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Iterates over every database of one org.
  pub fn database_li(
    &self,
    org_id: OrgId,
  ) -> impl Iterator<Item = (&LocalHipStr<'static>, DatabaseId)> + '_ {
    self
      .db_by_name
      .iter()
      .filter_map(move |((org, name), db_id)| (*org == org_id).then_some((name, *db_id)))
  }

  /// Whether the complete database list of one org is already resident.
  #[inline]
  pub(crate) fn org_dbs_loaded(&self, org_id: OrgId) -> bool {
    self.org_dbs_loaded.contains(&org_id)
  }

  /// Marks the complete database list of one org as resident.
  #[inline]
  pub(crate) fn mark_org_dbs_loaded(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.insert(org_id);
  }

  /// Drops the residency mark of one org after a database-list change.
  #[inline]
  pub(crate) fn clear_org_dbs_loaded(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.remove(&org_id);
  }

  /// Drops every org residency mark after a full invalidation.
  #[inline]
  pub(crate) fn clear_all_org_dbs_loaded(&mut self) {
    self.org_dbs_loaded.clear();
  }

  /// Removes one database and every directory object it owns.
  ///
  /// Returns the dropped database name, or `None` when the identifier is not
  /// registered under `org_id`. Physical row ranges are reclaimed by the
  /// caller through the GC queue.
  pub fn drop_database(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Option<LocalHipStr<'static>> {
    let domain = self.db_map.remove(&(org_id, db_id))?;
    let name = domain.name?;
    if self.db_by_name.get(&(org_id, name.clone())) == Some(&db_id) {
      self.db_by_name.remove(&(org_id, name.clone()));
    }
    Some(name)
  }

  /// Records one table under its org, database and declared schema.
  pub fn insert_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: String,
    table: EmbedTable,
  ) {
    self
      .domain_mut(org_id, db_id)
      .insert_table_inner(name.as_str(), table);
  }

  /// Looks up a table by identifier.
  #[inline]
  pub fn table_by_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<&EmbedTable> {
    self.domain(org_id, db_id)?.table_by_id_of(table_id)
  }

  /// Looks up a table by identifier without requiring its org and database.
  #[inline]
  pub fn table_by_id_any(&self, table_id: TableId) -> Option<&EmbedTable> {
    self
      .db_map
      .values()
      .find_map(|domain| domain.table_by_id_of(table_id))
  }

  /// Looks up a table by its physical identity and schema scope.
  ///
  /// Replication observes physical ids on the change stream, so this index
  /// resolves them without scanning every table of the database.
  #[inline]
  pub fn table_by_phys_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> Option<&EmbedTable> {
    let domain = self.domain(org_id, db_id)?;
    let table_id = *domain.table_phys_index.get(&(phys_table_id, scope_id))?;
    domain.table_by_id_of(table_id)
  }

  /// Iterates over every table of one database.
  pub fn table_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = (&str, &EmbedTable)> + '_ {
    self.domain(org_id, db_id).into_iter().flat_map(|domain| {
      domain
        .table_by_name
        .iter()
        .map(|((_, name), table)| (name.as_str(), table))
    })
  }

  /// Looks up a table by org, database, schema and name.
  #[inline]
  pub fn table_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EmbedTable> {
    self
      .domain(org_id, db_id)?
      .table_by_name
      .get(&(schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a table by org, database and unqualified name.
  #[inline]
  pub fn table(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<&EmbedTable> {
    let domain = self.domain(org_id, db_id)?;
    let key = domain.table_key_of(name)?;
    domain.table_by_name.get(&key)
  }

  /// Mutable reference to one registered table by schema and name.
  #[inline]
  pub fn table_mut_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .table_by_name
      .get_mut(&(schema_id, LocalHipStr::from(name)))
  }

  /// Mutable reference to one registered table by unqualified name.
  #[inline]
  pub fn table_mut(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let key = domain.table_key_of(name)?;
    domain.table_by_name.get_mut(&key)
  }

  /// Drops one table entry selected by schema and name.
  pub fn drop_table_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EmbedTable> {
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .remove_table_by_key(&(schema_id, LocalHipStr::from(name)))
  }

  /// Drops one table entry selected by logical identifier.
  pub fn drop_table_by_id(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<EmbedTable> {
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .remove_table_by_id(table_id)
  }

  /// Drops one table entry and returns its removed metadata.
  pub fn drop_table(&mut self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<EmbedTable> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let key = domain.table_key_of(name)?;
    domain.remove_table_by_key(&key)
  }

  /// Moves one table into `dst_schema`, returning the updated descriptor.
  pub fn move_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    src_schema: SchemaId,
    name: &str,
    dst_schema: SchemaId,
  ) -> Option<EmbedTable> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let mut table = domain.remove_table_by_key(&(src_schema, LocalHipStr::from(name)))?;
    table.meta.schema_id = dst_schema;
    domain.insert_table_inner(name, table.clone());
    Some(table)
  }

  /// Renames one table in place, keeping its identifier and indexes.
  ///
  /// `None` means the source name is not registered; callers reject a
  /// destination that already exists before calling this method.
  pub fn rename_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    new_name: &str,
  ) -> Option<EmbedTable> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let mut table = domain.remove_table_by_key(&(schema_id, LocalHipStr::from(name)))?;
    table.meta.name = LocalHipStr::from(new_name);
    domain.insert_table_inner(new_name, table.clone());
    Some(table)
  }
}
