//! Lazy per-database catalog eviction and restore.

use anydb_plan::PolicyMeta;

use super::*;
use crate::catalog_store::LoadedSchema;

impl OrgCatalog {
  /// Replaces every object of one database from a fresh lazy load.
  ///
  /// Rows of sibling databases are never touched, so a scoped reload of
  /// `(org_id, db_id)` leaves every other resident database byte-identical.
  pub(crate) fn apply_db_loaded(&mut self, org_id: OrgId, db_id: DatabaseId, img: &LoadedDb) {
    self.remove_db_rows(org_id, db_id);
    self.insert_database_meta(org_id, img.db.clone());
    for schema in &img.schema_li {
      self.insert_schema(org_id, schema.clone());
    }
    for (name, table) in &img.table_li {
      self.insert_table(org_id, db_id, name.clone(), table.clone());
    }
    for entry in &img.view_li {
      self.insert_view(org_id, db_id, entry.clone());
    }
    for entry in &img.sequence_li {
      self.insert_sequence(org_id, db_id, entry.clone());
    }
    for item in &img.enum_li {
      self.insert_enum(org_id, db_id, item.clone());
    }
    for entry in &img.pub_li {
      self.insert_publication(org_id, db_id, entry.clone());
    }
    for entry in &img.sub_li {
      self.insert_subscription(org_id, db_id, entry.clone());
    }
    self.full_load_cnt = self.full_load_cnt.saturating_add(1);
  }

  /// Drops every object row of one database, keeping its name and descriptor.
  fn remove_db_rows(&mut self, org_id: OrgId, db_id: DatabaseId) {
    if let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) {
      domain.clear_objects();
    }
  }

  /// Updates one resident database descriptor after a catalog rename.
  pub fn rename_database(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    self.insert_database_meta(org_id, meta);
  }

  /// Evicts one database and every object row it owns.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    let _ = self.drop_database(org_id, db_id);
  }

  /// Clears cached database names and descriptors of one org without
  /// disturbing loaded per-database objects.
  fn clear_org_db_index(&mut self, org_id: OrgId) {
    self.db_by_name.retain(|(org, _), _| *org != org_id);
    for ((org, _), domain) in &mut self.db_map {
      if *org == org_id {
        domain.name = None;
        domain.meta = None;
      }
    }
  }

  /// Replaces the org's cached database list from an authoritative scan
  /// while keeping loaded per-database object rows resident.
  pub(crate) fn apply_org_dbs(&mut self, org_id: OrgId, db_li: Vec<DatabaseMeta>) {
    self.clear_org_db_index(org_id);
    for db in db_li {
      self.insert_database_meta(org_id, db);
    }
    self.mark_org_dbs_loaded(org_id);
  }

  /// Drops the org name mapping and the database-list residency mark.
  ///
  /// Resident database descriptors and object rows stay untouched: an org
  /// control-plane change does not rewrite the objects of its databases, and
  /// the next reload or `apply_org_dbs` replaces the descriptors atomically.
  pub(crate) fn evict_org(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.remove(&org_id);
    self.org_name.remove(&org_id);
    self.org_by_name.retain(|_, id| *id != org_id);
  }

  /// Stable identifiers of every table resident in one database.
  pub fn table_id_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<TableId> {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.table_by_name.values())
      .map(|table| table.meta.table_id)
      .collect()
  }

  /// Applies one point-loaded table descriptor.
  ///
  /// The caller has already attached the table's resident policy list. The
  /// directory replaces any previous descriptor with the same identifier and
  /// updates the reverse foreign-key index.
  pub(crate) fn apply_table_loaded(&mut self, org_id: OrgId, db_id: DatabaseId, table: EmbedTable) {
    let name = table.meta.name.to_string();
    self.insert_table(org_id, db_id, name, table);
    self.table_refresh_cnt = self.table_refresh_cnt.saturating_add(1);
  }

  /// Applies one point-refreshed database descriptor.
  pub(crate) fn apply_database_loaded(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    self.insert_database_meta(org_id, meta);
    self.database_refresh_cnt = self.database_refresh_cnt.saturating_add(1);
  }

  /// Replaces one schema and every non-table object it owns from a scoped load.
  ///
  /// Tables are refreshed by their own table-level events, so this only updates
  /// schema rows, views, sequences, enums, publications, subscriptions and the
  /// row-security policy lists attached to resident tables.
  pub(crate) fn apply_schema_loaded(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    loaded: &LoadedSchema,
  ) {
    let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) else {
      return;
    };
    match &loaded.schema {
      Some(schema) => domain.insert_schema_inner(schema.clone()),
      None => {
        domain.remove_schema_inner(schema_id);
      }
    }
    domain.view_map.retain(|(sid, _), _| *sid != schema_id);
    domain.sequence_map.retain(|(sid, _), _| *sid != schema_id);
    domain.enum_map.retain(|(sid, _), _| *sid != schema_id);
    if schema_id == DEFAULT_SCHEMA_ID {
      domain.publication_map.clear();
      domain.subscription_map.clear();
    }
    for entry in &loaded.view_li {
      let key = (entry.meta.schema_id, entry.meta.name.clone());
      domain.view_map.insert(key, entry.clone());
    }
    for entry in &loaded.sequence_li {
      let key = (entry.meta.schema_id, entry.meta.name.clone());
      domain.sequence_map.insert(key, entry.clone());
    }
    for item in &loaded.enum_li {
      let key = (item.schema_id, item.name.clone());
      domain.enum_map.insert(key, item.clone());
    }
    for entry in &loaded.pub_li {
      domain
        .publication_map
        .insert(LocalHipStr::from(entry.name.as_str()), entry.clone());
    }
    for entry in &loaded.sub_li {
      domain
        .subscription_map
        .insert(LocalHipStr::from(entry.name.as_str()), entry.clone());
    }
    let mut policy_map: HashMap<TableId, Vec<PolicyMeta>> = HashMap::default();
    for item in &loaded.policy_li {
      policy_map
        .entry(item.policy_meta.table_id)
        .or_default()
        .push(item.policy_meta.clone());
    }
    for table in domain.table_by_name.values_mut() {
      if table.meta.schema_id == schema_id {
        table.policy_li = policy_map.remove(&table.meta.table_id).unwrap_or_default();
      } else if let Some(policy_li) = policy_map.remove(&table.meta.table_id) {
        table.policy_li = policy_li;
      }
    }
    self.schema_refresh_cnt = self.schema_refresh_cnt.saturating_add(1);
  }

  /// Records one completed incremental refresh batch.
  pub(crate) fn record_incremental_batch(&mut self) {
    self.incremental_refresh_cnt = self.incremental_refresh_cnt.saturating_add(1);
  }

  /// Number of whole-database loads applied by this core.
  #[cfg(test)]
  #[inline]
  pub(crate) fn full_load_cnt(&self) -> u64 {
    self.full_load_cnt
  }

  /// Number of incremental refresh batches applied by this core.
  #[cfg(test)]
  #[inline]
  pub(crate) fn incremental_refresh_cnt(&self) -> u64 {
    self.incremental_refresh_cnt
  }

  /// Number of single-table point refreshes applied by this core.
  #[cfg(test)]
  #[inline]
  pub(crate) fn table_refresh_cnt(&self) -> u64 {
    self.table_refresh_cnt
  }

  /// Number of schema-scoped refreshes applied by this core.
  #[cfg(test)]
  #[inline]
  pub(crate) fn schema_refresh_cnt(&self) -> u64 {
    self.schema_refresh_cnt
  }

  /// Number of database-row point refreshes applied by this core.
  #[cfg(test)]
  #[inline]
  pub(crate) fn database_refresh_cnt(&self) -> u64 {
    self.database_refresh_cnt
  }
}
