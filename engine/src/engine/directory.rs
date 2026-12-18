//! Lazy per-database catalog view lookup and mutation.

use super::*;

mod catalog;
mod object;

/// Lower-cased name used by case-insensitive lookup indexes.
#[inline]
fn fold_name(name: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(name.to_ascii_lowercase())
}

/// Builds the physical-table index key of one resident table.
#[inline]
fn phys_key(table: &EmbedTable) -> (i64, Option<u64>) {
  (
    table.meta.phys_table_id,
    table.meta.scope_id.map(|scope| scope.get()),
  )
}

impl DbCatalogDomain {
  /// Inserts or replaces one schema row in this domain.
  pub(super) fn insert_schema_inner(&mut self, schema: SchemaMeta) {
    let sid = schema.schema_id;
    if let Some(prev) = self.schema_map.insert(sid, schema.clone()) {
      if prev.name != schema.name && self.schema_by_name.get(&prev.name) == Some(&sid) {
        self.schema_by_name.remove(&prev.name);
      }
      let prev_fold = fold_name(prev.name.as_str());
      if self.schema_by_name_fold.get(&prev_fold) == Some(&sid) {
        self.schema_by_name_fold.remove(&prev_fold);
      }
    }
    if let Some(prev_sid) = self.schema_by_name.insert(schema.name.clone(), sid)
      && prev_sid != sid
      && let Some(prev) = self.schema_map.remove(&prev_sid)
      && self.schema_by_name_fold.get(&fold_name(prev.name.as_str())) == Some(&prev_sid)
    {
      self
        .schema_by_name_fold
        .remove(&fold_name(prev.name.as_str()));
    }
    self
      .schema_by_name_fold
      .insert(fold_name(schema.name.as_str()), sid);
  }

  /// Removes one schema row by identifier.
  pub(super) fn remove_schema_inner(&mut self, schema_id: SchemaId) -> Option<SchemaMeta> {
    let removed = self.schema_map.remove(&schema_id)?;
    if self.schema_by_name.get(&removed.name) == Some(&schema_id) {
      self.schema_by_name.remove(&removed.name);
    }
    let fold = fold_name(removed.name.as_str());
    if self.schema_by_name_fold.get(&fold) == Some(&schema_id) {
      self.schema_by_name_fold.remove(&fold);
    }
    Some(removed)
  }

  /// Resolves the parent tables one foreign-key target currently matches.
  fn matching_parent_li(&self, key: &FkParentKey) -> Vec<TableId> {
    match &key.schema {
      Some(schema_fold) => self
        .schema_by_name_fold
        .get(schema_fold)
        .and_then(|schema_id| {
          self
            .table_by_name_fold
            .get(&(*schema_id, key.table.clone()))
            .copied()
        })
        .into_iter()
        .collect(),
      None => self
        .table_any_name_fold
        .get(&key.table)
        .cloned()
        .unwrap_or_default(),
    }
  }

  /// Removes the child-side foreign-key contributions of `table_id`.
  fn unlink_fk_child(&mut self, table_id: TableId) {
    if let Some(key_li) = self.child_fk_key_li.remove(&table_id) {
      for key in key_li {
        let empty = if let Some(li) = self.fk_ref_map.get_mut(&key) {
          li.retain(|edge| edge.child_id != table_id);
          li.is_empty()
        } else {
          false
        };
        if empty {
          self.fk_ref_map.remove(&key);
        }
      }
    }
    if let Some(parent_li) = self.child_parent_li.remove(&table_id) {
      for parent_id in parent_li {
        let empty = if let Some(li) = self.incoming_fk.get_mut(&parent_id) {
          li.retain(|item| item.child.table_id != table_id);
          li.is_empty()
        } else {
          false
        };
        if empty {
          self.incoming_fk.remove(&parent_id);
        }
      }
    }
  }

  /// Unlinks one table from every secondary index and reverse FK index.
  fn unlink_table(&mut self, table_id: TableId, table: &EmbedTable, key: Option<&TableName>) {
    if let Some(key) = key
      && self.table_id_index.get(&table_id) == Some(key)
    {
      self.table_id_index.remove(&table_id);
    }
    self.table_phys_index.remove(&phys_key(table));
    let fold = fold_name(table.meta.name.as_str());
    let fold_key = (table.meta.schema_id, fold.clone());
    if self.table_by_name_fold.get(&fold_key) == Some(&table_id) {
      self.table_by_name_fold.remove(&fold_key);
    }
    if let Some(li) = self.table_any_name_fold.get_mut(&fold) {
      li.retain(|id| *id != table_id);
      if li.is_empty() {
        self.table_any_name_fold.remove(&fold);
      }
    }
    self.unlink_fk_child(table_id);
    self.incoming_fk.remove(&table_id);
  }

  /// Removes one table selected by its schema-qualified name key.
  fn remove_table_by_key(&mut self, key: &TableName) -> Option<EmbedTable> {
    let removed = self.table_by_name.remove(key)?;
    self.unlink_table(removed.meta.table_id, &removed, Some(key));
    Some(removed)
  }

  /// Removes one table selected by its logical identifier.
  fn remove_table_by_id(&mut self, table_id: TableId) -> Option<EmbedTable> {
    let key = self.table_id_index.get(&table_id)?.clone();
    self.remove_table_by_key(&key)
  }

  /// Rebuilds the parent-side entry of `table_id` after insertion.
  fn index_parent_fk(&mut self, table: &EmbedTable) {
    let table_id = table.meta.table_id;
    let table_fold = fold_name(table.meta.name.as_str());
    let schema_fold = self
      .schema_map
      .get(&table.meta.schema_id)
      .map(|schema| fold_name(schema.name.as_str()));
    let mut matched_li = Vec::new();
    if let Some(li) = self.fk_ref_map.get(&FkParentKey {
      schema: None,
      table: table_fold.clone(),
    }) {
      matched_li.extend(li.iter().cloned());
    }
    if let Some(schema_fold) = schema_fold
      && let Some(li) = self.fk_ref_map.get(&FkParentKey {
        schema: Some(schema_fold),
        table: table_fold,
      })
    {
      matched_li.extend(li.iter().cloned());
    }
    for edge in matched_li {
      let child_meta = self
        .table_id_index
        .get(&edge.child_id)
        .and_then(|key| self.table_by_name.get(key))
        .map(|child| child.meta.clone());
      let Some(child_meta) = child_meta else {
        continue;
      };
      self
        .incoming_fk
        .entry(table_id)
        .or_default()
        .push(IncomingFk {
          child: child_meta,
          fk: edge.fk,
        });
      let parent_li = self.child_parent_li.entry(edge.child_id).or_default();
      if !parent_li.contains(&table_id) {
        parent_li.push(table_id);
      }
    }
  }

  /// Indexes the outgoing foreign keys of `table` on the child side.
  fn index_child_fk(&mut self, table: &EmbedTable) {
    let table_id = table.meta.table_id;
    let mut key_li = Vec::with_capacity(table.fk_li.len());
    let mut parent_li = Vec::new();
    for fk in &table.fk_li {
      let key = FkParentKey {
        schema: fk
          .ref_schema
          .as_ref()
          .map(|schema| fold_name(schema.as_str())),
        table: fold_name(fk.ref_table.as_str()),
      };
      key_li.push(key.clone());
      let parent_id_li = self.matching_parent_li(&key);
      self.fk_ref_map.entry(key).or_default().push(ChildFkRef {
        child_id: table_id,
        fk: fk.clone(),
      });
      for parent_id in parent_id_li {
        self
          .incoming_fk
          .entry(parent_id)
          .or_default()
          .push(IncomingFk {
            child: table.meta.clone(),
            fk: fk.clone(),
          });
        if !parent_li.contains(&parent_id) {
          parent_li.push(parent_id);
        }
      }
    }
    if !key_li.is_empty() {
      self.child_fk_key_li.insert(table_id, key_li);
    }
    if !parent_li.is_empty() {
      let recorded = self.child_parent_li.entry(table_id).or_default();
      for parent_id in parent_li {
        if !recorded.contains(&parent_id) {
          recorded.push(parent_id);
        }
      }
    }
  }

  /// Inserts one table and maintains every name, id, physical and FK index.
  fn insert_table_inner(&mut self, name: &str, table: EmbedTable) {
    let table_id = table.meta.table_id;
    let key = (table.meta.schema_id, LocalHipStr::from(name));
    if self.table_by_name.contains_key(&key) {
      self.remove_table_by_key(&key);
    }
    if self.table_id_index.contains_key(&table_id) {
      self.remove_table_by_id(table_id);
    }
    let fold = fold_name(name);
    self.table_id_index.insert(table_id, key.clone());
    self
      .table_by_name_fold
      .insert((table.meta.schema_id, fold.clone()), table_id);
    let name_li = self.table_any_name_fold.entry(fold).or_default();
    if !name_li.contains(&table_id) {
      name_li.push(table_id);
    }
    self.table_phys_index.insert(phys_key(&table), table_id);
    self.index_parent_fk(&table);
    self.index_child_fk(&table);
    self.table_by_name.insert(key, table);
  }

  /// Clears every object row and index while keeping the database identity.
  pub(super) fn clear_objects(&mut self) {
    self.schema_map.clear();
    self.schema_by_name.clear();
    self.schema_by_name_fold.clear();
    self.table_by_name.clear();
    self.table_id_index.clear();
    self.table_by_name_fold.clear();
    self.table_any_name_fold.clear();
    self.table_phys_index.clear();
    self.view_map.clear();
    self.sequence_map.clear();
    self.enum_map.clear();
    self.publication_map.clear();
    self.subscription_map.clear();
    self.incoming_fk.clear();
    self.fk_ref_map.clear();
    self.child_fk_key_li.clear();
    self.child_parent_li.clear();
  }

  /// Resolves an unqualified table name, preferring `public`.
  fn table_key_of(&self, name: &str) -> Option<TableName> {
    let mut fallback = None;
    for key in self.table_by_name.keys() {
      if key.1.as_str() == name {
        if key.0 == DEFAULT_SCHEMA_ID {
          return Some(key.clone());
        }
        if fallback.is_none_or(|current: &TableName| key.0 < current.0) {
          fallback = Some(key);
        }
      }
    }
    fallback.cloned()
  }

  /// Looks up one table by identifier.
  fn table_by_id_of(&self, table_id: TableId) -> Option<&EmbedTable> {
    let key = self.table_id_index.get(&table_id)?;
    self.table_by_name.get(key)
  }
}

impl OrgCatalog {
  /// Returns the domain of one `(org_id, db_id)` pair, creating it on demand.
  #[inline]
  pub(super) fn domain_mut(&mut self, org_id: OrgId, db_id: DatabaseId) -> &mut DbCatalogDomain {
    self.db_map.entry((org_id, db_id)).or_default()
  }

  /// Returns the domain of one `(org_id, db_id)` pair if present.
  #[inline]
  pub(super) fn domain(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&DbCatalogDomain> {
    self.db_map.get(&(org_id, db_id))
  }
}
