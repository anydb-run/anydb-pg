//! Declarative partition scheme registry and routing.

use anydb_base::TableId;
use anydb_spi_kv::KvStore;

use super::*;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Registers a declarative `RANGE`, `LIST`, or `HASH` partition scheme for `table`.
  pub fn create_partition_scheme(
    &self,
    root: PartitionRoot<'_>,
    key_col_li: Vec<ColId>,
    key_kind_li: Vec<ValueKind>,
    strategy: PartitionStrategy,
  ) -> Result<(), String> {
    let PartitionRoot {
      org_id,
      db_id,
      table,
      root_table_id,
      root_phys_table_id,
    } = root;
    let cfg = SchemeCfg::new(
      table,
      root_table_id,
      root_phys_table_id,
      key_col_li.clone(),
      strategy,
    )
    .with_owner(org_id.get(), db_id.get())
    .with_key_kind_li(key_kind_li.clone());
    let scheme = PartitionScheme::new(cfg, Vec::new()).map_err(|err| err.to_string())?;
    self.part_map.borrow_mut().insert(
      (org_id, db_id, TableId::new(root_table_id)),
      PartitionEntry {
        dir: PartitionDirectory::new(scheme),
        org_id: org_id.get(),
        db_id: db_id.get(),
        parent: table.to_owned(),
        root_table_id,
        root_phys_table_id,
        key_col_li,
        key_kind_li,
        strategy,
        child_li: Vec::new(),
      },
    );
    self.bump_part_epoch();
    Ok(())
  }

  /// Attaches one child partition (`CREATE TABLE child PARTITION OF parent ...`).
  pub fn attach_partition(
    &self,
    root: PartitionRoot<'_>,
    child: PartitionChild,
  ) -> Result<(), String> {
    let PartitionRoot {
      org_id,
      db_id,
      table: parent,
      root_table_id,
      ..
    } = root;
    let PartitionChild {
      name: child_name,
      table_id: child_table_id,
      phys_table_id: child_phys_table_id,
      bound,
    } = child;
    let mut map = self.part_map.borrow_mut();
    let entry = map
      .get_mut(&(org_id, db_id, TableId::new(root_table_id)))
      .ok_or_else(|| format!("table \"{parent}\" is not partitioned"))?;
    let meta = PartitionMeta::new(child_name.clone(), child_table_id, child_phys_table_id)
      .with_tier_policy(TierPolicy::HOT_ONLY);
    let mut child_li = entry.child_li.clone();
    child_li.retain(|(_, existing, _)| existing.table_id != child_table_id);
    child_li.push((child_name, meta, bound));
    // Build the replacement directory before mutating the entry so a rejected
    // candidate leaves both the child list and the routing directory intact.
    let dir = build_partition_dir(entry, &entry.parent, &child_li)?;
    entry.child_li = child_li;
    entry.dir = dir;
    drop(map);
    self.bump_part_epoch();
    Ok(())
  }

  /// Detaches a dropped child partition from any parent scheme referencing it.
  pub fn detach_partition_child(&self, org_id: OrgId, db_id: DatabaseId, child_table_id: TableId) {
    let _ = self.detach_partition_child_parent(org_id, db_id, child_table_id);
  }

  /// Detaches a dropped child partition and returns the parent's `root_table_id`
  /// when a parent scheme changed.
  pub(crate) fn detach_partition_child_parent(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    child_table_id: TableId,
  ) -> Option<u64> {
    let mut map = self.part_map.borrow_mut();
    let mut touched = Vec::new();
    for (&(tid, db, key_table_id), entry) in map.iter() {
      if tid != org_id || db != db_id {
        continue;
      }
      if !entry
        .child_li
        .iter()
        .any(|(_, meta, _)| meta.table_id == child_table_id.get())
      {
        continue;
      }
      let mut child_li = entry.child_li.clone();
      child_li.retain(|(_, meta, _)| meta.table_id != child_table_id.get());
      match build_partition_dir(entry, &entry.parent, &child_li) {
        Ok(dir) => touched.push((tid, db, key_table_id, child_li, dir)),
        Err(err) => log::warn!(
          "failed to rebuild partition directory for {}: {err}",
          entry.parent
        ),
      }
    }
    let mut parent_id = None;
    for (tid, db, key_table_id, child_li, dir) in touched {
      if let Some(entry) = map.get_mut(&(tid, db, key_table_id)) {
        entry.child_li = child_li;
        entry.dir = dir;
        parent_id = Some(entry.root_table_id);
      }
    }
    let _ = map.remove(&(org_id, db_id, child_table_id));
    drop(map);
    self.bump_part_epoch();
    parent_id
  }

  /// Updates partition scheme names after `ALTER TABLE ... RENAME TO`.
  pub(crate) fn rename_partition_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    new_name: &str,
  ) {
    let mut map = self.part_map.borrow_mut();
    let mut touched = Vec::new();
    for (&(tid, db, key_table_id), entry) in map.iter() {
      if tid != org_id || db != db_id {
        continue;
      }
      let mut parent = entry.parent.clone();
      let mut changed = false;
      if key_table_id == table_id {
        parent = new_name.to_owned();
        changed = true;
      }
      let mut child_li = entry.child_li.clone();
      for (cname, meta, _) in &mut child_li {
        if meta.table_id == table_id.get() {
          *cname = new_name.to_owned();
          meta.name = LocalHipStr::from(new_name);
          changed = true;
        }
      }
      if changed {
        match build_partition_dir(entry, &parent, &child_li) {
          Ok(dir) => touched.push((tid, db, key_table_id, parent, child_li, dir)),
          Err(err) => log::warn!(
            "failed to rebuild partition directory for {}: {err}",
            entry.parent
          ),
        }
      }
    }
    for (tid, db, key_table_id, parent, child_li, dir) in touched {
      if let Some(entry) = map.get_mut(&(tid, db, key_table_id)) {
        entry.parent = parent;
        entry.child_li = child_li;
        entry.dir = dir;
      }
    }
    drop(map);
    self.bump_part_epoch();
  }

  /// Restores a persisted partition snapshot losslessly, preserving `schema_epoch`,
  /// `PartitionState`, `TierPolicy`, and `key_kind_li`.
  pub(crate) fn restore_partition_snapshot(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    part: &PartEntrySnapshot,
  ) -> Result<(), String> {
    let entry = Self::build_partition_entry(org_id, db_id, part)?;
    self
      .part_map
      .borrow_mut()
      .insert((org_id, db_id, TableId::new(part.root_table_id)), entry);
    self.bump_part_epoch();
    Ok(())
  }

  /// Builds the in-memory partition entry of one persisted snapshot.
  pub(crate) fn build_partition_entry(
    org_id: OrgId,
    db_id: DatabaseId,
    part: &PartEntrySnapshot,
  ) -> Result<PartitionEntry, String> {
    let part_li: Vec<Partition> = part
      .child_li
      .iter()
      .map(|(_, meta, bound)| Partition::new(meta.clone(), bound.clone()))
      .collect();
    let cfg = SchemeCfg::new(
      part.parent.as_str(),
      part.root_table_id,
      part.root_phys_table_id,
      part.key_col_li.clone(),
      part.strategy,
    )
    .with_owner(org_id.get(), db_id.get())
    .with_key_kind_li(part.key_kind_li.clone());
    let mut scheme = PartitionScheme::new(cfg, part_li).map_err(|err| err.to_string())?;
    scheme.schema_epoch = part.schema_epoch;
    Ok(PartitionEntry {
      dir: PartitionDirectory::new(scheme),
      org_id: org_id.get(),
      db_id: db_id.get(),
      parent: part.parent.clone(),
      root_table_id: part.root_table_id,
      root_phys_table_id: part.root_phys_table_id,
      key_col_li: part.key_col_li.clone(),
      key_kind_li: part.key_kind_li.clone(),
      strategy: part.strategy,
      child_li: part.child_li.clone(),
    })
  }

  /// Clones the routing directory of one registered partition scheme.
  pub(crate) fn partition_directory(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    parent_table_id: TableId,
  ) -> Option<PartitionDirectory> {
    self
      .part_map
      .borrow()
      .get(&(org_id, db_id, parent_table_id))
      .map(|entry| entry.dir.clone())
  }

  /// Stores one routing transition and mirrors its children into the snapshot.
  pub(crate) fn store_partition_directory(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    parent_table_id: TableId,
    dir: PartitionDirectory,
  ) {
    let mut map = self.part_map.borrow_mut();
    if let Some(entry) = map.get_mut(&(org_id, db_id, parent_table_id)) {
      entry.child_li = dir
        .root()
        .part_li()
        .iter()
        .map(|part| {
          (
            part.meta.name.to_string(),
            part.meta.clone(),
            part.bound.clone(),
          )
        })
        .collect();
      entry.dir = dir;
      drop(map);
      self.bump_part_epoch();
    }
  }

  /// Exports the partition scheme snapshot owned by `root_table_id`, if any.
  pub(crate) fn part_snapshot_for_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    root_table_id: u64,
  ) -> Option<PartEntrySnapshot> {
    self
      .part_map
      .borrow()
      .get(&(org_id, db_id, TableId::new(root_table_id)))
      .map(|entry| PartEntrySnapshot {
        parent: entry.parent.clone(),
        root_table_id: entry.root_table_id,
        root_phys_table_id: entry.root_phys_table_id,
        key_col_li: entry.key_col_li.clone(),
        key_kind_li: entry.key_kind_li.clone(),
        strategy: entry.strategy,
        schema_epoch: entry.dir.root().schema_epoch,
        child_li: entry.child_li.clone(),
      })
  }

  /// Builds a hash partition directory for `table`.
  ///
  /// # Errors
  ///
  /// Returns the scheme-construction failure.
  pub fn create_hash_partition(
    &self,
    root: PartitionRoot<'_>,
    part_cnt: u32,
  ) -> Result<(), String> {
    let modulus = part_cnt.max(1);
    let PartitionRoot {
      root_table_id,
      root_phys_table_id,
      table,
      ..
    } = root;
    self.create_partition_scheme(
      root,
      vec![ColId::new(1)],
      vec![ValueKind::Int],
      PartitionStrategy::Hash { modulus },
    )?;
    for remainder in 0..modulus {
      self.attach_partition(
        root,
        PartitionChild {
          name: format!("{table}_p{remainder}"),
          table_id: root_table_id + u64::from(remainder) + 1,
          phys_table_id: root_phys_table_id + i64::from(remainder) + 1,
          bound: PartBound::Hash { modulus, remainder },
        },
      )?;
    }
    Ok(())
  }

  /// Routes a partition key tuple to its child partition route, if `table_id` is partitioned.
  pub fn route_partition_row(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    key_li: &[Vec<PartValue>],
  ) -> Option<Result<PartitionRoute, String>> {
    let map = self.part_map.borrow();
    let entry = map.get(&(org_id, db_id, table_id))?;
    let routed = entry.dir.route(key_li).map_err(|err| err.to_string());
    Some(routed.map(|part| PartitionRoute {
      child_name: String::from(part.name.as_str()),
      table_id: part.table_id,
      phys_table_id: part.phys_table_id,
    }))
  }

  /// Routes one integer key to its physical partition.
  ///
  /// # Errors
  ///
  /// Returns the routing failure, or `None` when the table is not partitioned.
  pub fn partition_for(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    key: i64,
  ) -> Option<Result<i64, String>> {
    self
      .route_partition_row(org_id, db_id, table_id, &[vec![PartValue::Int(key)]])
      .map(|res| res.map(|route| route.phys_table_id))
  }

  /// Whether `table_id` has a registered declarative partition scheme.
  pub fn is_partitioned(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) -> bool {
    self
      .part_map
      .borrow()
      .contains_key(&(org_id, db_id, table_id))
  }

  /// Partition key columns for a partitioned parent table.
  pub fn partition_key_col_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<Vec<ColId>> {
    self
      .part_map
      .borrow()
      .get(&(org_id, db_id, table_id))
      .map(|e| e.key_col_li.clone())
  }

  /// Lists every attached child partition of `parent_table_id`.
  pub fn partition_child_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    parent_table_id: TableId,
  ) -> Vec<PartitionRoute> {
    let map = self.part_map.borrow();
    let Some(entry) = map.get(&(org_id, db_id, parent_table_id)) else {
      return Vec::new();
    };
    entry
      .child_li
      .iter()
      .map(|(name, meta, _)| PartitionRoute {
        child_name: name.clone(),
        table_id: meta.table_id,
        phys_table_id: meta.phys_table_id,
      })
      .collect()
  }

  /// Removes a partitioned scheme and all nested child partition schemes, returning dropped child names.
  pub fn drop_partition_scheme(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    parent_table_id: TableId,
  ) -> Vec<String> {
    let mut map = self.part_map.borrow_mut();
    let mut dropped = Vec::new();
    let mut queue = vec![(org_id, db_id, parent_table_id)];
    while let Some(key) = queue.pop() {
      if let Some(entry) = map.remove(&key) {
        for (child_name, meta, _) in entry.child_li {
          dropped.push(child_name);
          queue.push((org_id, db_id, TableId::new(meta.table_id)));
        }
      }
    }
    dropped
  }

  /// Resolves the partitioned parent `TableId` for an attached child partition table.
  pub fn parent_of_child(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    child_table_id: TableId,
  ) -> Option<TableId> {
    let map = self.part_map.borrow();
    for (&(tid, db, _), entry) in map.iter() {
      if tid != org_id || db != db_id {
        continue;
      }
      if entry
        .child_li
        .iter()
        .any(|(_, meta, _)| meta.table_id == child_table_id.get())
      {
        return Some(TableId::new(entry.root_table_id));
      }
    }
    None
  }
}

fn build_partition_dir(
  entry: &PartitionEntry,
  parent: &str,
  child_li: &[(String, PartitionMeta, PartBound)],
) -> Result<PartitionDirectory, String> {
  let epoch = entry.dir.root().schema_epoch;
  let part_li: Vec<Partition> = child_li
    .iter()
    .map(|(_, m, b)| Partition::new(m.clone(), b.clone()))
    .collect();
  let cfg = SchemeCfg::new(
    parent,
    entry.root_table_id,
    entry.root_phys_table_id,
    entry.key_col_li.clone(),
    entry.strategy,
  )
  .with_owner(entry.org_id, entry.db_id)
  .with_key_kind_li(entry.key_kind_li.clone());
  let mut scheme = PartitionScheme::new(cfg, part_li).map_err(|err| err.to_string())?;
  scheme.schema_epoch = epoch;
  Ok(PartitionDirectory::new(scheme))
}

/// Declared value family of every partition key column.
///
/// The family must match what [`datum_to_part_value`] produces at routing
/// time; an unsupported key type is rejected instead of silently falling back
/// to bound inference.
pub fn key_kind_li_for(meta: &TableMeta, key_col_li: &[ColId]) -> Result<Vec<ValueKind>, String> {
  key_col_li
    .iter()
    .map(|col_id| {
      let col = meta
        .column(*col_id)
        .ok_or_else(|| format!("partition key column {col_id:?} does not exist"))?;
      let kind = match col.pg_type {
        SqlType::Bool => ValueKind::Bool,
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => ValueKind::Int,
        SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => ValueKind::Uint,
        SqlType::Float4 | SqlType::Float8 => ValueKind::Float,
        SqlType::Numeric | SqlType::Money => ValueKind::Decimal,
        SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name => {
          ValueKind::Text
        }
        SqlType::Bytea => ValueKind::Bytes,
        other => {
          return Err(format!(
            "partition key column \"{}\" has unsupported type {}",
            col.name.as_str(),
            other.name()
          ));
        }
      };
      Ok(kind)
    })
    .collect()
}
