//! Database scope eviction, staleness marking and drop tombstones.

use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, TenantId};

use super::*;
use crate::tier2::view_trigger_rel_id;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Active plugin generation of `(org_id, db_id)` observed in `db_state`.
  #[inline]
  pub fn db_plugin_gen(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .and_then(|state| state.evicted_inv_gen)
      .unwrap_or(0)
  }

  /// Builds the [`PluginScope`] carrying the current generation of `(org_id, db_id)`,
  /// rejecting a zero organization identifier.
  #[inline]
  pub fn try_plugin_scope(&self, org_id: OrgId, db_id: DatabaseId) -> Result<PluginScope> {
    let tenant_id = TenantId::new(org_id.get())
      .ok_or_else(|| Error::Config(Box::new(String::from("org id must not be zero"))))?;
    Ok(PluginScope::with_gen(
      tenant_id,
      SpiDatabaseId::new(db_id.get()),
      self.db_plugin_gen(org_id, db_id),
    ))
  }

  /// Builds the [`PluginScope`] carrying the current generation of `(org_id, db_id)`.
  ///
  /// Panics if `org_id.get() == 0`.
  #[inline]
  pub fn plugin_scope(&self, org_id: OrgId, db_id: DatabaseId) -> PluginScope {
    self
      .try_plugin_scope(org_id, db_id)
      .expect("plugin_scope requires non-zero org_id")
  }
  /// Marks one database stale after a non-drop invalidation.
  ///
  /// The caller has already applied the matching scoped catalog invalidation
  /// to the L1 cache and the schema proof. Resident `dir`, `tier2`,
  /// `plugin_reg`, `table_store` and `sequence` state stays untouched: the next
  /// entry point replaces it atomically, so an in-flight statement never sees an
  /// empty directory. `applied_inv_gen` stays unchanged: an in-flight load may
  /// still publish its older snapshot, which is a valid view to read, while the
  /// advanced `inv_gen` keeps the scope stale for the next entry point. Only
  /// `drop_autoid` windows are dropped eagerly because a removed or repartitioned
  /// table must not keep minting identifiers.
  ///
  /// This is also the single recovery entry for a stale-schema retry: marking
  /// the scope stale lets the next [`Self::ensure_db_loaded`] read one fresh
  /// snapshot and replace the resident view atomically.
  pub fn mark_db_stale(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    new_epoch: u64,
    drop_autoid: Option<TableId>,
  ) -> u64 {
    let epoch = {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((org_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      entry.epoch = entry.epoch.saturating_add(1).max(new_epoch);
      entry.loaded = false;
      entry.needs_full = true;
      entry.pending_table.clear();
      entry.pending_schema.clear();
      entry.epoch
    };
    self.sync_executor_epoch(org_id, db_id, epoch);
    if let Some(table_id) = drop_autoid {
      self.invalidate_table_auto_id(org_id, db_id, table_id);
    }
    self.cluster.lock_wake.signal();
    epoch
  }

  /// Marks one database stale for a single-table incremental refresh.
  ///
  /// A full reload already requested by an earlier invalidation subsumes this
  /// point refresh, so no pending entry is recorded in that case.
  pub(crate) fn mark_table_pending(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    target: (SchemaId, TableId),
    new_epoch: u64,
    drop_autoid: Option<TableId>,
  ) -> u64 {
    let (schema_id, table_id) = target;
    let epoch = {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((org_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      entry.epoch = entry.epoch.saturating_add(1).max(new_epoch);
      entry.loaded = false;
      if !entry.needs_full {
        let prev = entry
          .pending_table
          .entry((schema_id, table_id))
          .or_insert(0);
        *prev = (*prev).max(new_epoch);
      }
      entry.epoch
    };
    self.sync_executor_epoch(org_id, db_id, epoch);
    if let Some(table_id) = drop_autoid {
      self.invalidate_table_auto_id(org_id, db_id, table_id);
    }
    self.cluster.lock_wake.signal();
    epoch
  }

  /// Marks one database stale for a schema-scoped incremental refresh.
  pub(crate) fn mark_schema_pending(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> u64 {
    let epoch = {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((org_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      entry.epoch = entry.epoch.saturating_add(1);
      entry.loaded = false;
      if !entry.needs_full {
        entry.pending_schema.insert(schema_id);
      }
      entry.epoch
    };
    self.sync_executor_epoch(org_id, db_id, epoch);
    self.cluster.lock_wake.signal();
    epoch
  }

  /// Invalidates the distributed auto-increment windows owned by one table.
  fn invalidate_table_auto_id(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) {
    self
      .catalog
      .auto_id
      .0
      .invalidate_table(org_id.get(), db_id.get(), table_id.get());
    let _ = self
      .catalog
      .sys_id
      .invalidate_table(org_id.get(), db_id.get(), table_id.get());
  }

  /// Evicts one database at storage timestamp `drop_ts` and fences older reads.
  pub(crate) fn evict_db_scope_at(&self, org_id: OrgId, db_id: DatabaseId, drop_ts: Tso) {
    self.evict_db_scope_inner(org_id, db_id, drop_ts, false);
  }

  /// Evicts any resident generation of `(org_id, db_id)` before a same-name
  /// database is created again.
  ///
  /// A remote `DROP DATABASE` whose CDC event has not reached this core yet
  /// leaves the previous generation in the local directory. The descriptors and
  /// module state of that generation must not leak into the recreated database,
  /// while `exist_ts` is preserved so the delayed drop stays causally older.
  pub(crate) fn evict_stale_db_gen(&self, org_id: OrgId, db_id: DatabaseId) {
    // A recreated database must not inherit a cached descriptor, name hint or
    // resident object of the previous generation, even when the local
    // directory never observed that generation. The eviction always runs, so
    // the L1 cache is cleared as well, while `exist_ts` is preserved so the
    // delayed drop stays causally older than the recreation.
    self.evict_db_scope_inner(org_id, db_id, Tso::ZERO, true);
  }

  /// Evicts one database from every per-core cache and marks it cold.
  fn evict_db_scope_inner(&self, org_id: OrgId, db_id: DatabaseId, drop_ts: Tso, keep_exist: bool) {
    // The L1 table cache and its name hints still hold descriptors of the
    // evicted generation; a recreated database must start from empty state.
    self.catalog.kv.cache().remove_db(org_id.get(), db_id.get());
    let (table_id_li, view_rel_id_li) = {
      let dir = self.catalog.dir.borrow();
      let table_id_li = dir.table_id_li(org_id, db_id);
      let view_rel_id_li: Vec<u64> = dir
        .view_li(org_id, db_id)
        .map(|view| view_trigger_rel_id(org_id, db_id, view.meta.view_id))
        .collect();
      (table_id_li, view_rel_id_li)
    };
    self.catalog.dir.borrow_mut().evict_db(org_id, db_id);
    self.catalog.acl.borrow_mut().clear_db(org_id, db_id);
    self.invalidate_pg_db_cache(org_id, db_id);
    {
      let mut store = self.catalog.table_store.borrow_mut();
      for table_id in &table_id_li {
        store.remove(table_id);
      }
    }
    self.catalog.sequence.borrow_mut().clear_db(org_id, db_id);
    self.tier2.evict_db_scope(org_id, db_id);
    for table_id in &table_id_li {
      self.tier2.evict_table(org_id, db_id, table_id.get());
    }
    for rel_id in &view_rel_id_li {
      self.tier2.evict_table(org_id, db_id, *rel_id);
    }
    {
      // An empty restore removes both extensions and C handlers of the scope.
      let mut reg = self.plugin.reg.borrow_mut();
      self.plugin.host.clear_db_ext_scope(org_id, db_id, &mut reg);
    }
    self
      .catalog
      .txid_alloc_map
      .borrow_mut()
      .evict_db(org_id, db_id);
    self.catalog.stats_cache.evict_db(org_id, db_id);
    self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
    self.catalog.sysview_snap_cache.evict_db(org_id, db_id);
    self.inval.idle_db.borrow_mut().remove(org_id, db_id);
    self
      .catalog
      .auto_id
      .0
      .invalidate_db(org_id.get(), db_id.get());
    let _ = self.catalog.sys_id.invalidate_db(org_id.get(), db_id.get());
    let next_plugin_gen = {
      let mut state = self.inval.db_state.borrow_mut();
      let prev_existed = state.contains_key(&(org_id, db_id));
      let entry = state.entry((org_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      // Keep the initial generation at 0 on a cold database; bump
      // `evicted_inv_gen` whenever a resident or prior scope is dropped/evicted.
      if !keep_exist || prev_existed {
        entry.evicted_inv_gen = Some(entry.inv_gen);
      }
      entry.dropped_ts = if drop_ts == Tso::ZERO {
        Tso::ZERO
      } else {
        entry.dropped_ts.max(drop_ts)
      };
      if !keep_exist {
        entry.exist_ts = Tso::ZERO;
      }
      entry.loaded = false;
      entry.needs_full = false;
      entry.pending_table.clear();
      entry.pending_schema.clear();
      entry.applied_inv_gen = None;
      entry.evicted_inv_gen.unwrap_or(0)
    };
    self.plugin.host.set_db_gen(org_id, db_id, next_plugin_gen);
    self.trim_db_tombstone();
    self.maybe_release_org_interest(org_id);
  }

  /// Whether a known `DatabaseDropped` tombstone at or after `read_ts` fences this scope.
  pub(crate) fn is_db_dropped_at_or_after(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    read_ts: Tso,
  ) -> bool {
    self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .is_some_and(|state| state.dropped_ts != Tso::ZERO && read_ts <= state.dropped_ts)
  }

  /// Number of inactive drop tombstones retained for causal fencing.
  pub fn db_tombstone_cnt(&self) -> usize {
    self
      .inval
      .db_state
      .borrow()
      .values()
      .filter(|state| !state.loaded && state.exist_ts == Tso::ZERO && state.dropped_ts > Tso::ZERO)
      .count()
  }

  /// Bounds inactive drop tombstones so a long-lived core cannot grow forever.
  ///
  /// Recent tombstones keep the causal fence for a delayed `DatabaseDropped`;
  /// only the oldest inactive entries are dropped once the map exceeds its cap.
  /// A database that was recreated after a drop keeps a non-zero `exist_ts`
  /// and is a live generation, not a pure tombstone, so a stale `loaded` flag
  /// alone must never make it trim-eligible.
  fn trim_db_tombstone(&self) {
    let mut state = self.inval.db_state.borrow_mut();
    if state.len() <= DB_TOMBSTONE_CAP {
      return;
    }
    let mut tomb_li: Vec<DbTomb> = state
      .iter()
      .filter(|(_, item)| !item.loaded && item.exist_ts == Tso::ZERO && item.dropped_ts > Tso::ZERO)
      .map(|(key, item)| (*key, item.dropped_ts))
      .collect();
    if tomb_li.is_empty() {
      return;
    }
    tomb_li.sort_by_key(|(_, ts)| *ts);
    let drop_cnt = state.len().saturating_sub(DB_TOMBSTONE_CAP);
    for (key, _) in tomb_li.into_iter().take(drop_cnt) {
      state.remove(&key);
      self.plugin.host.clear_db_gen(key.0, key.1);
    }
  }
}
