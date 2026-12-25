//! On-demand database loading and snapshot publication.

use super::*;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Loads one database on demand, returning whether it was cold.
  ///
  /// The caller must own no `dir` borrow across the await. The resident view is
  /// replaced only after the full snapshot has been read, so concurrent tasks of
  /// this core never observe an empty directory mid-load.
  pub async fn ensure_db_loaded(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let cold = !self.db_loaded(org_id, db_id);
    let _interest = if cold {
      Some(self.begin_org_load(org_id).await?)
    } else {
      None
    };
    self.refresh_pending_org_acl(org_id, budget).await?;
    if self.db_loaded(org_id, db_id) {
      return Ok(false);
    }
    if let Some(plan) = self.begin_incremental_refresh(org_id, db_id) {
      let outcome = match self
        .apply_incremental_refresh(org_id, db_id, plan, budget)
        .await
      {
        Ok(outcome) => outcome,
        Err(err) => {
          self.mark_db_stale(org_id, db_id, 0, None);
          return Err(err);
        }
      };
      match outcome {
        IncrementalOutcome::Applied => return Ok(true),
        IncrementalOutcome::NeedsFull => {
          self.mark_db_stale(org_id, db_id, 0, None);
        }
      }
    }
    let start_inv_gen = self.begin_db_load(org_id, db_id);
    let (loaded, read_ts) =
      match catalog_store::load_database(&self.catalog.kv, org_id, db_id, budget).await {
        Ok(value) => value,
        Err(err) => {
          self.mark_db_stale(org_id, db_id, 0, None);
          return Err(err);
        }
      };
    // Hand the core to concurrent tasks before publishing: an invalidation
    // delivered while this snapshot was in flight must be observed by the
    // generation fence instead of being overwritten by the stale read.
    hio::yield_now().await;
    let Some(loaded) = loaded else {
      self.finish_missing_db(org_id, db_id, start_inv_gen, read_ts);
      return Ok(false);
    };
    let has_hnsw = !loaded.hnsw_li.is_empty();
    self.apply_loaded_db(org_id, db_id, loaded, start_inv_gen)?;
    if let Err(err) = sweep_stale_temp_tables(self, org_id, db_id, budget).await {
      log::warn!("temporary table sweep failed: {}", err.message);
    }
    if has_hnsw && let Err(err) = replay_hnsw_intent_li(self, org_id, db_id, budget).await {
      // The scope is usable without a replayed batch, and the surviving intent
      // rows make the next cold load retry instead of losing the mutation.
      log::warn!("hnsw intent replay failed: {}", err.message);
    }
    Ok(true)
  }

  /// Refreshes one database snapshot without re-entering `replay_hnsw_intent_li`.
  ///
  /// Called by HNSW intent recovery when the authoritative catalog still owns
  /// an index that this core's local directory has not yet observed.
  pub(crate) async fn refresh_db_snapshot_without_hnsw_replay(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let _interest = self.begin_org_load(org_id).await?;
    let start_inv_gen = self.begin_db_load(org_id, db_id);
    let (loaded, read_ts) =
      match catalog_store::load_database(&self.catalog.kv, org_id, db_id, budget).await {
        Ok(value) => value,
        Err(err) => {
          self.mark_db_stale(org_id, db_id, 0, None);
          return Err(err);
        }
      };
    let Some(loaded) = loaded else {
      self.finish_missing_db(org_id, db_id, start_inv_gen, read_ts);
      return Ok(false);
    };
    self.apply_loaded_db(org_id, db_id, loaded, start_inv_gen)?;
    Ok(true)
  }

  /// Evicts a scope whose storage read found no database row.
  ///
  /// A drop that happened across the read already evicted the scope and
  /// advanced its generation. Evicting again would destroy a database that a
  /// newer generation recreated, so the eviction only runs when the captured
  /// generation is still current and no newer existence TSO was recorded.
  pub(super) fn finish_missing_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    start_inv_gen: u64,
    missing_ts: Tso,
  ) {
    let should_evict = self
      .inval
      .db_state
      .borrow()
      .get(&(org_id, db_id))
      .is_some_and(|state| {
        state.inv_gen == start_inv_gen && (missing_ts == Tso::ZERO || state.exist_ts < missing_ts)
      });
    if should_evict {
      self.evict_db_scope_at(org_id, db_id, missing_ts);
    }
  }

  /// Populates the org database name index used by `pg_database`.
  ///
  /// Only the named org is scanned, never the whole cluster. Returns
  /// `true` when the list was fetched from catalog storage.
  pub async fn ensure_org_dbs_loaded(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<bool> {
    if self.catalog.dir.borrow().org_dbs_loaded(org_id) {
      return Ok(false);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let observed_pg = self.inval.org_cache.borrow().observe_pg(org_id, 0);
    let db_li = self.catalog.kv.list_database_li(org_id, budget).await?;
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.apply_org_dbs(org_id, db_li);
      if !self.inval.org_cache.borrow().is_pg_db_fresh(observed_pg) {
        dir.clear_org_dbs_loaded(org_id);
      }
    }
    self.catalog.sysview_snap_cache.evict_org(org_id);
    Ok(true)
  }

  /// Atomically replaces the resident view of one database with `loaded`.
  ///
  /// The snapshot is fully read before this runs and no await separates the
  /// swaps below, so a concurrent task never observes a partially applied
  /// database. `start_inv_gen` is the generation captured before the storage
  /// read; an invalidation that arrived meanwhile keeps the scope stale.
  pub(super) fn apply_loaded_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    loaded: LoadedDb,
    start_inv_gen: u64,
  ) -> Result<()> {
    {
      let state = self.inval.db_state.borrow();
      let Some(entry) = state.get(&(org_id, db_id)) else {
        // A drop evicted the scope while the snapshot was in flight.
        return Ok(());
      };
      if entry
        .applied_inv_gen
        .is_some_and(|applied| start_inv_gen < applied)
      {
        // A newer generation already published its own snapshot first.
        return Ok(());
      }
      if entry.applied_inv_gen == Some(start_inv_gen) && loaded.read_ts <= entry.exist_ts {
        // Another load of the same generation published a snapshot at least as
        // new as this one; this older concurrent result must not roll it back.
        return Ok(());
      }
      if entry
        .evicted_inv_gen
        .is_some_and(|evicted| start_inv_gen < evicted)
        && (entry.dropped_ts == Tso::ZERO || loaded.read_ts <= entry.dropped_ts)
      {
        // A drop at or after this snapshot's read TSO evicted the scope; block resurrection.
        return Ok(());
      }
    }
    let (old_table_id_li, old_tier2_id_li) = {
      let dir = self.catalog.dir.borrow();
      let table_li: Vec<u64> = dir
        .table_id_li(org_id, db_id)
        .into_iter()
        .map(|table_id| table_id.get())
        .collect();
      let mut rel_li = table_li.clone();
      rel_li.extend(
        dir
          .view_li(org_id, db_id)
          .map(|view| view_trigger_rel_id(org_id, db_id, view.meta.view_id)),
      );
      (table_li, rel_li)
    };
    let changed_seq_li = self.changed_sequence_li(org_id, db_id, &loaded);
    // Resolve the affected sequence keys against the outgoing resident view:
    // a removed or rebound sequence is no longer resolvable after the swap.
    let seq_invalidation_li = self.sequence_invalidation_li(org_id, db_id, &changed_seq_li);
    let prepared_tier2 = match Tier2State::<B>::prepare_db_tier2(org_id, &loaded, |snapshot| {
      restore_hnsw_index(self.kv_backend(), snapshot)
    }) {
      Ok(prepared) => prepared,
      Err(err) => {
        self.mark_db_stale(org_id, db_id, 0, None);
        return Err(Error::Config(Box::new(format!(
          "failed to restore database tier-2 state: {err}"
        ))));
      }
    };
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.apply_db_loaded(org_id, db_id, &loaded);
    }
    self.reconcile_loaded_subscriptions(org_id, db_id);
    {
      // Old table stores may hold a descriptor superseded by this snapshot.
      let mut store = self.catalog.table_store.borrow_mut();
      for table_id in &old_table_id_li {
        store.remove(&TableId::new(*table_id));
      }
    }
    // Sequence invalidation runs immediately after the directory swap and
    // before plugin restoration: a failed plugin restore must only leave the
    // plugin scope stale, never keep an old AutoId window or local cursor.
    self.invalidate_sequence_li(org_id, db_id, &seq_invalidation_li);
    self
      .catalog
      .acl
      .borrow_mut()
      .apply_db_loaded(org_id, db_id, &loaded.acl);
    {
      let dir = self.catalog.dir.borrow();
      self.tier2.restore_db_state(
        (org_id, db_id),
        &old_tier2_id_li,
        &loaded,
        prepared_tier2,
        RestoreHooks {
          resolve_schema: |schema_id| {
            dir
              .schema_by_id(org_id, db_id, schema_id)
              .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
          },
        },
      );
    }
    {
      let mut reg = self.plugin.reg.borrow_mut();
      if let Err(err) = self.plugin.host.restore_db_ext_li(
        org_id,
        db_id,
        &loaded.extension_li,
        &loaded.c_func_li,
        &mut reg,
      ) {
        drop(reg);
        // The restore cleared the scope, so the next entry point must read a
        // fresh snapshot instead of trusting the partially applied one.
        self.mark_db_stale(org_id, db_id, 0, None);
        return Err(Error::Session(Box::new(err.message.to_string())));
      }
    }
    self.advance_db_epoch(org_id, db_id, loaded.catalog_epoch);
    self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
    self.catalog.sysview_snap_cache.evict_db(org_id, db_id);
    self.invalidate_db_plan_cache(org_id, db_id);
    let mut state = self.inval.db_state.borrow_mut();
    let entry = state.entry((org_id, db_id)).or_default();
    entry.applied_inv_gen = Some(start_inv_gen);
    entry.exist_ts = entry.exist_ts.max(loaded.read_ts);
    if loaded.read_ts > entry.dropped_ts {
      // This snapshot was read after the known drop, so it is a live
      // generation again; it must not stay a trim-eligible tombstone.
      entry.dropped_ts = Tso::ZERO;
    }
    entry.loaded = entry.inv_gen == start_inv_gen;
    if entry.loaded {
      entry.needs_full = false;
      entry.pending_table.clear();
      entry.pending_schema.clear();
    }
    Ok(())
  }

  /// Sequences of the resident scope that were removed or whose spec changed.
  ///
  /// The comparison uses the resident sequence entries directly, so no
  /// parallel signature cache is needed to survive a stale invalidation.
  pub(super) fn changed_sequence_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    loaded: &LoadedDb,
  ) -> Vec<(SchemaId, LocalHipStr<'static>)> {
    let dir = self.catalog.dir.borrow();
    if dir.sequence_li(org_id, db_id).next().is_none() {
      return Vec::new();
    }
    // Key the fresh specs by schema and name: a rename or a cross-schema move
    // is a miss here even though every numeric field kept its old value.
    let mut next_map: HashMap<(SchemaId, &str), SequenceSpecSig> = HashMap::default();
    for entry in &loaded.sequence_li {
      next_map.insert(
        (entry.meta.schema_id, entry.meta.name.as_str()),
        SequenceSpecSig::from_entry(entry),
      );
    }
    dir
      .sequence_li(org_id, db_id)
      .filter(|entry| {
        next_map
          .get(&(entry.meta.schema_id, entry.meta.name.as_str()))
          .is_none_or(|next| *next != SequenceSpecSig::from_entry(entry))
      })
      .map(|entry| (entry.meta.schema_id, entry.meta.name.clone()))
      .collect()
  }

  /// Resolves the allocation key of every changed or removed sequence.
  ///
  /// The outgoing resident view is still in place, so a serial sequence still
  /// resolves through its owning table and a removed sequence still exposes its
  /// `pg_oid`. A sequence whose owning table already vanished falls back to its
  /// independent `(0, pg_oid)` key and logs the mismatch instead of silently
  /// skipping the invalidation.
  pub(super) fn sequence_invalidation_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    changed_seq_li: &[(SchemaId, LocalHipStr<'static>)],
  ) -> Vec<SequenceInvalidation> {
    if changed_seq_li.is_empty() {
      return Vec::new();
    }
    let dir = self.catalog.dir.borrow();
    let mut out = Vec::with_capacity(changed_seq_li.len());
    for (schema_id, name) in changed_seq_li {
      let Some(entry) = dir.sequence_in(org_id, db_id, *schema_id, name.as_str()) else {
        continue;
      };
      let pg_oid = entry.meta.pg_oid.get();
      let mut table_key = None;
      let key = if entry.binds_column_auto_id
        && let Some((table_id, col_id)) = entry.owned_by
      {
        table_key = Some(table_id.get());
        AutoIdKey::column(org_id.get(), db_id.get(), table_id.get(), col_id.get())
      } else {
        AutoIdKey::column(org_id.get(), db_id.get(), 0, pg_oid)
      };
      out.push(SequenceInvalidation {
        schema_id: *schema_id,
        name: name.clone(),
        key,
        table_key,
      });
    }
    out
  }

  /// Drops the durable-cursor caches of the sequences a reload changed.
  ///
  /// Only the changed sequence windows and their owning tables are evicted;
  /// every unchanged sequence keeps both its `AutoIdCache` window and its local
  /// last value, so a single remote `ALTER SEQUENCE` never shakes the whole
  /// database.
  pub(super) fn invalidate_sequence_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    item_li: &[SequenceInvalidation],
  ) {
    if item_li.is_empty() {
      return;
    }
    let mut sequence = self.catalog.sequence.borrow_mut();
    for item in item_li {
      self.catalog.auto_id.0.invalidate(item.key);
      if let Some(table_key) = item.table_key {
        self
          .catalog
          .auto_id
          .0
          .invalidate_table(org_id.get(), db_id.get(), table_key);
      }
      sequence.invalidate_seq(org_id, db_id, item.schema_id, item.name.as_str());
    }
  }
}
