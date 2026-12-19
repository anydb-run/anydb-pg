//! Incremental catalog refresh batches for resident scopes.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Drains the pending incremental refresh work of one database.
  pub(super) fn begin_incremental_refresh(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Option<IncrementalPlan> {
    if !self.catalog.dir.borrow().database_resident(org_id, db_id) {
      return None;
    }
    let mut state = self.inval.db_state.borrow_mut();
    let entry = state.get_mut(&(org_id, db_id))?;
    if entry.needs_full || entry.applied_inv_gen.is_none() {
      return None;
    }
    if entry.pending_table.is_empty() && entry.pending_schema.is_empty() && !entry.pending_database
    {
      return None;
    }
    let tables = entry
      .pending_table
      .drain()
      .map(|((schema_id, table_id), _)| (schema_id, table_id))
      .collect();
    let schemas = entry.pending_schema.drain().collect();
    Some(IncrementalPlan {
      start_inv_gen: entry.inv_gen,
      tables,
      schemas,
      database: take(&mut entry.pending_database),
    })
  }

  /// Refreshes org-level database ACLs and startup role defaults when the
  /// reserved `(org_id, 0, 0)` namespace changed.
  pub(super) async fn refresh_pending_org_acl(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let org_key = (org_id, DatabaseId::new(0));
    let pending = {
      let state = self.inval.db_state.borrow();
      state
        .get(&org_key)
        .is_some_and(|entry| !entry.needs_full && entry.pending_schema.contains(&SchemaId::new(0)))
    };
    if !pending {
      return Ok(());
    }
    let start_inv_gen = self.db_inv_gen(org_id, DatabaseId::new(0));
    let read_ts = Tso::new(self.catalog.kv.backend().tso().await?);
    let (role_default_li, db_acl_li) =
      catalog_store::load_org_acl_li_at(&self.catalog.kv, org_id, read_ts, budget).await?;
    let mut loaded = LoadedAclState::default();
    for entry in role_default_li {
      loaded.role_default_li.push((org_id, entry));
    }
    for entry in db_acl_li {
      loaded
        .obj_acl_li
        .push((org_id, DatabaseId::new(entry.obj_id), entry));
    }
    self
      .catalog
      .acl
      .borrow_mut()
      .apply_org_acl_loaded(org_id, &loaded);
    let mut state = self.inval.db_state.borrow_mut();
    if let Some(entry) = state.get_mut(&org_key)
      && entry.inv_gen == start_inv_gen
    {
      entry.pending_schema.remove(&SchemaId::new(0));
      if entry.pending_schema.is_empty()
        && entry.pending_table.is_empty()
        && !entry.pending_database
        && !entry.needs_full
      {
        entry.loaded = true;
      }
    }
    Ok(())
  }

  /// Applies one drained incremental refresh batch.
  pub(super) async fn apply_incremental_refresh(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    plan: IncrementalPlan,
    budget: TimeoutBudget,
  ) -> Result<IncrementalOutcome> {
    // Hand the core to concurrent tasks before reading storage. An eviction or
    // newer invalidation that lands here must fence this older batch.
    hio::yield_now().await;
    if !self.incremental_still_current(org_id, db_id, plan.start_inv_gen) {
      return Ok(IncrementalOutcome::Applied);
    }
    let db_meta = if plan.database {
      let (meta_opt, read_ts) = self
        .catalog
        .kv
        .get_database_with_ts(org_id, db_id, budget)
        .await?;
      let Some(meta) = meta_opt else {
        return Ok(IncrementalOutcome::NeedsFull);
      };
      Some((meta, read_ts))
    } else {
      None
    };
    let table_req_li = plan.tables;
    let table_loaded_li = if table_req_li.is_empty() {
      Vec::new()
    } else {
      catalog_store::load_table_point_li(&self.catalog.kv, org_id, db_id, &table_req_li, budget)
        .await?
    };
    let mut schema_loaded_li = Vec::with_capacity(plan.schemas.len());
    for schema_id in &plan.schemas {
      let loaded =
        catalog_store::load_schema_point(&self.catalog.kv, org_id, db_id, *schema_id, budget)
          .await?;
      if !loaded.extension_li.is_empty() || !loaded.c_func_li.is_empty() {
        return Ok(IncrementalOutcome::NeedsFull);
      }
      schema_loaded_li.push((*schema_id, loaded));
    }
    if !self.incremental_still_current(org_id, db_id, plan.start_inv_gen) {
      return Ok(IncrementalOutcome::Applied);
    }
    // Validate and build every refreshed table's Tier-2 state before any part
    // of the batch is published, so a broken descriptor cannot leave a table
    // whose writes silently skip index or partition maintenance.
    let mut prepared_li = Vec::with_capacity(table_loaded_li.len());
    for loaded_opt in &table_loaded_li {
      let prepared = match loaded_opt {
        Some(item) => Some(
          Tier2State::<B>::prepare_table_tier2(
            (org_id, db_id),
            &item.table.meta,
            item.part_entry.as_ref(),
            &item.gin_li,
            &item.hnsw_li,
            |snapshot| restore_hnsw_index(self.kv_backend(), snapshot),
          )
          .map_err(|err| {
            Error::Config(Box::new(format!(
              "failed to restore table \"{}\" tier-2 state: {err}",
              item.table.meta.name.as_str()
            )))
          })?,
        ),
        None => None,
      };
      prepared_li.push(prepared);
    }
    if let Some((meta, read_ts)) = db_meta {
      self.record_db_created(org_id, db_id, read_ts);
      self
        .catalog
        .dir
        .borrow_mut()
        .apply_database_loaded(org_id, meta);
    }
    for (schema_id, loaded) in &schema_loaded_li {
      self.apply_loaded_schema(org_id, db_id, *schema_id, loaded)?;
    }
    for (((schema_id, table_id), loaded_opt), prepared_opt) in table_req_li
      .into_iter()
      .zip(table_loaded_li)
      .zip(prepared_li)
    {
      let loaded = match (loaded_opt, prepared_opt) {
        (Some(item), Some(prepared)) => Some((item, prepared)),
        (None, None) => None,
        _ => {
          return Err(Error::Config(Box::new(String::from(
            "table tier-2 preparation mismatch",
          ))));
        }
      };
      self.apply_loaded_table(org_id, db_id, schema_id, table_id, loaded)?;
    }
    self.catalog.dir.borrow_mut().record_incremental_batch();
    let mut state = self.inval.db_state.borrow_mut();
    if let Some(entry) = state.get_mut(&(org_id, db_id)) {
      entry.applied_inv_gen = Some(plan.start_inv_gen);
      entry.loaded = entry.inv_gen == plan.start_inv_gen;
    }
    Ok(IncrementalOutcome::Applied)
  }

  /// Whether an incremental batch captured at `start_inv_gen` may still publish.
  pub(super) fn incremental_still_current(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    start_inv_gen: u64,
  ) -> bool {
    let state = self.inval.db_state.borrow();
    let Some(entry) = state.get(&(org_id, db_id)) else {
      return false;
    };
    !entry
      .applied_inv_gen
      .is_some_and(|applied| start_inv_gen < applied)
      && !entry
        .evicted_inv_gen
        .is_some_and(|evicted| start_inv_gen < evicted)
  }

  /// Applies one schema-scoped incremental load.
  pub(super) fn apply_loaded_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    loaded: &LoadedSchema,
  ) -> Result<()> {
    // Views, policies, triggers and routines can change visibility without
    // advancing any table version, so every bound plan must be rebound.
    self.clear_plan_cache();
    if db_id.get() != 0 && schema_id.get() == 0 {
      self
        .catalog
        .acl
        .borrow_mut()
        .apply_db_acl_schema_loaded(org_id, db_id, &loaded.acl);
      self
        .catalog
        .dir
        .borrow_mut()
        .apply_schema_loaded(org_id, db_id, schema_id, loaded);
      return Ok(());
    }
    let schema_name = loaded
      .schema
      .as_ref()
      .map(|schema| schema.name.to_string())
      .or_else(|| {
        self
          .catalog
          .dir
          .borrow()
          .schema_by_id(org_id, db_id, schema_id)
          .map(|schema| schema.name.to_string())
      })
      .unwrap_or_else(|| String::from("public"));
    let changed_seq_li = self.changed_schema_sequence_li(org_id, db_id, schema_id, loaded);
    let seq_inv_li = self.sequence_invalidation_li(org_id, db_id, &changed_seq_li);
    let old_tier2 = {
      let dir = self.catalog.dir.borrow();
      let view_li: Vec<u64> = dir
        .view_li(org_id, db_id)
        .filter(|view| view.meta.schema_id == schema_id)
        .map(|view| view_trigger_rel_id(org_id, db_id, view.meta.view_id))
        .collect();
      let policy_table_li: Vec<u64> = dir
        .table_li(org_id, db_id)
        .filter(|(_, table)| table.meta.schema_id == schema_id && !table.policy_li.is_empty())
        .map(|(_, table)| table.meta.table_id.get())
        .collect();
      let view_rel_li: Vec<(u64, SchemaId)> = dir
        .view_li(org_id, db_id)
        .map(|view| {
          (
            view_trigger_rel_id(org_id, db_id, view.meta.view_id),
            view.meta.schema_id,
          )
        })
        .collect();
      let trigger_table_li: Vec<u64> = self
        .tier2
        .trigger_map
        .borrow()
        .keys()
        .copied()
        .filter(|rel_id| {
          dir
            .table_by_id(org_id, db_id, TableId::new(*rel_id))
            .is_some_and(|table| table.meta.schema_id == schema_id)
            || view_rel_li
              .iter()
              .any(|(rel, sid)| *rel == *rel_id && *sid == schema_id)
        })
        .collect();
      SchemaTier2Old {
        view_trigger_li: view_li,
        policy_table_li,
        trigger_table_li,
      }
    };
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.apply_schema_loaded(org_id, db_id, schema_id, loaded);
    }
    self.invalidate_sequence_li(org_id, db_id, &seq_inv_li);
    self.apply_schema_tier2(
      org_id,
      db_id,
      schema_id,
      loaded,
      &SchemaTier2Ref {
        schema_name: &schema_name,
        old: old_tier2,
      },
    );
    Ok(())
  }

  /// Applies Tier-2 routine, trigger and policy changes for one loaded schema.
  pub(super) fn apply_schema_tier2(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    loaded: &LoadedSchema,
    ctx: &SchemaTier2Ref<'_>,
  ) {
    self.tier2.drop_schema_routine_li(org_id, db_id, schema_id);
    for (schema_id, object_id, src, owner_role_id) in &loaded.routine_li {
      if let Ok(sig_text) =
        self
          .tier2
          .register_source_sig_in(org_id, db_id, src, ctx.schema_name, true)
      {
        self
          .tier2
          .record_routine_meta(org_id, db_id, &sig_text, *schema_id, *object_id);
        if let Some(owner) = owner_role_id {
          self
            .tier2
            .record_routine_owner(org_id, db_id, &sig_text, *owner);
        }
      }
    }
    let mut affected_trigger_li: Vec<u64> = Vec::new();
    affected_trigger_li.extend_from_slice(&ctx.old.trigger_table_li);
    affected_trigger_li.extend_from_slice(&ctx.old.view_trigger_li);
    for view in &loaded.view_li {
      affected_trigger_li.push(view_trigger_rel_id(org_id, db_id, view.meta.view_id));
    }
    for item in &loaded.trigger_li {
      affected_trigger_li.push(item.table_id);
    }
    {
      let mut map = self.tier2.trigger_map.borrow_mut();
      map.retain(|table_id, _| !affected_trigger_li.contains(table_id));
      let mut by_table: HashMap<u64, Vec<anydb_trigger::TriggerMeta>> = HashMap::default();
      for item in &loaded.trigger_li {
        let mut meta = item.meta.clone();
        if meta.oid == 0 {
          meta.oid = item.object_id;
        }
        let entry = by_table.entry(item.table_id).or_default();
        entry.retain(|prev| prev.name != meta.name);
        entry.push(meta);
      }
      for (table_id, trig_li) in by_table {
        match TriggerSet::new(trig_li) {
          Ok(set) => {
            map.insert(table_id, Rc::new(set));
          }
          Err(err) => {
            log::warn!("failed to restore trigger set for table {table_id}: {err}");
          }
        }
      }
    }
    let mut affected_policy_li: Vec<u64> = ctx.old.policy_table_li.to_vec();
    for view in &loaded.view_li {
      let rel_id = view_trigger_rel_id(org_id, db_id, view.meta.view_id);
      if let Some(table_id) = self
        .catalog
        .dir
        .borrow()
        .table_by_id(org_id, db_id, TableId::new(rel_id))
        .map(|table| table.meta.table_id.get())
      {
        affected_policy_li.push(table_id);
      }
    }
    for item in &loaded.policy_li {
      affected_policy_li.push(item.table_id);
    }
    {
      let mut pol_map = self.tier2.policy_map.borrow_mut();
      let mut pol_id_map = self.tier2.policy_id_map.borrow_mut();
      pol_map.retain(|table_id, _| !affected_policy_li.contains(table_id));
      pol_id_map.retain(|(table_id, _), _| !affected_policy_li.contains(table_id));
      for item in &loaded.policy_li {
        pol_id_map.insert((item.table_id, item.lower_name.clone()), item.object_id);
        let entry = pol_map.entry(item.table_id).or_default();
        entry.retain(|prev| prev.id != item.rls_policy.id);
        entry.push(item.rls_policy.clone());
      }
    }
  }

  /// Applies one point-loaded table descriptor and its Tier-2 state.
  pub(super) fn apply_loaded_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    req_schema_id: SchemaId,
    table_id: TableId,
    loaded: Option<(LoadedTable, PreparedTableTier2<B>)>,
  ) -> Result<()> {
    let old_table = self
      .catalog
      .dir
      .borrow()
      .table_by_id(org_id, db_id, table_id)
      .cloned();
    self.catalog.table_store.borrow_mut().remove(&table_id);
    let table_id_raw = table_id.get();
    let (layout_changed, version_changed) = match &loaded {
      Some((item, _)) => match &old_table {
        Some(old) => (
          old.meta.schema_id != item.table.meta.schema_id
            || old.meta.name != item.table.meta.name,
          old.meta.table_version != item.table.meta.table_version,
        ),
        None => (true, false),
      },
      None => (
        old_table
          .as_ref()
          .is_some_and(|old| old.meta.schema_id == req_schema_id),
        false,
      ),
    };
    match loaded {
      Some((mut item, prepared)) => {
        if let Some(old) = &old_table {
          item.table.policy_li = old.policy_li.clone();
        }
        self.tier2.drop_table_gin(table_id_raw);
        self.tier2.drop_table_hnsw(table_id_raw);
        let _ = self.tier2.drop_partition_scheme(org_id, db_id, table_id);
        self
          .catalog
          .dir
          .borrow_mut()
          .apply_table_loaded(org_id, db_id, item.table.clone());
        self.tier2.apply_prepared_table_tier2(prepared);
      }
      None => {
        let matches_schema = old_table
          .as_ref()
          .is_some_and(|old| old.meta.schema_id == req_schema_id);
        if matches_schema {
          self
            .catalog
            .dir
            .borrow_mut()
            .drop_table_by_id(org_id, db_id, table_id);
          self.tier2.evict_table(org_id, db_id, table_id_raw);
          let _ = self.tier2.drop_partition_scheme(org_id, db_id, table_id);
          self
            .tier2
            .detach_partition_child_parent(org_id, db_id, table_id);
        }
      }
    }
    if layout_changed {
      self.clear_plan_cache();
    } else if version_changed {
      self.prune_plan_cache(org_id, db_id);
    }
    Ok(())
  }

  /// Sequences of one schema that were removed or whose allocation spec changed.
  pub(super) fn changed_schema_sequence_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    loaded: &LoadedSchema,
  ) -> Vec<(SchemaId, LocalHipStr<'static>)> {
    let dir = self.catalog.dir.borrow();
    let old_li: Vec<&SequenceEntry> = dir
      .sequence_li(org_id, db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .collect();
    if old_li.is_empty() {
      return Vec::new();
    }
    let mut next_map: HashMap<(SchemaId, &str), SequenceSpecSig> = HashMap::default();
    for entry in &loaded.sequence_li {
      next_map.insert(
        (entry.meta.schema_id, entry.meta.name.as_str()),
        SequenceSpecSig::from_entry(entry),
      );
    }
    old_li
      .into_iter()
      .filter(|entry| {
        next_map
          .get(&(entry.meta.schema_id, entry.meta.name.as_str()))
          .is_none_or(|next| *next != SequenceSpecSig::from_entry(entry))
      })
      .map(|entry| (entry.meta.schema_id, entry.meta.name.clone()))
      .collect()
  }
}
