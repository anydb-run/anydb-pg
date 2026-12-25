//! Full-text GIN and KV HNSW index registry.

use std::rc::Rc;

use anydb_fts::error::Error as FtsError;
use anydb_spi_kv::KvStore;

use super::{index_lifecycle::is_active_backfill_index, *};

/// Catalog lookups one database restore needs from its caller.
pub(crate) struct RestoreHooks<RS> {
  /// Resolves a schema identifier to its name inside the database.
  pub resolve_schema: RS,
}

/// Validated Tier-2 state of one table ready to be published.
///
/// Every index and partition is built without touching live maps, so a full
/// load or a single-table refresh can reject a broken descriptor before any
/// resident snapshot is replaced.
pub(crate) struct PreparedTableTier2<B: KvStore + Clone + 'static> {
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: u64,
  part: Option<PartitionEntry>,
  gin_li: Vec<(GinKey, GinEntry)>,
  hnsw_li: Vec<(GinKey, HnswEntry<B>)>,
}

/// Builds one GIN registry entry from its validated descriptor.
pub(crate) fn build_gin_entry(spec: GinSpec) -> Result<(GinKey, GinEntry), String> {
  let cfg =
    GinConfig::new(spec.phys_table_id, IndexId::new(spec.index_id)).with_tokenizer(spec.tokenizer);
  let gin = Rc::new(ShardedGin::new(cfg).map_err(|err| err.to_string())?);
  let key = (spec.table_id, spec.index_id);
  let entry = GinEntry {
    gin,
    col_id: spec.col_id,
    phys_table_id: spec.phys_table_id,
    tokenizer: spec.tokenizer,
    expression: spec.expression,
    index_name: spec.index_name,
  };
  Ok((key, entry))
}

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Validates and builds the Tier-2 state of one table without publishing it.
  pub(crate) fn prepare_table_tier2<'a, IG, IH, BH>(
    scope: (OrgId, DatabaseId),
    table: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    gin_iter: IG,
    hnsw_iter: IH,
    build_hnsw: BH,
  ) -> Result<PreparedTableTier2<B>, String>
  where
    IG: IntoIterator<Item = &'a GinEntrySnapshot>,
    IH: IntoIterator<Item = &'a HnswEntrySnapshot>,
    BH: Fn(&HnswEntrySnapshot) -> Result<KvHnswIndex<HnswGraphConn<B>>, String>,
  {
    let (org_id, db_id) = scope;
    let table_id = table.table_id.get();
    let part = match part_entry {
      Some(part) => {
        if part.root_table_id != table_id {
          return Err(format!(
            "partition snapshot root {} does not match table {table_id}",
            part.root_table_id
          ));
        }
        for &col_id in &part.key_col_li {
          if table.column(col_id).is_none_or(|col| col.dropped) {
            return Err(format!(
              "partition snapshot references missing key column {}",
              col_id.get()
            ));
          }
        }
        Some(Self::build_partition_entry(org_id, db_id, part)?)
      }
      None => None,
    };
    let mut gin_li = Vec::new();
    for gin in gin_iter {
      if gin.table_id != table_id {
        return Err(format!(
          "GIN index \"{}\" references table {} instead of {table_id}",
          gin.index_name, gin.table_id
        ));
      }
      let Some(col) = table.column(gin.col_id).filter(|col| !col.dropped) else {
        return Err(format!(
          "GIN index \"{}\" references missing key column {}",
          gin.index_name,
          gin.col_id.get()
        ));
      };
      let expression = col.pg_type != SqlType::TsVector;
      let entry = build_gin_entry(GinSpec {
        table_id,
        index_id: gin.index_id,
        phys_table_id: gin.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name.clone(),
      })
      .map_err(|err| format!("failed to restore GIN index \"{}\": {err}", gin.index_name))?;
      gin_li.push(entry);
    }
    let mut hnsw_li = Vec::new();
    for hnsw in hnsw_iter {
      if hnsw.table_id != table_id {
        return Err(format!(
          "HNSW index \"{}\" references table {} instead of {table_id}",
          hnsw.index_name, hnsw.table_id
        ));
      }
      let Some(col) = table.column(hnsw.col_id).filter(|col| !col.dropped) else {
        return Err(format!(
          "HNSW index \"{}\" references missing key column {}",
          hnsw.index_name,
          hnsw.col_id.get()
        ));
      };
      if col.pg_type != SqlType::Vector {
        return Err(format!(
          "HNSW key column \"{}\" is not a vector column",
          col.name.as_str()
        ));
      }
      let index = build_hnsw(hnsw).map_err(|err| {
        format!(
          "failed to restore HNSW index \"{}\": {err}",
          hnsw.index_name
        )
      })?;
      hnsw_li.push(build_hnsw_entry(
        HnswBuiltReq {
          org_id,
          db_id,
          table_id,
          index_id: hnsw.index_id,
          col_id: hnsw.col_id,
          metric: hnsw.metric,
          index_name: hnsw.index_name.clone(),
          index,
        },
        true,
      ));
    }
    Ok(PreparedTableTier2 {
      org_id,
      db_id,
      table_id,
      part,
      gin_li,
      hnsw_li,
    })
  }

  /// Validates and builds the Tier-2 state of every table in one snapshot.
  pub(crate) fn prepare_db_tier2<BH>(
    org_id: OrgId,
    state: &LoadedDb,
    build_hnsw: BH,
  ) -> Result<Vec<PreparedTableTier2<B>>, String>
  where
    BH: Fn(&HnswEntrySnapshot) -> Result<KvHnswIndex<HnswGraphConn<B>>, String>,
  {
    let table_id_set: HashSet<u64> = state
      .table_li
      .iter()
      .map(|(_, table)| table.meta.table_id.get())
      .collect();
    let mut gin_by_table: HashMap<u64, Vec<&GinEntrySnapshot>> = HashMap::default();
    for gin in &state.gin_li {
      if !table_id_set.contains(&gin.table_id) {
        return Err(format!(
          "GIN index \"{}\" references table {} outside the snapshot",
          gin.index_name, gin.table_id
        ));
      }
      gin_by_table.entry(gin.table_id).or_default().push(gin);
    }
    let mut hnsw_by_table: HashMap<u64, Vec<&HnswEntrySnapshot>> = HashMap::default();
    for hnsw in &state.hnsw_li {
      if !table_id_set.contains(&hnsw.table_id) {
        return Err(format!(
          "HNSW index \"{}\" references table {} outside the snapshot",
          hnsw.index_name, hnsw.table_id
        ));
      }
      hnsw_by_table.entry(hnsw.table_id).or_default().push(hnsw);
    }
    let mut part_by_table: HashMap<u64, &PartEntrySnapshot> = HashMap::default();
    for part in &state.part_li {
      if !table_id_set.contains(&part.root_table_id) {
        return Err(format!(
          "partition snapshot {} references table {} outside the snapshot",
          part.parent, part.root_table_id
        ));
      }
      if part_by_table.insert(part.root_table_id, part).is_some() {
        return Err(format!(
          "duplicate partition snapshot for table {}",
          part.root_table_id
        ));
      }
    }
    let mut out = Vec::with_capacity(state.table_li.len());
    for (_, table) in &state.table_li {
      let table_id = table.meta.table_id.get();
      let gin_li = gin_by_table.remove(&table_id).unwrap_or_default();
      let hnsw_li = hnsw_by_table.remove(&table_id).unwrap_or_default();
      let part = part_by_table.remove(&table_id);
      out.push(Self::prepare_table_tier2(
        (org_id, state.db.db_id),
        &table.meta,
        part,
        gin_li,
        hnsw_li,
        &build_hnsw,
      )?);
    }
    Ok(out)
  }

  /// Publishes one previously validated table state into the live maps.
  pub(crate) fn apply_prepared_table_tier2(&self, prepared: PreparedTableTier2<B>) {
    let PreparedTableTier2 {
      org_id,
      db_id,
      table_id,
      part,
      gin_li,
      hnsw_li,
    } = prepared;
    if let Some(entry) = part {
      self
        .part_map
        .borrow_mut()
        .insert((org_id, db_id, TableId::new(table_id)), entry);
    }
    if !gin_li.is_empty() {
      let mut map = self.gin_map.borrow_mut();
      for (key, entry) in gin_li {
        map.insert(key, entry);
      }
    }
    if !hnsw_li.is_empty() {
      let mut map = self.hnsw_map.borrow_mut();
      for (key, entry) in hnsw_li {
        map.insert(key, entry);
      }
    }
  }

  /// Physical key prefixes of every GIN index registered for one logical table.
  pub(crate) fn gin_prefix_li_for_table(&self, table_id: u64) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let map = self.gin_map.borrow();
    for ((tid, _), entry) in map.iter() {
      if *tid != table_id {
        continue;
      }
      let prefix = entry.gin.key().prefix().to_vec();
      if !out.contains(&prefix) {
        out.push(prefix);
      }
    }
    out
  }

  /// Registers a Sharded GIN index for `(table_id, index_id, col_id)`.
  pub fn register_gin(
    &self,
    table_id: u64,
    index_id: u64,
    phys_table_id: i64,
    col_id: ColId,
    tokenizer: TsConfig,
  ) -> Result<(), String> {
    self.register_gin_named(GinSpec {
      table_id,
      index_id,
      phys_table_id,
      col_id,
      tokenizer,
      expression: true,
      index_name: String::new(),
    })
  }

  /// Registers a named Sharded GIN index from [`GinSpec`].
  pub(crate) fn register_gin_named(&self, spec: GinSpec) -> Result<(), String> {
    let (key, entry) = build_gin_entry(spec)?;
    self.gin_map.borrow_mut().insert(key, entry);
    Ok(())
  }

  /// Publishes previously staged GIN entries after a durable transaction commit.
  pub(crate) fn publish_gin_entries(&self, entries: Vec<(GinKey, GinEntry)>) {
    if entries.is_empty() {
      return;
    }
    let mut map = self.gin_map.borrow_mut();
    for (key, entry) in entries {
      map.insert(key, entry);
    }
  }

  /// Removes any GIN index matching `name` whose table belongs to the caller.
  ///
  /// `belongs_to_db` filters by logical table id so a `DROP INDEX` in one
  /// database can never evict a same-named index owned by another database.
  pub(crate) fn drop_gin_by_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    if name.is_empty() {
      return None;
    }
    let mut removed_table = None;
    let mut map = self.gin_map.borrow_mut();
    map.retain(|(table_id, _), entry| {
      if belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name) {
        removed_table = Some(*table_id);
        false
      } else {
        true
      }
    });
    let mut backfill = self.gin_backfill_map.borrow_mut();
    backfill.retain(|(table_id, _), entry| {
      if belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name) {
        if removed_table.is_none() {
          removed_table = Some(*table_id);
        }
        false
      } else {
        true
      }
    });
    removed_table
  }

  /// Exports every `Public` GIN index snapshot owned by `table_id`.
  pub(crate) fn gin_snapshot_li_for_table(&self, table_id: u64) -> Vec<GinEntrySnapshot> {
    self
      .gin_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), _entry)| *tid == table_id)
      .map(|((tid, index_id), entry)| GinEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.phys_table_id,
        col_id: entry.col_id,
        tokenizer: entry.tokenizer,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Restores the Tier-2 state of exactly one database.
  ///
  /// Only entries owned by `(org_id, db_id)` and by the table ids of that
  /// database are replaced; routines, partitions and indexes of every other
  /// database stay resident.
  pub(crate) fn restore_db_state<RS>(
    &self,
    scope: (OrgId, DatabaseId),
    old_table_id_li: &[u64],
    state: &LoadedDb,
    prepared_li: Vec<PreparedTableTier2<B>>,
    hooks: RestoreHooks<RS>,
  ) where
    RS: Fn(SchemaId) -> String,
  {
    let (org_id, db_id) = scope;
    let mut table_set: HashSet<u64> = old_table_id_li.iter().copied().collect();
    for (_, table) in &state.table_li {
      table_set.insert(table.meta.table_id.get());
    }
    for view in &state.view_li {
      table_set.insert(view_trigger_rel_id(org_id, db_id, view.meta.view_id));
    }
    let live_tables: HashMap<u64, &TableMeta> = state
      .table_li
      .iter()
      .map(|(_, table)| (table.meta.table_id.get(), &table.meta))
      .collect();
    self.evict_table_li_for_reload(&table_set, &live_tables);
    self.evict_db_scope(org_id, db_id);

    for (schema_id, object_id, src, owner_role_id) in &state.routine_li {
      let schema_name = (hooks.resolve_schema)(*schema_id);
      if let Ok(sig_text) = self.register_source_sig_in(org_id, db_id, src, &schema_name, true) {
        self.record_routine_meta(org_id, db_id, &sig_text, *schema_id, *object_id);
        if let Some(owner) = owner_role_id {
          self.record_routine_owner(org_id, db_id, &sig_text, *owner);
        }
      }
    }

    {
      let mut by_table: HashMap<u64, Vec<TriggerMeta>> = HashMap::default();
      for item in &state.trigger_li {
        let mut meta = item.meta.clone();
        if meta.oid == 0 {
          meta.oid = item.object_id;
        }
        let entry = by_table.entry(item.table_id).or_default();
        entry.retain(|prev| prev.name != meta.name);
        entry.push(meta);
      }
      let mut trig_map = self.trigger_map.borrow_mut();
      for (table_id, trig_li) in by_table {
        match TriggerSet::new(trig_li) {
          Ok(set) => {
            trig_map.insert(table_id, Rc::new(set));
          }
          Err(err) => {
            log::warn!("failed to restore trigger set for table {table_id}: {err}");
          }
        }
      }
    }

    {
      let mut pol_map = self.policy_map.borrow_mut();
      let mut pol_id_map = self.policy_id_map.borrow_mut();
      for item in &state.policy_li {
        pol_id_map.insert((item.table_id, item.lower_name.clone()), item.object_id);
        let entry = pol_map.entry(item.table_id).or_default();
        entry.retain(|prev| prev.id != item.rls_policy.id);
        entry.push(item.rls_policy.clone());
      }
    }

    for prepared in prepared_li {
      self.apply_prepared_table_tier2(prepared);
    }
  }

  /// Drops every routine, signature and partition of one database.
  pub(crate) fn evict_db_scope(&self, org_id: OrgId, db_id: DatabaseId) {
    self.func_map.borrow_mut().evict_db(org_id, db_id);
    self
      .part_map
      .borrow_mut()
      .retain(|(org, db, _), _| !(*org == org_id && *db == db_id));
    self.bump_part_epoch();
  }

  /// Drops every table-scoped entry of the listed identifiers.
  fn evict_table_li(&self, table_id_li: &HashSet<u64>) {
    self
      .trigger_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .policy_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .policy_id_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .gin_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .gin_backfill_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .hnsw_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
  }

  /// Replaces resident table-scoped entries during a database snapshot reload
  /// without dropping live write-only online index backfill handles.
  fn evict_table_li_for_reload(
    &self,
    table_id_li: &HashSet<u64>,
    live_tables: &HashMap<u64, &TableMeta>,
  ) {
    self
      .trigger_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .policy_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .policy_id_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .gin_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .gin_backfill_map
      .borrow_mut()
      .retain(|(table_id, iid), _| {
        !table_id_li.contains(table_id)
          || live_tables
            .get(table_id)
            .is_some_and(|meta| is_active_backfill_index(meta, *iid))
      });
    self.hnsw_map.borrow_mut().retain(|(table_id, iid), entry| {
      !table_id_li.contains(table_id)
        || (!entry.public
          && live_tables
            .get(table_id)
            .is_some_and(|meta| is_active_backfill_index(meta, *iid)))
    });
  }

  /// Drops every Tier-2 entry owned by one table.
  pub(crate) fn evict_table(&self, org_id: OrgId, db_id: DatabaseId, table_id: u64) {
    let mut set = HashSet::default();
    set.insert(table_id);
    self.evict_table_li(&set);
    let _ = self.invalidate_partition_table(org_id, db_id, table_id);
  }

  /// Drops every GIN index owned by `table_id`.
  pub fn drop_table_gin(&self, table_id: u64) {
    self.gin_map.borrow_mut().retain(|(t, _), _| *t != table_id);
    self
      .gin_backfill_map
      .borrow_mut()
      .retain(|(t, _), _| *t != table_id);
  }

  /// Whether `table_id` owns any registered GIN index (including write-only backfill).
  pub fn has_gin(&self, table_id: u64) -> bool {
    self.gin_map.borrow().keys().any(|(t, _)| *t == table_id)
      || self
        .gin_backfill_map
        .borrow()
        .keys()
        .any(|(t, _)| *t == table_id)
  }

  /// Unique indexed columns of every GIN index on `table_id`.
  pub(crate) fn gin_col_id_li(&self, table_id: u64) -> Vec<ColId> {
    let map = self.gin_map.borrow();
    let backfill = self.gin_backfill_map.borrow();
    let mut col_li = Vec::new();
    for ((t, _), entry) in map.iter().chain(backfill.iter()) {
      if *t == table_id && !col_li.contains(&entry.col_id) {
        col_li.push(entry.col_id);
      }
    }
    col_li
  }

  /// Advances the applied watermark after a GIN-carrying commit.
  ///
  /// The index rows share the commit timestamp of their base rows, so a
  /// snapshot at or after this watermark observes a complete index.
  #[inline]
  pub(crate) fn gin_note_applied(&self, commit_ts: u64) {
    if commit_ts > self.gin_applied_ts.get() {
      self.gin_applied_ts.set(commit_ts);
    }
  }

  /// Whether a snapshot at `txn_start_ts` can trust the GIN index exactly.
  ///
  /// The index stores only the newest applied version of each document, so a
  /// snapshot older than the applied watermark cannot elide residuals even
  /// though its base rows and index rows committed atomically.
  #[inline]
  pub fn gin_snapshot_ready(&self, txn_start_ts: u64) -> bool {
    txn_start_ts >= self.gin_applied_ts.get()
  }

  /// Builds the upsert operation of one captured row.
  pub(crate) fn gin_op_upsert(
    &self,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) -> Option<GinOp> {
    let col_li = self.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return None;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    (!text_li.is_empty()).then(|| GinOp::Upsert {
      table_id,
      handle: handle.clone(),
      text_li,
    })
  }

  /// Builds the delete operation of one handle.
  pub(crate) fn gin_op_delete(&self, table_id: u64, handle: &Handle) -> Option<GinOp> {
    self.has_gin(table_id).then(|| GinOp::Delete {
      table_id,
      handle: handle.clone(),
    })
  }

  /// Applies transaction-local GIN mutations in statement order.
  pub(crate) async fn gin_apply_op_li(
    &self,
    store: &mut impl GinStore,
    alloc: &impl GinDocAlloc,
    ctx: GinWriteCtx,
    op_li: Vec<GinOp>,
  ) -> Result<(), FtsError> {
    self
      .gin_apply_op_li_with_staged(store, alloc, ctx, op_li, &[])
      .await
  }

  /// Applies transaction-local GIN mutations over committed and staged entries.
  pub(crate) async fn gin_apply_op_li_with_staged(
    &self,
    store: &mut impl GinStore,
    alloc: &impl GinDocAlloc,
    ctx: GinWriteCtx,
    op_li: Vec<GinOp>,
    staged: &[(GinKey, GinEntry)],
  ) -> Result<(), FtsError> {
    let write = GinWriteKey::new(
      GinDocKey::new(ctx.org_id, ctx.db_id),
      ctx.tso_ms,
      ctx.budget,
    );
    for op in op_li {
      match op {
        GinOp::Upsert {
          table_id,
          handle,
          text_li,
        } => {
          // Clone the cheap index handles before awaiting so no `RefCell`
          // borrow is held across a store round trip.
          let entry_li: Vec<GinTextEntry> = {
            let map = self.gin_map.borrow();
            let backfill = self.gin_backfill_map.borrow();
            map
              .iter()
              .chain(backfill.iter())
              .chain(staged.iter().map(|(k, e)| (k, e)))
              .filter(|((table, _), _)| *table == table_id)
              .filter_map(|(_, entry)| {
                let (_, text) = text_li.iter().find(|(cid, _)| *cid == entry.col_id)?;
                Some(GinTextEntry {
                  gin: Rc::clone(&entry.gin),
                  tokenizer: entry.tokenizer,
                  expression: entry.expression,
                  text: text.clone(),
                })
              })
              .collect()
          };
          for entry in entry_li {
            // Expression indexes always tokenize raw text: a leading quote is
            // part of the document, not a serialized vector marker.
            let vector = if entry.expression {
              TsVector::from_text(&entry.text, entry.tokenizer)
            } else {
              parse_or_tokenize_vector(&entry.text, entry.tokenizer)
            };
            entry
              .gin
              .insert(store, alloc, write, &handle, &vector)
              .await?;
          }
        }
        GinOp::Delete { table_id, handle } => {
          let gin_li: Vec<Rc<ShardedGin>> = {
            let map = self.gin_map.borrow();
            let backfill = self.gin_backfill_map.borrow();
            map
              .iter()
              .chain(backfill.iter())
              .chain(staged.iter().map(|(k, e)| (k, e)))
              .filter(|((table, _), _)| *table == table_id)
              .map(|(_, entry)| Rc::clone(&entry.gin))
              .collect()
          };
          for gin in gin_li {
            gin
              .delete_at(store, &handle, ctx.tso_ms, ctx.budget)
              .await?;
          }
        }
      }
    }
    Ok(())
  }

  /// Searches the GIN index attached to `(table_id, col_id)`.
  pub async fn gin_search(
    &self,
    store: &mut impl GinStore,
    table_id: u64,
    col_id: ColId,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<Handle>>, FtsError> {
    self
      .gin_search_cfg(
        store,
        GinSearchReq {
          table_id,
          col_id,
          cfg: None,
          query,
          budget,
        },
      )
      .await
  }

  /// Searches the GIN index attached to `(table_id, col_id)` matching optional `req_cfg`.
  pub async fn gin_search_cfg(
    &self,
    store: &mut impl GinStore,
    req: GinSearchReq<'_>,
  ) -> Result<Option<Vec<Handle>>, FtsError> {
    let GinSearchReq {
      table_id,
      col_id,
      cfg: req_cfg,
      query,
      budget,
    } = req;
    let gin = {
      let map = self.gin_map.borrow();
      map
        .iter()
        .find(|((table, _), entry)| {
          *table == table_id
            && entry.col_id == col_id
            && req_cfg.is_none_or(|cfg| entry.gin.config().covers_vector_cfg(cfg))
        })
        .map(|(_, entry)| Rc::clone(&entry.gin))
    };
    let Some(gin) = gin else {
      return Ok(None);
    };
    Ok(Some(gin.search_handle_li(store, query, budget).await?))
  }
}
