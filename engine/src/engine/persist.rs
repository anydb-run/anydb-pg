//! Catalog persistence for tables and their extensions.

use anydb_catalog::TableKey;

use super::*;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Evicts one table from the catalog cache and the per-core store cache.
  ///
  /// DDL that persists a descriptor through the online executor must drop the
  /// pre-DDL snapshot so the next access reloads the new version.
  pub(crate) fn evict_table_store(&self, meta: &TableMeta) {
    self.catalog.kv.cache().remove(TableKey::new(
      meta.org_id,
      meta.db_id,
      meta.schema_id,
      meta.table_id,
    ));
    self.catalog.table_store.borrow_mut().remove(&meta.table_id);
  }

  /// Persists the current in-memory table descriptor plus its identity, FK, partition, and GIN state.
  pub(crate) async fn persist_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .catalog
      .dir
      .borrow()
      .table_in(org_id, db_id, schema_id, name)
      .cloned()
    else {
      return Ok(());
    };
    let table_id = embed.meta.table_id.get();
    let part_entry = self.tier2.part_snapshot_for_table(org_id, db_id, table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry.as_ref(),
    );
    self
      .persist_table_ext_with_gc(&embed.meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Persists one table descriptor with an explicit partition snapshot.
  ///
  /// Callers use this to stage a partition detachment in storage before the
  /// in-memory partition scheme is mutated.
  pub(crate) async fn persist_table_with_part(
    &self,
    table: TableRef<'_>,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .catalog
      .dir
      .borrow()
      .table_in(table.org_id, table.db_id, table.schema_id, table.name)
      .cloned()
    else {
      return Ok(());
    };
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry,
    );
    self
      .persist_table_ext_with_gc(&embed.meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Persists an explicit table metadata value with a partition snapshot and
  /// the table's current identity, foreign-key, and GIN extension state.
  pub(crate) async fn persist_table_meta_with_part(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    meta: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .catalog
      .dir
      .borrow()
      .table_by_id(org_id, db_id, meta.table_id)
      .cloned()
    else {
      return Ok(());
    };
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Commits a partition descriptor transition with strict expected-version CAS,
  /// schema version fence publication, and any open GC tasks in one transaction.
  pub(crate) async fn persist_table_meta_with_part_and_gc_cas(
    &self,
    meta: &TableMeta,
    expected_table_version: u64,
    part_entry: Option<&PartEntrySnapshot>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .catalog
      .dir
      .borrow()
      .table_by_id(meta.org_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, Some(expected_table_version), task_li, budget)
      .await
  }

  /// Commits one descriptor plus its open tasks, then finalises the tasks.
  async fn persist_table_ext_with_gc(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    expected_table_version: Option<u64>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let outcome = catalog_store::put_table_with_gc(
      &self.catalog.kv,
      &self.store.keyspace,
      catalog_store::PutTableGcReq {
        meta,
        catalog_epoch: self.db_epoch(meta.org_id, meta.db_id).max(1),
        ext_li,
        expected_table_version,
        bump_schema_ver: expected_table_version.is_some(),
        task_li,
      },
      budget,
    )
    .await?;
    // The stored epoch may already be ahead of this core's floor, so the
    // successful rewrite hands the surviving value back before later
    // statements stamp another descriptor.
    self.advance_db_epoch(meta.org_id, meta.db_id, outcome.catalog_epoch);
    // Finalisation is stateless, so a local queue avoids holding the
    // engine's `RefCell` borrow across the storage round trip.
    let queue = GcQueue::new();
    for task in &outcome.task_li {
      if let Err(err) = queue.finalise(&self.kv_backend(), task, budget).await {
        // The range is already unreachable; leaving the task open lets a later
        // scan repair it from the durable row instead of failing the DDL.
        log::warn!(
          "GC task {} stayed open after its DDL committed: {err}",
          task.task_id
        );
      }
    }
    self.catalog.table_store.borrow_mut().remove(&meta.table_id);
    Ok(outcome.commit_ts)
  }

  /// Monotonically marks numeric columns as containing non-finite sentinels
  /// (`NaN`, `±Infinity`), persisting the flag and invalidating local caches.
  ///
  /// Returns `Ok(true)` when at least one column transitioned from finite to
  /// non-finite and the table version was bumped.
  pub(crate) async fn mark_columns_non_finite_numeric(
    &self,
    table: &TableMeta,
    col_id_li: &[ColId],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if col_id_li.is_empty() {
      return Ok(false);
    }
    let Some(mut embed) = self
      .catalog
      .dir
      .borrow()
      .table_by_id(table.org_id, table.db_id, table.table_id)
      .cloned()
    else {
      return Ok(false);
    };
    let mut changed = false;
    for &col_id in col_id_li {
      if let Some(col) = embed.meta.column_li.iter_mut().find(|c| c.col_id == col_id)
        && col.pg_type == SqlType::Numeric
        && !col.has_non_finite_numeric
      {
        col.has_non_finite_numeric = true;
        changed = true;
      }
    }
    if !changed {
      return Ok(false);
    }
    let expected_ver = embed.meta.table_version;
    embed.meta.table_version = expected_ver.saturating_add(1);
    if !embed.meta.temporary {
      let part_entry =
        self
          .tier2
          .part_snapshot_for_table(table.org_id, table.db_id, table.table_id.get());
      let ext_li = catalog_store::encode_table_ext(
        embed.identity_col,
        &embed.fk_li,
        embed.temp_owner,
        part_entry.as_ref(),
      );
      self
        .persist_table_ext_with_gc(&embed.meta, &ext_li, Some(expected_ver), Vec::new(), budget)
        .await?;
    } else {
      self.advance_db_epoch(table.org_id, table.db_id, 0);
    }
    let name = embed.meta.name.to_string();
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_table(table.org_id, table.db_id, name, embed.clone());
    self.evict_table_store(&embed.meta);
    self
      .catalog
      .catalog_snap_cache
      .evict_db(table.org_id, table.db_id);
    self
      .catalog
      .sysview_snap_cache
      .evict_db(table.org_id, table.db_id);
    self.prune_plan_cache(table.org_id, table.db_id);
    Ok(true)
  }

  /// Moves one table across schemas in `SYS_META_OBJ`, `SYS_META_OID`, `SYS_META_POLICY`, and `SYS_META_TRIGGER`.
  pub(crate) async fn move_table_persisted(
    &self,
    src: TableRef<'_>,
    dst_schema: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Option<EmbedTable>> {
    let TableRef {
      org_id,
      db_id,
      schema_id: src_schema,
      name,
    } = src;
    let Some(mut embed) = self
      .catalog
      .dir
      .borrow()
      .table_in(org_id, db_id, src_schema, name)
      .cloned()
    else {
      return Ok(None);
    };
    embed.meta.schema_id = dst_schema;
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    let table_id = embed.meta.table_id.get();
    let part_entry = self.tier2.part_snapshot_for_table(org_id, db_id, table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      embed.temp_owner,
      part_entry.as_ref(),
    );
    let rls_li = self.tier2.policy_li_for_table(table_id);
    let mut meta_move_li = Vec::new();
    for policy_meta in &embed.policy_li {
      if let Some(pid) = self.tier2.policy_id_of(table_id, policy_meta.name.as_str())
        && let Some(rls) = rls_li.iter().find(|r| r.id == pid)
      {
        meta_move_li.push((
          MetaKind::Policy,
          catalog_store::meta_obj(
            catalog_store::MetaKey {
              org_id,
              db_id,
              schema_id: dst_schema,
              object_id: pid,
            },
            policy_meta.name.as_str(),
            u32::try_from(pid).unwrap_or(0),
            catalog_store::encode_policy_payload(policy_meta, rls),
          ),
        ));
      }
    }
    if let Some(set) = self.tier2.trigger_set(table_id) {
      for trig in set.trigger_li() {
        if trig.oid == 0 {
          continue;
        }
        meta_move_li.push((
          MetaKind::Trigger,
          catalog_store::meta_obj(
            catalog_store::MetaKey {
              org_id,
              db_id,
              schema_id: dst_schema,
              object_id: trig.oid,
            },
            trig.name.as_str(),
            u32::try_from(trig.oid).unwrap_or(0),
            catalog_store::encode_trigger_payload(table_id, trig)?,
          ),
        ));
      }
    }
    // Commit the storage move, including dependent object rows, before
    // mutating in-memory `dir` so a failed RPC cannot leave local directory
    // state diverged from TiKV.
    let next_epoch = self
      .catalog
      .kv
      .move_table_bundle(
        (src_schema, self.db_epoch(org_id, db_id)),
        &embed.meta,
        &ext_li,
        &meta_move_li,
        budget,
      )
      .await?;
    // The move may have adopted an epoch a peer advanced, so this core raises
    // its local floor before its next descriptor rewrite.
    self.advance_db_epoch(org_id, db_id, next_epoch);

    let _ = self
      .catalog
      .dir
      .borrow_mut()
      .move_table(org_id, db_id, src_schema, name, dst_schema);
    if let Some(slot) = self
      .catalog
      .dir
      .borrow_mut()
      .table_mut_in(org_id, db_id, dst_schema, name)
    {
      slot.meta.table_version = embed.meta.table_version;
    }
    self
      .catalog
      .table_store
      .borrow_mut()
      .remove(&embed.meta.table_id);
    Ok(Some(embed))
  }
}
