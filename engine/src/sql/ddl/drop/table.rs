//! DROP TABLE and DROP INDEX execution.

use anydb_base::DatabaseId;
use anydb_exec::delete_stats_table;
use anydb_spi_kv::KvStore;

use super::{
  super::{
    context::resolve_object_schema,
    database_role::require_table_owner,
    prelude::*,
    storage::{drop_one_table_in, stage_partition_detach},
  },
  DropLiReq,
};
use crate::engine::{IndexUsageSyncReq, OrgId};

pub(super) async fn drop_table_li<B: KvStore + Clone + 'static>(
  req: DropLiReq<'_, B>,
) -> PgResult<()> {
  let DropLiReq {
    engine,
    auth,
    search_li,
    part_li,
    name_li,
    drop,
    budget,
  } = req;
  for (parts, name) in part_li.iter().zip(name_li) {
    if sysview_relation(name).is_some() {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "cannot drop a system or billing view",
      ));
    }
    let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
    });
    let Some((schema_id, table_name)) = resolved else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("table \"{name}\" does not exist"),
      ));
    };
    let (owner, table_id, old_phys_table_id) = {
      let dir = engine.catalog.dir.borrow();
      let Some(entry) = dir.table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &table_name,
      ) else {
        continue;
      };
      (
        entry.meta.owner,
        entry.meta.table_id,
        entry.meta.phys_table_id,
      )
    };
    require_table_owner(auth, owner, &table_name, "drop table")?;
    // Resolve every descendant by logical table id so children living in
    // another schema are dropped by their exact qualified name.
    let mut child_route_li = Vec::new();
    let mut stack = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine.tier2.is_partitioned(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_id,
      ) {
        stack.extend(engine.tier2.partition_child_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_id,
        ));
      }
      child_route_li.push(route);
    }
    // Stage a detached parent snapshot in storage before mutating Tier-2.
    stage_partition_detach(engine, auth, table_id, budget).await?;
    if drop_one_table_in(engine, auth, schema_id, &table_name, budget).await? {
      delete_retired_table_stats(engine, auth, old_phys_table_id, budget).await?;
    }
    for route in child_route_li {
      let child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          TableId::new(route.table_id),
        )
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.name.to_string(),
            entry.meta.phys_table_id,
          )
        });
      if let Some((child_schema, child_name, child_phys)) = child
        && drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?
      {
        delete_retired_table_stats(engine, auth, child_phys, budget).await?;
      }
    }
    engine.tier2.drop_partition_scheme(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
    engine.tier2.detach_partition_child_parent(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
  }
  Ok(())
}

/// Removes `SYS_STATS` rows and local cache entries of one dropped physical table.
async fn delete_retired_table_stats<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  phys_table_id: i64,
  budget: TimeoutBudget,
) -> PgResult<()> {
  delete_stats_table(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    phys_table_id,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine.catalog.stats_cache.evict_phys_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    phys_table_id,
  );
  Ok(())
}

pub(super) async fn drop_index_li<B: KvStore + Clone + 'static>(
  req: DropLiReq<'_, B>,
) -> PgResult<()> {
  let DropLiReq {
    engine,
    auth,
    search_li,
    part_li,
    name_li,
    drop,
    budget,
  } = req;
  // `TableMeta::index_li` is the single source of truth for every index
  // family, so all drops run through the reverse online states of
  // `DdlExecutor`, which removes the descriptor row and queues its GC
  // range in the same catalog transaction.
  let mut plain_drop_li: Vec<(TableMeta, Vec<IndexId>)> = Vec::new();
  // GIN/HNSW descriptors removed by `executor.drop_index` still need their
  // Tier-2 runtime state evicted; the executor already queued their range.
  let mut tier2_evict_li: Vec<(String, bool)> = Vec::new();
  {
    let dir = engine.catalog.dir.borrow();
    let mut target_index_set: HashSet<IndexId> = HashSet::default();
    let mut descendant_name_set: HashSet<(TableId, String)> = HashSet::default();
    for (parts, idx_name) in part_li.iter().zip(name_li) {
      // A qualified name restricts the lookup to that schema. An
      // unqualified name follows `search_path`, so two schemas holding a
      // same-named table can no longer shadow each other.
      let schema_id_li: Vec<SchemaId> = if parts.len() >= 2 {
        let schema_name = parts
          .get(parts.len() - 2)
          .map(String::as_str)
          .unwrap_or_default();
        dir
          .schema(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_name,
          )
          .map(|schema| schema.schema_id)
          .into_iter()
          .collect()
      } else {
        search_li
          .iter()
          .filter_map(|entry| {
            let candidate = if entry == "$user" {
              auth.principal_name.as_ref()
            } else {
              entry.as_str()
            };
            dir
              .schema(
                OrgId::new(auth.tenant_id.get()),
                DatabaseId::new(auth.db_id.get()),
                candidate,
              )
              .map(|schema| schema.schema_id)
          })
          .collect()
      };
      // Follow the `search_path` order and stop at the first schema that
      // holds a matching index, so a same-named index in a later schema
      // cannot shadow the intended target.
      let mut found = false;
      for schema_id in &schema_id_li {
        let mut candidate_li: Vec<_> = dir
          .table_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
          .filter(|(_, embed)| {
            embed.meta.schema_id == *schema_id
              && embed
                .meta
                .index_li
                .iter()
                .any(|index| index.name.as_str().eq_ignore_ascii_case(idx_name))
          })
          .map(|(_, embed)| embed)
          .collect();
        if candidate_li.is_empty() {
          continue;
        }
        // Stabilize anchor resolution against `HashMap` iteration order:
        // prefer any partitioned root, then walk `parent_of_child` up to
        // the topmost ancestor owning an index with the same name.
        candidate_li.sort_by_key(|embed| embed.meta.table_id);
        let mut anchor = candidate_li
          .iter()
          .copied()
          .find(|embed| {
            engine.tier2.is_partitioned(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              embed.meta.table_id,
            )
          })
          .unwrap_or(candidate_li[0]);
        for _ in 0..64 {
          let Some(parent_id) = engine.tier2.parent_of_child(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            anchor.meta.table_id,
          ) else {
            break;
          };
          let Some(parent_embed) = dir.table_by_id(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            parent_id,
          ) else {
            break;
          };
          if !parent_embed
            .meta
            .index_li
            .iter()
            .any(|index| index.name.as_str().eq_ignore_ascii_case(idx_name))
          {
            break;
          }
          if parts.len() >= 2 && parent_embed.meta.schema_id != *schema_id {
            break;
          }
          anchor = parent_embed;
        }
        for index in &anchor.meta.index_li {
          if index.name.as_str().eq_ignore_ascii_case(idx_name) {
            target_index_set.insert(index.index_id);
          }
        }
        if engine.tier2.is_partitioned(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          anchor.meta.table_id,
        ) {
          let mut stack = engine.tier2.partition_child_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            anchor.meta.table_id,
          );
          let idx_lower = idx_name.to_ascii_lowercase();
          while let Some(route) = stack.pop() {
            let child_id = TableId::new(route.table_id);
            descendant_name_set.insert((child_id, idx_lower.clone()));
            if engine.tier2.is_partitioned(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              child_id,
            ) {
              stack.extend(engine.tier2.partition_child_li(
                OrgId::new(auth.tenant_id.get()),
                DatabaseId::new(auth.db_id.get()),
                child_id,
              ));
            }
          }
        }
        found = true;
        break;
      }
      if !found && !drop.if_exists {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("index \"{}\" does not exist", parts.join(".")),
        ));
      }
    }
    // Every partition child stores a remapped copy of the parent index;
    // match both shared index IDs and inherited partition child index names.
    for (_, embed) in dir.table_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    ) {
      let mut index_id_li = Vec::new();
      for index in &embed.meta.index_li {
        if target_index_set.contains(&index.index_id)
          || descendant_name_set.contains(&(
            embed.meta.table_id,
            index.name.as_str().to_ascii_lowercase(),
          ))
        {
          index_id_li.push(index.index_id);
          if !index.is_btree() {
            tier2_evict_li.push((
              index.name.as_str().to_owned(),
              matches!(index.kind, IndexKind::Gin { .. }),
            ));
          }
        }
      }
      if index_id_li.is_empty() {
        continue;
      }
      require_table_owner(
        auth,
        embed.meta.owner,
        embed.meta.name.as_str(),
        "drop index",
      )?;
      plain_drop_li.push((embed.meta.clone(), index_id_li));
    }
  }
  let target_table_id_li: Vec<u64> = plain_drop_li
    .iter()
    .map(|(meta, _)| meta.table_id.get())
    .collect();
  if !plain_drop_li.is_empty() {
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let call = DdlCall {
      budget,
      abort: &abort,
    };
    for (mut meta, index_id_li) in plain_drop_li {
      for index_id in index_id_li {
        let removed_index = meta.index(index_id).cloned();
        let report = match executor.drop_index(&meta, index_id, call).await {
          Ok(report) => report,
          Err(err) => {
            // The executor may have persisted an intermediate reverse state
            // before failing, so the resident descriptor version is stale.
            engine.mark_db_stale(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              0,
              None,
            );
            if let Err(reload) = engine
              .ensure_db_loaded(
                OrgId::new(auth.tenant_id.get()),
                DatabaseId::new(auth.db_id.get()),
                budget,
              )
              .await
            {
              log::warn!("failed to reload database after DROP INDEX failure: {reload}");
            }
            return Err(pg_error(err.sqlstate(), err.to_string()));
          }
        };
        if let Some(index_meta) = removed_index {
          engine
            .adjust_table_index_storage_usage(IndexUsageSyncReq {
              meta: &meta,
              index: &index_meta,
              auth,
              commit_ts: report.commit_ts,
              budget,
              adding: false,
            })
            .await
            .map_err(store_diag)?;
          if !index_meta.is_btree() {
            let prefix = anydb_index::index_prefix(meta.phys_table_id, index_meta.index_id)
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
            engine
              .delete_sidecar_storage_usage(
                meta.phys_table_id,
                &prefix,
                auth,
                report.commit_ts,
                budget,
              )
              .await
              .map_err(store_diag)?;
          }
        }
        meta = report.meta;
      }
      engine.evict_table_store(&meta);
      if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta.schema_id,
        meta.name.as_str(),
      ) {
        embed.meta = meta;
      }
    }
  }
  // Evict the in-memory state of GIN/HNSW descriptors that the executor
  // already removed. Their index range is already queued by `drop_index`,
  // so this must not persist a second GC task.
  for (idx_name, is_gin) in &tier2_evict_li {
    let owned = |tid: u64| target_table_id_li.contains(&tid);
    if *is_gin {
      let _removed: Option<u64> = engine.tier2.drop_gin_by_name(idx_name, owned);
    } else {
      let _removed: bool = engine.tier2.drop_hnsw_by_name(idx_name, owned);
    }
  }
  Ok(())
}
