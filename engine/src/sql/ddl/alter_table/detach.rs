//! DETACH PARTITION action handler.

use anydb_base::{DatabaseId, TimeoutBudget, tso_physical_ms};
use anydb_fts::{gin::ShardedGin, store::KvGinStore};
use anydb_index::Handle;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::TableStore;
use ordkey::next_key;

use super::*;
use crate::{
  engine::{EngineCtx, OrgId},
  sql::exec_bridge::{engine_diag, handle_col, store_diag},
};

/// Nodes merged per bounded HNSW cleanup step.
const HNSW_CLEANUP_FLUSH_BATCH: usize = 256;
/// Handles scanned and probed per bounded partition purge batch.
const PURGE_HANDLE_BATCH: u32 = 1_024;

pub(super) async fn detach_partition<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  action: &AlterAction,
  table_name: &str,
  embed: &mut EmbedTable,
  dirty: &mut bool,
) -> PgResult<ActionFlow> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li: _,
    budget,
    temp_owner: _,
  } = *ctx;
  let AlterActionDetail::DetachPartition { child } = &action.detail else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "DETACH PARTITION requires a child relation",
    ));
  };
  if *dirty {
    flush_alter_table_ext(engine, auth, embed, budget).await?;
    *dirty = false;
  }
  let child_parts = node_list_part_li(arena, *child);
  let child_name = child_parts.last().cloned().unwrap_or_default();
  let Some(mut part_dir) = engine.tier2.partition_directory(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id,
  ) else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      format!("table \"{table_name}\" is not partitioned"),
    ));
  };
  let Some(idx) = part_dir
    .root()
    .part_li()
    .iter()
    .position(|part| part.meta.name.as_str().eq_ignore_ascii_case(&child_name))
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("partition \"{child_name}\" does not exist"),
    ));
  };
  let path = vec![idx];
  let child_table_id = part_dir.root().part_li()[idx].meta.table_id;
  let mut host = EmbedPartitionHost::new(
    engine,
    auth.tenant_id.get(),
    auth.db_id.get(),
    embed.meta.table_id.get(),
  );
  if let Some(bridge) = bridge {
    host = host.with_abort(bridge.abort.clone());
  }
  // The convergence barrier fences on the pending-detach commit TSO, which the
  // partition host records when it commits the transition.
  let fence_ts = 0;
  let mut fsm = begin_detach(&mut host, &mut part_dir, &path, fence_ts, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  match fsm
    .poll(&host, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
  {
    DetachPoll::Detached => {}
    DetachPoll::Draining { .. } => {
      return Err(pg_error(
        SQLSTATE_LOCK_NOT_AVAILABLE,
        "partition detach did not converge",
      ));
    }
  }
  // The fence is effective and every live node has drained. Scan the shared
  // index handles only now, so rows committed before the fence are included
  // and later target writes are rejected by PendingDetach.
  let child_meta = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      TableId::new(child_table_id),
    )
    .map(|embed| embed.meta.clone());
  let purge_plan = if let Some(child_meta) = &child_meta {
    engine
      .prepare_partition_child_shared_purge(auth, child_meta, budget)
      .await?
  } else {
    None
  };
  match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
  {
    DetachPoll::Detached => {}
    DetachPoll::Draining { .. } => {
      // `schema_barrier` already blocks on the node-lease wake channel, so
      // a reported drain means convergence was not reached rather than a
      // timer that needs another probe.
      return Err(pg_error(
        SQLSTATE_LOCK_NOT_AVAILABLE,
        "partition detach did not converge",
      ));
    }
  }
  if fsm.phase() != DetachPhase::Detached {
    return Err(pg_error(
      SQLSTATE_OBJECT_IN_USE,
      "partition detach did not reach the detached phase",
    ));
  }
  // A detached child no longer participates in the parent shared GIN/HNSW
  // families, so its transient child-keyed GIN alias must not keep writing to
  // the parent physical prefix.
  engine.tier2.drop_table_gin(child_table_id);
  engine.tier2.drop_table_hnsw(child_table_id);
  if let Some((root_id, handle_li)) = purge_plan {
    engine
      .purge_partition_child_shared_indexes(auth, root_id, &handle_li, budget)
      .await?;
  }
  if let Some(persisted) = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      embed.meta.table_id,
    )
    .map(|entry| entry.meta.table_version)
  {
    embed.meta.table_version = persisted;
  }
  Ok(ActionFlow::Stop)
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Collects the shared parent GIN documents and HNSW nodes that one
  /// partition child will retire once its truncate or detach commits.
  ///
  /// GIN and HNSW families are stored under the root physical prefix, so a
  /// child physical swap or detach would otherwise leave ghost postings and
  /// graph nodes visible through the parent index. Handles also present in a
  /// sibling leaf are kept because shared postings cannot distinguish equal
  /// implicit handles from different child tables.
  pub(crate) async fn prepare_partition_child_shared_purge(
    &self,
    auth: &SessionIdentity,
    child: &TableMeta,
    budget: TimeoutBudget,
  ) -> PgResult<Option<(TableId, Vec<Handle>)>> {
    let Some(mut root_id) = self.tier2.parent_of_child(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      child.table_id,
    ) else {
      return Ok(None);
    };
    let root_meta = loop {
      let Some(parent) = self
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          root_id,
        )
        .map(|embed| embed.meta.clone())
      else {
        return Ok(None);
      };
      if let Some(parent_id) = self.tier2.parent_of_child(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        parent.table_id,
      ) {
        root_id = parent_id;
        continue;
      }
      break parent;
    };
    if !self.tier2.has_gin(root_meta.table_id.get())
      && !self.tier2.has_hnsw(root_meta.table_id.get())
    {
      return Ok(None);
    }
    let target_leaf_li = partition_leaf_meta_li(self, auth, child);
    let target_ids: ihash::HashSet<TableId> =
      target_leaf_li.iter().map(|leaf| leaf.table_id).collect();
    let sibling_leaf_li: Vec<TableMeta> = partition_leaf_meta_li(self, auth, &root_meta)
      .into_iter()
      .filter(|leaf| !target_ids.contains(&leaf.table_id))
      .collect();
    let handle_li =
      collect_survivor_handle_li(self, &target_leaf_li, &sibling_leaf_li, budget).await?;
    if handle_li.is_empty() {
      return Ok(None);
    }
    Ok(Some((root_meta.table_id, handle_li)))
  }

  /// Removes prepared shared parent GIN documents and HNSW nodes after the
  /// child truncate or detach has committed.
  pub(crate) async fn purge_partition_child_shared_indexes(
    &self,
    auth: &SessionIdentity,
    root_id: TableId,
    handle_li: &[Handle],
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if handle_li.is_empty() {
      return Ok(());
    }
    let gin_li: Vec<Rc<ShardedGin>> = {
      let map = self.tier2.gin_map.borrow();
      let mut out = Vec::new();
      for ((table_id, _), entry) in map.iter() {
        if *table_id == root_id.get()
          && !out
            .iter()
            .any(|gin: &Rc<ShardedGin>| Rc::ptr_eq(gin, &entry.gin))
        {
          out.push(Rc::clone(&entry.gin));
        }
      }
      out
    };
    if !gin_li.is_empty() {
      let mut txn = self
        .begin_aux_txn_with_owner(budget, Some(auth.principal_id.get()))
        .await
        .map_err(engine_diag)?;
      for gin in &gin_li {
        txn.track_sidecar_prefix(gin.key().prefix());
      }
      let tso_ms = tso_physical_ms(self.store.tso.tso().await.map_err(store_diag)?);
      {
        let mut store = KvGinStore::new(&mut txn);
        for gin in &gin_li {
          for handle in handle_li {
            gin
              .delete_at(&mut store, handle, tso_ms, budget)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
          }
        }
      }
      let outcome = txn.commit().await.map_err(store_diag)?;
      self.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    }
    let mut key_li: Vec<(u64, u64)> = self
      .tier2
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((table_id, _), _)| *table_id == root_id.get())
      .map(|(key, _)| *key)
      .collect();
    key_li.sort_unstable();
    for key in key_li {
      let Some(index) = self
        .tier2
        .hnsw_map
        .borrow()
        .get(&key)
        .map(|entry| Rc::clone(&entry.index))
      else {
        continue;
      };
      let mut index = index.lock().await;
      for handle in handle_li {
        if let Some(node) = index
          .node_of_handle(handle, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          index
            .mark_tombstone(node, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
      while index
        .flush_delta(HNSW_CLEANUP_FLUSH_BATCH, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
    }
    Ok(())
  }
}

/// Enumerates every leaf descriptor in the subtree rooted at `table`.
fn partition_leaf_meta_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table: &TableMeta,
) -> Vec<TableMeta> {
  if !engine
    .tier2
    .is_partitioned(table.org_id, table.db_id, table.table_id)
  {
    return vec![table.clone()];
  }
  let mut stack = engine
    .tier2
    .partition_child_li(table.org_id, table.db_id, table.table_id);
  let dir = engine.catalog.dir.borrow();
  let mut out = Vec::new();
  while let Some(route) = stack.pop() {
    let child_id = TableId::new(route.table_id);
    if engine
      .tier2
      .is_partitioned(table.org_id, table.db_id, child_id)
    {
      stack.extend(
        engine
          .tier2
          .partition_child_li(table.org_id, table.db_id, child_id),
      );
      continue;
    }
    if let Some(embed) = dir.table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      child_id,
    ) {
      out.push(embed.meta.clone());
    }
  }
  out
}

/// Scans target leaf handles in bounded pages and drops handles also present in
/// any sibling leaf, probing only the current page against sibling row keys.
async fn collect_survivor_handle_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  target_leaf_li: &[TableMeta],
  sibling_leaf_li: &[TableMeta],
  budget: TimeoutBudget,
) -> PgResult<Vec<Handle>> {
  let mut sibling_store_li = Vec::with_capacity(sibling_leaf_li.len());
  for sibling in sibling_leaf_li {
    sibling_store_li
      .push(TableStore::new(sibling.clone(), handle_col(sibling)).map_err(store_diag)?);
  }
  let mut seen: HashSet<Handle> = HashSet::default();
  let mut survivor_li = Vec::new();
  for leaf in target_leaf_li {
    let store = TableStore::new(leaf.clone(), handle_col(leaf)).map_err(store_diag)?;
    let prefix = store.row_prefix();
    let mut cursor = None;
    loop {
      let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
      let page_li = store
        .scan_raw_dir(
          &mut txn,
          (cursor.as_deref(), None),
          PURGE_HANDLE_BATCH,
          false,
        )
        .await
        .map_err(store_diag)?;
      let page_len = page_li.len();
      let mut page_handle_li = Vec::with_capacity(page_len);
      for (raw_key, _) in &page_li {
        page_handle_li.push(store.decode_row_handle(raw_key).map_err(store_diag)?);
      }
      for sibling in &sibling_store_li {
        if page_handle_li.is_empty() {
          break;
        }
        let key_li: Vec<Vec<u8>> = page_handle_li
          .iter()
          .map(|handle| sibling.row_key(handle))
          .collect();
        let raw_li = txn.batch_get(&key_li).await.map_err(store_diag)?;
        let mut keep_li = Vec::with_capacity(page_handle_li.len());
        for (handle, raw_opt) in page_handle_li.into_iter().zip(raw_li) {
          if raw_opt.is_none() {
            keep_li.push(handle);
          }
        }
        page_handle_li = keep_li;
      }
      for handle in page_handle_li {
        if seen.insert(handle.clone()) {
          survivor_li.push(handle);
        }
      }
      drop(txn);
      if page_len < PURGE_HANDLE_BATCH as usize {
        break;
      }
      let Some((last_key, _)) = page_li.last() else {
        break;
      };
      let Some(handle_suffix) = last_key.strip_prefix(prefix.as_slice()) else {
        return Err(pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "partition purge row key prefix mismatch",
        ));
      };
      cursor = Some(next_key(handle_suffix));
    }
  }
  Ok(survivor_li)
}
