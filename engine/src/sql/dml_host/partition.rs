//! Partition child enumeration and row routing for DML statements.

use anydb_base::DatabaseId;
use anydb_plan::CatalogView;
use anydb_spi_kv::KvStore;

use super::*;
use crate::engine::{EmbedCatalog, OrgId};

pub(in crate::sql) type TargetStoreSpec = (String, TableMeta, TableStore);

/// Every leaf store a statement may read or write, including partition children.
pub(super) fn collect_target_store_li<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  collect_leaf_store_li_with(
    bridge.engine,
    bridge.auth,
    bridge.catalog.as_deref(),
    table,
    handle,
  )
}

/// Every leaf store of `table`, including nested partitions, without needing a bridge.
pub(in crate::sql) fn collect_leaf_store_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  collect_leaf_store_li_with(engine, auth, None, table, handle)
}

fn collect_leaf_store_li_with<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  if engine
    .tier2
    .is_partitioned(table.org_id, table.db_id, table.table_id)
  {
    let mut out = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(table.org_id, table.db_id, table.table_id);
    let dir = engine.catalog.dir.borrow();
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
      if let Some(child_meta) = catalog
        .and_then(|cat| cat.table_by_id(child_id))
        .map(|snap| snap.meta.clone())
        .or_else(|| {
          dir
            .table_by_id(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              child_id,
            )
            .map(|embed| embed.meta.clone())
        })
      {
        let store =
          TableStore::new(child_meta.clone(), handle_col(&child_meta)).map_err(store_error_diag)?;
        out.push((route.child_name, child_meta, store));
      }
    }
    return Ok(out);
  }
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  Ok(vec![(table.name.as_str().to_owned(), table.clone(), store)])
}

/// Routes one row down to its leaf partition and returns that child's store.
pub(super) fn resolve_target_partition<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  parent: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<(TableMeta, TableStore)> {
  let mut current_meta = parent.clone();
  // Each level addresses its own `ColId`s, so a deeper level routes with the
  // row remapped by column name instead of reusing the parent identifiers.
  let mut current_row = row.to_vec();
  loop {
    let key_col_li = bridge
      .engine
      .tier2
      .partition_key_col_li(
        current_meta.org_id,
        current_meta.db_id,
        current_meta.table_id,
      )
      .unwrap_or_default();
    let mut tuple: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
    for cid in key_col_li {
      let val = col_value(&current_row, cid);
      // A NOT NULL partition key must report the column violation instead of
      // failing the route as a check violation. PostgreSQL reports `23502`
      // before it tries to place the row.
      if val.is_null()
        && let Some(column) = current_meta.column(cid)
        && column.not_null
      {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(current_meta.name.as_str())
          .with_column(column.name.as_str()),
        ));
      }
      let pv = datum_to_part_value(&val).ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "no partition of relation \"{}\" found for row",
            current_meta.name.as_str()
          ),
        )
      })?;
      tuple.push(pv);
    }
    let route = bridge
      .engine
      .tier2
      .route_partition_row(
        current_meta.org_id,
        current_meta.db_id,
        current_meta.table_id,
        &[tuple],
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!(
            "partition directory for \"{}\" missing",
            current_meta.name.as_str()
          ),
        )
      })?
      .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err))?;
    let child_meta = bridge
      .catalog
      .as_deref()
      .and_then(|cat| cat.table_by_id(TableId::new(route.table_id)))
      .map(|snap| snap.meta.clone())
      .or_else(|| {
        bridge
          .engine
          .catalog
          .dir
          .borrow()
          .table_by_id(
            OrgId::new(bridge.auth.tenant_id.get()),
            DatabaseId::new(bridge.auth.db_id.get()),
            TableId::new(route.table_id),
          )
          .map(|embed| embed.meta.clone())
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("child partition \"{}\" does not exist", route.child_name),
        )
      })?;
    if bridge
      .engine
      .tier2
      .is_partitioned(child_meta.org_id, child_meta.db_id, child_meta.table_id)
    {
      current_row = remap_row_if_needed(&current_meta, &child_meta, &current_row);
      current_meta = child_meta;
      continue;
    }
    let handle = handle_col(&child_meta);
    let child_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
    return Ok((child_meta, child_store));
  }
}

/// Rejects a direct DML row that does not belong to the target leaf partition.
///
/// A direct write to a leaf cannot rely on `route_target`, because the leaf has
/// no child scheme of its own. Every ancestor partition must route the same
/// row back down to this exact physical table, otherwise the row would be
/// invisible to parent scans and could duplicate another leaf's key.
pub(super) fn validate_partition_boundary<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  let mut child_id = table.table_id;
  let mut depth = 0_u32;
  while let Some(parent_id) = bridge.engine.tier2.parent_of_child(
    OrgId::new(bridge.auth.tenant_id.get()),
    DatabaseId::new(bridge.auth.db_id.get()),
    child_id,
  ) {
    depth = depth.saturating_add(1);
    if depth > 64 {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "partition ancestor chain is too deep",
      ));
    }
    let parent_meta = bridge
      .engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        parent_id,
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("partition ancestor \"{parent_id:?}\" does not exist"),
        )
      })?;
    // Rebuild the ancestor-order row directly from the leaf table descriptor,
    // matching columns by name so arbitrary nested ColId layouts stay aligned.
    let ancestor_img = image::image_of(&parent_meta, table, projection, row);
    let pair_li: Vec<(ColId, OwnedDatum)> = parent_meta
      .column_li
      .iter()
      .enumerate()
      .filter(|(_, column)| !column.dropped)
      .map(|(ord, column)| {
        (
          column.col_id,
          ancestor_img
            .val_li
            .get(ord)
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        )
      })
      .collect();
    let (routed_meta, _) = resolve_target_partition(bridge, &parent_meta, &pair_li)?;
    // A nested intermediate partition has its own descriptor, so the routed
    // leaf is a descendant rather than the same physical table.
    let mut routed_id = routed_meta.table_id;
    let mut in_target_subtree = routed_id == table.table_id;
    let mut hops = 0_u32;
    while !in_target_subtree && hops < 64 {
      hops = hops.saturating_add(1);
      let Some(ancestor_id) = bridge.engine.tier2.parent_of_child(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        routed_id,
      ) else {
        break;
      };
      if ancestor_id == table.table_id {
        in_target_subtree = true;
        break;
      }
      routed_id = ancestor_id;
    }
    if !in_target_subtree {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "new row for relation \"{}\" does not satisfy partition bound of relation \"{}\"",
            table.name.as_str(),
            parent_meta.name.as_str()
          ),
        )
        .with_table(table.name.as_str()),
      ));
    }
    child_id = parent_id;
  }
  Ok(())
}
