//! Column, constraint and target relation resolution.

use anydb_base::DatabaseId;

use super::*;
use crate::engine::OrgId;

pub(super) fn resolve_local_col_li(
  arena: &AstArena<'_>,
  meta: &TableMeta,
  col_nodes: NodeList,
) -> PgResult<Vec<ColId>> {
  let mut col_li = Vec::new();
  for &nid in arena.list_slice(col_nodes) {
    let Some(name) = node_name(arena, nid) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid column reference"));
    };
    let Some(col) = meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&name))
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!("column \"{name}\" named in key does not exist"),
      ));
    };
    col_li.push(col.col_id);
  }
  Ok(col_li)
}

pub(in crate::sql::ddl) fn validate_index_cols_supported(
  meta: &TableMeta,
  col_li: &[ColId],
) -> PgResult<()> {
  for cid in col_li {
    if let Some(col) = meta.column(*cid)
      && !index_key_supported(col.pg_type)
    {
      return Err(unsupported_unique_key(col.pg_type));
    }
  }
  Ok(())
}

pub(super) fn default_col_constraint_name(
  table_name: &str,
  meta: &TableMeta,
  col_li: &[ColId],
  suffix: &str,
) -> String {
  let col_part_li: Vec<&str> = col_li
    .iter()
    .filter_map(|cid| meta.column(*cid).map(|col| col.name.as_str()))
    .collect();
  if col_part_li.is_empty() {
    format!("{table_name}_{suffix}")
  } else {
    format!("{table_name}_{}_{suffix}", col_part_li.join("_"))
  }
}

pub(in crate::sql::ddl) fn resolve_constraint_name<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  explicit: Option<&str>,
  default_base: &str,
  check_relation_namespace: bool,
) -> PgResult<String> {
  if let Some(name) = explicit {
    if meta
      .constraint_li
      .iter()
      .any(|c| c.name.as_str().eq_ignore_ascii_case(name))
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_OBJECT,
        format!(
          "constraint \"{name}\" for relation \"{}\" already exists",
          meta.name.as_str()
        ),
      ));
    }
    if check_relation_namespace && relation_or_index_exists(engine, auth, meta, name) {
      return Err(pg_error(
        "42P07",
        format!("relation \"{name}\" already exists"),
      ));
    }
    return Ok(name.to_owned());
  }
  let mut n = 0_u32;
  loop {
    let candidate = if n == 0 {
      default_base.to_owned()
    } else {
      format!("{default_base}{n}")
    };
    let used_by_con = meta
      .constraint_li
      .iter()
      .any(|c| c.name.as_str().eq_ignore_ascii_case(&candidate));
    let used_by_rel =
      check_relation_namespace && relation_or_index_exists(engine, auth, meta, &candidate);
    if !used_by_con && !used_by_rel {
      return Ok(candidate);
    }
    n = n.saturating_add(1);
  }
}

pub(super) fn relation_or_index_exists<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  name: &str,
) -> bool {
  if meta
    .index_li
    .iter()
    .any(|idx| idx.name.as_str().eq_ignore_ascii_case(name))
  {
    return true;
  }
  let dir = engine.catalog.dir.borrow();
  if dir
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.schema_id,
      name,
    )
    .is_some()
    || dir
      .view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta.schema_id,
        name,
      )
      .is_some()
    || dir
      .sequence_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta.schema_id,
        name,
      )
      .is_some()
  {
    return true;
  }
  dir
    .table_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .any(|(_, tbl)| {
      tbl.meta.schema_id == meta.schema_id
        && tbl
          .meta
          .index_li
          .iter()
          .any(|idx| idx.name.as_str().eq_ignore_ascii_case(name))
    })
}

pub(in crate::sql::ddl) async fn alloc_parent_index_id<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<(IndexId, u32)> {
  let max_existing = meta
    .index_li
    .iter()
    .map(|idx| idx.index_id.get())
    .max()
    .unwrap_or(0);
  let raw_oid = engine
    .alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let id = u64::from(raw_oid).max(max_existing.saturating_add(1));
  Ok((IndexId::new(id), raw_oid))
}

pub(super) fn collect_target_meta_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_meta: &TableMeta,
  is_partitioned: bool,
) -> Vec<TableMeta> {
  if !is_partitioned {
    return vec![table_meta.clone()];
  }
  let mut stack = engine.tier2.partition_child_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    table_meta.table_id,
  );
  let dir = engine.catalog.dir.borrow();
  let mut out_li = Vec::new();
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
      continue;
    }
    if let Some(child_embed) = dir.table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      child_id,
    ) {
      out_li.push(child_embed.meta.clone());
    }
  }
  out_li
}

pub(in crate::sql::ddl) async fn scan_rows_with_ctx<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  store: &TableStore,
  projection: &[ColId],
  budget: TimeoutBudget,
) -> PgResult<Vec<ChildRowPair>> {
  if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lock().await;
    scan_table_all(&mut txn, store, projection).await
  } else {
    let mut aux = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
    scan_table_all(&mut aux, store, projection).await
  }
}
