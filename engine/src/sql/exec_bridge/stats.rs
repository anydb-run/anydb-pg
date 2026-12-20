//! `SYS_STATS` loading and join-order optimization bridge.

use core::fmt;
use std::{rc::Rc, time::Instant};

use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_kv::{GetReq, KvClient, KvError, ReadMode};
use anydb_plan::{
  StatsCatalog, StatsCatalogSpi,
  opt::{ColumnStat, ReorderReport, TableStat},
};

use super::{prelude::*, *};
use crate::engine::CachedStatsEntry;

/// One table cache entry waiting to be written back after a lookup.
struct TableStatsUpdate {
  /// Owning organization.
  org_id: OrgId,
  /// Owning database.
  db_id: DatabaseId,
  /// Logical table identifier for targeted DDL invalidation.
  table_id: TableId,
  /// Physical table identifier for targeted `SYS_STATS` CDC invalidation.
  phys_table_id: i64,
  /// Table-level `SYS_STATS` key.
  key: Vec<u8>,
  /// Catalog table version of the decoded generation.
  table_version: u64,
  /// Raw table-level payload, or `None` for a missing row.
  raw: Option<Vec<u8>>,
  /// Decoded single-table catalog.
  stats: Option<Rc<StatsCatalog>>,
}

/// Decoded statistics view over the table catalogs of one query.
#[derive(Default)]
pub(super) struct LoadedStats {
  table_catalog_map: HashMap<TableId, Rc<StatsCatalog>>,
}

impl StatsCatalogSpi for LoadedStats {
  #[inline]
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat> {
    self.table_catalog_map.get(&table_id)?.table_stat(table_id)
  }

  #[inline]
  fn col_stat(&self, table_id: TableId, col_id: ColId) -> Option<&ColumnStat> {
    self
      .table_catalog_map
      .get(&table_id)?
      .col_stat(table_id, col_id)
  }

  #[inline]
  fn unique_key_li(&self, table_id: TableId) -> &[Vec<ColId>] {
    self
      .table_catalog_map
      .get(&table_id)
      .map_or(&[], |catalog| catalog.unique_key_li(table_id))
  }
}

/// Maps one `SYS_STATS` decode failure to a SQL diagnostic.
fn stats_payload_err(meta: &TableMeta, message: impl fmt::Display) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_INTERNAL_ERROR,
    format!(
      "corrupt SYS_STATS payload for table \"{}\": {message}",
      meta.name.as_str()
    ),
  )
}

/// Maps one storage read failure to its PostgreSQL recovery class.
fn kv_diag(err: KvError) -> Box<PgDiag> {
  pg_error(err.sqlstate(), err.to_string())
}

/// Loads persisted `ANALYZE` statistics from `SYS_STATS` into a query-local
/// view, reusing decoded per-table catalogs from the core-local cache.
///
/// A missing `SYS_STATS` row is normal and leaves default optimizer estimates;
/// a storage failure or malformed payload fails planning instead of silently
/// falling back. The latest table-level payload plus catalog table version is
/// the per-table statistics generation used to validate each cache entry.
pub(super) async fn load_stats_catalog<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
) -> PgResult<LoadedStats> {
  let mut table_id_li: Vec<TableId> = Vec::new();
  for node in &plan.node_li {
    let tid = match node {
      PlanNode::Scan(scan) => Some(scan.table_id),
      PlanNode::IndexScan(scan) => Some(scan.table_id),
      _ => None,
    };
    if let Some(tid) = tid
      && !table_id_li.contains(&tid)
    {
      table_id_li.push(tid);
    }
  }
  if table_id_li.is_empty() {
    return Ok(LoadedStats::default());
  }

  let meta_li: Vec<TableMeta> = {
    let dir = ctx.engine.catalog.dir.borrow();
    table_id_li
      .iter()
      .filter_map(|&tid| {
        dir
          .table_by_id(ctx.auth.org_id, ctx.auth.db_id, tid)
          .map(|entry| entry.meta.clone())
      })
      .collect()
  };
  if meta_li.is_empty() {
    return Ok(LoadedStats::default());
  }

  let table_key_li: Vec<Vec<u8>> = meta_li
    .iter()
    .map(|meta| stats_key(meta.org_id, meta.db_id, meta.phys_table_id, TABLE_STAT_COL))
    .collect();
  let stats_cache = ctx.engine.stats_cache();
  let lease_live = ctx.engine.is_node_lease_live();
  let mut loaded = LoadedStats::default();
  let mut miss_idx_li: Vec<usize> = Vec::new();
  for (idx, (meta, key)) in meta_li.iter().zip(table_key_li.iter()).enumerate() {
    if lease_live
      && let Some(stats_opt) = stats_cache.get_if_version_fresh(key, meta.table_version)
    {
      if let Some(stats) = stats_opt {
        loaded
          .table_catalog_map
          .insert(meta.table_id, stats);
      }
      continue;
    }
    miss_idx_li.push(idx);
  }
  if miss_idx_li.is_empty() {
    return Ok(loaded);
  }

  let miss_key_li: Vec<Vec<u8>> = miss_idx_li
    .iter()
    .map(|&idx| table_key_li[idx].clone())
    .collect();
  // Load from an independent snapshot instead of the user transaction so a
  // cached catalog never inherits an older isolation snapshot or its overlay.
  let backend = ctx.engine.kv_backend();
  let ts = backend.tso().await.map_err(kv_diag)?;
  let raw_li = backend
    .get(GetReq {
      key_li: miss_key_li,
      ts,
      mode: ReadMode::Leader,
      budget: ctx.budget,
      now: Instant::now(),
      request_source: Some("internal_stats".into()),
    })
    .await
    .map_err(kv_diag)?;
  if raw_li.len() != miss_idx_li.len() {
    return Err(internal("SYS_STATS batch_get response count mismatch"));
  }
  let mut raw_opt_li: Vec<Option<Vec<u8>>> = (0..meta_li.len()).map(|_| None).collect();
  let mut miss_catalog_li: Vec<Option<StatsCatalog>> = (0..meta_li.len()).map(|_| None).collect();
  let mut missing_col_req: Vec<(usize, Vec<u8>)> = Vec::new();
  let mut update_li: Vec<TableStatsUpdate> = Vec::new();

  for (idx, raw_opt) in miss_idx_li.iter().copied().zip(raw_li) {
    let meta = &meta_li[idx];
    let key = &table_key_li[idx];
    if let Some(stats_opt) = stats_cache.get_if_fresh(key, meta.table_version, raw_opt.as_deref()) {
      if let Some(stats) = stats_opt {
        loaded
          .table_catalog_map
          .insert(meta.table_id, stats);
      }
      continue;
    }
    raw_opt_li[idx] = raw_opt;
    let Some(raw) = raw_opt_li[idx].as_ref() else {
      update_li.push(TableStatsUpdate {
        org_id: meta.org_id,
        db_id: meta.db_id,
        table_id: meta.table_id,
        phys_table_id: meta.phys_table_id,
        key: key.clone(),
        table_version: meta.table_version,
        raw: None,
        stats: None,
      });
      continue;
    };
    let mut catalog = StatsCatalog::new();
    let decoded = catalog
      .decode_sys_stats(meta.table_id, Some(meta), &[raw.as_slice()])
      .map_err(|err| stats_payload_err(meta, err))?;
    if !decoded {
      return Err(stats_payload_err(meta, "payload has no table statistics"));
    }
    for col in meta.column_li.iter().filter(|c| !c.dropped) {
      if catalog.col_stat(meta.table_id, col.col_id).is_none() {
        let col_key = stats_key(
          meta.org_id,
          meta.db_id,
          meta.phys_table_id,
          i64::from(col.col_id.get()),
        );
        missing_col_req.push((idx, col_key));
      }
    }
    miss_catalog_li[idx] = Some(catalog);
  }

  // When partial `ANALYZE t(c)` updated `TABLE_STAT_COL` with a subset of
  // columns, pull any remaining columns from their per-column `SYS_STATS` keys.
  if !missing_col_req.is_empty() {
    let col_key_li: Vec<Vec<u8>> = missing_col_req.iter().map(|(_, key)| key.clone()).collect();
    let col_val_li = backend
      .get(GetReq {
        key_li: col_key_li,
        ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some("internal_stats".into()),
      })
      .await
      .map_err(kv_diag)?;
    let mut extra_by_table: Vec<Vec<Vec<u8>>> = (0..meta_li.len()).map(|_| Vec::new()).collect();
    for ((idx, _), val_opt) in missing_col_req.into_iter().zip(col_val_li) {
      if let Some(raw) = val_opt {
        extra_by_table[idx].push(raw);
      }
    }
    for (idx, extra_li) in extra_by_table.into_iter().enumerate() {
      if extra_li.is_empty() {
        continue;
      }
      let Some(raw) = raw_opt_li[idx].as_ref() else {
        continue;
      };
      let Some(catalog) = miss_catalog_li[idx].as_mut() else {
        continue;
      };
      let meta = &meta_li[idx];
      let mut slice_li: Vec<&[u8]> = Vec::with_capacity(1 + extra_li.len());
      slice_li.push(raw.as_slice());
      for col_raw in &extra_li {
        slice_li.push(col_raw.as_slice());
      }
      let decoded = catalog
        .decode_sys_stats(meta.table_id, Some(meta), &slice_li)
        .map_err(|err| stats_payload_err(meta, err))?;
      if !decoded {
        return Err(stats_payload_err(meta, "payload has no table statistics"));
      }
    }
  }

  for (idx, catalog_opt) in miss_catalog_li.into_iter().enumerate() {
    let Some(catalog) = catalog_opt else {
      continue;
    };
    let meta = &meta_li[idx];
    let stats = Rc::new(catalog);
    update_li.push(TableStatsUpdate {
      org_id: meta.org_id,
      db_id: meta.db_id,
      table_id: meta.table_id,
      phys_table_id: meta.phys_table_id,
      key: table_key_li[idx].clone(),
      table_version: meta.table_version,
      raw: raw_opt_li[idx].take(),
      stats: Some(Rc::clone(&stats)),
    });
    loaded.table_catalog_map.insert(meta.table_id, stats);
  }

  for update in update_li {
    stats_cache.insert(
      update.key,
      CachedStatsEntry {
        org_id: update.org_id,
        db_id: update.db_id,
        table_id: update.table_id,
        phys_table_id: update.phys_table_id,
        table_version: update.table_version,
        raw: update.raw,
        stats: update.stats,
      },
    );
  }

  Ok(loaded)
}

/// Collects catalog descriptors for every table scanned in `plan`.
pub(super) fn collect_table_meta_map<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
) -> HashMap<TableId, TableMeta> {
  let mut meta_map: HashMap<TableId, TableMeta> = HashMap::new();
  for node in &plan.node_li {
    let table_id = match node {
      PlanNode::Scan(scan) => Some(scan.table_id),
      PlanNode::IndexScan(scan) => Some(scan.table_id),
      _ => None,
    };
    if let Some(table_id) = table_id
      && !meta_map.contains_key(&table_id)
      && let Ok(meta) = ctx.table_meta(table_id)
    {
      meta_map.insert(table_id, meta);
    }
  }
  meta_map
}

/// Runs the unified logical + stats-aware optimization pipeline on `plan`
/// using preloaded statistics and catalog metadata.
pub(super) fn optimize_plan_with_stats<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &mut PlanIr,
  stats: &LoadedStats,
  meta_map: &HashMap<TableId, TableMeta>,
) -> ReorderReport {
  let report = OptimizerPipeline::optimize_full(
    plan,
    dialect_policy::<PgDialect>(),
    stats,
    Some(meta_map),
  );
  if report.changed {
    narrow_after_reorder(ctx, plan);
  }
  report
}

/// Optimizes `plan_rc` through the unified logical + stats pipeline before
/// pushdown splitting.
///
/// Single-table queries with indexes or `OR` candidates, joins, subqueries,
/// CTEs and pushable filters all reuse the local `SYS_STATS` cache instead of
/// gating statistics loading behind `has_join`.
pub(super) async fn optimize_query_plan<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
) -> PgResult<(Rc<PlanIr>, ReorderReport, Option<Rc<LoadedStats>>)> {
  let has_join = plan_rc
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::Join(_)));
  let has_or = plan_rc
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Or(..)));
  let has_logical = OptimizerPipeline::needs_logical_opt(&plan_rc);
  let has_scan = plan_rc
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::Scan(_) | PlanNode::IndexScan(_)));
  if !has_join && !has_or && !has_logical && !has_scan {
    return Ok((plan_rc, ReorderReport::default(), None));
  }
  let meta_map = if has_or || has_scan {
    collect_table_meta_map(ctx, &plan_rc)
  } else {
    HashMap::new()
  };
  let has_indexed_scan = meta_map
    .values()
    .any(|meta| !meta.index_li.is_empty());
  if !has_join && !has_indexed_scan {
    if !has_logical {
      return Ok((plan_rc, ReorderReport::default(), None));
    }
    let mut opt_plan = (*plan_rc).clone();
    let changed =
      OptimizerPipeline::optimize_logical(&mut opt_plan, dialect_policy::<PgDialect>());
    return if changed {
      Ok((Rc::new(opt_plan), ReorderReport::default(), None))
    } else {
      Ok((plan_rc, ReorderReport::default(), None))
    };
  }
  let stats = load_stats_catalog(ctx, &plan_rc).await?;
  let mut opt_plan = (*plan_rc).clone();
  let report = optimize_plan_with_stats(ctx, &mut opt_plan, &stats, &meta_map);
  Ok((Rc::new(opt_plan), report, Some(Rc::new(stats))))
}

/// Trims predicate-only columns from filters produced by join reordering.
///
/// Reordering runs after the binder-time column prune, so a filter pushed to
/// the inner side of a join still exposes every column its predicate read.
/// Narrowing its output keeps those payload columns out of outer join hash
/// tables.
pub(super) fn narrow_after_reorder<B: KvClient>(ctx: &BridgeCtx<'_, B>, plan: &mut PlanIr) {
  let mut table_id_li: Vec<TableId> = Vec::new();
  for node in &plan.node_li {
    if let PlanNode::Scan(scan) = node
      && !table_id_li.contains(&scan.table_id)
    {
      table_id_li.push(scan.table_id);
    }
  }
  let mut meta_map: HashMap<TableId, TableMeta> = HashMap::new();
  for table_id in table_id_li {
    if let Ok(meta) = ctx.table_meta(table_id) {
      meta_map.insert(table_id, meta);
    }
  }
  let lookup = |table_id: TableId, col_id: ColId| -> Option<anydb_plan::ExprTy> {
    let col = meta_map.get(&table_id)?.column(col_id)?;
    Some(anydb_plan::ExprTy {
      sql_type: col.pg_type,
      nullable: !col.not_null,
    })
  };
  let _ = prune_columns_narrow_filters(plan, &lookup);
}
