//! `SYS_STATS` loading and join-order optimization bridge.

use core::fmt;
use std::rc::Rc;

use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_kv_spi::{KvErr, KvStore, KvTxn};
use anydb_plan::{
  StatsCatalog, StatsCatalogSpi,
  opt::{ColumnStat, ReorderReport, TableStat, fold::specialize_params},
  stats::TableSample,
};

use super::{prelude::*, *};
use crate::engine::CachedStatsEntry;

/// Only tables with a decoded cache miss can request extra column payloads.
struct PendingStats<'a> {
  meta: &'a TableMeta,
  key: Vec<u8>,
  raw: Vec<u8>,
  sample: TableSample,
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
fn kv_diag(err: KvErr) -> Box<PgDiag> {
  pg_error(anydb_cdc::kv_err_sqlstate(&err), err.to_string())
}

/// Loads persisted `ANALYZE` statistics from `SYS_STATS` into a query-local
/// view, reusing decoded per-table catalogs from the core-local cache.
///
/// A missing `SYS_STATS` row is normal and leaves default optimizer estimates;
/// a storage failure or malformed payload fails planning instead of silently
/// falling back. The latest table-level payload plus catalog table version is
/// the per-table statistics generation used to validate each cache entry.
pub(super) async fn load_stats_catalog<B: KvStore + Clone + 'static>(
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
  let stats_cache = ctx.engine.stats_cache();
  let lease_live = ctx.engine.is_node_lease_live();
  let mut loaded = LoadedStats::default();
  let mut misses = Vec::new();
  for meta in &meta_li {
    let key = stats_key(meta.org_id, meta.db_id, meta.phys_table_id, TABLE_STAT_COL);
    if lease_live
      && let Some(stats_opt) = stats_cache.get_if_version_fresh(&key, meta.table_version)
    {
      if let Some(stats) = stats_opt {
        loaded.table_catalog_map.insert(meta.table_id, stats);
      }
      continue;
    }
    misses.push((meta, key));
  }
  if misses.is_empty() {
    return Ok(loaded);
  }

  // Load from an independent snapshot instead of the user transaction so a
  // cached catalog never inherits an older isolation snapshot or its overlay.
  let generation = stats_cache.generation();
  let backend = ctx.engine.kv_backend();
  let deadline = ctx.budget.effective_deadline();
  let txn = backend.begin(deadline).await.map_err(kv_diag)?;
  let keys: Vec<_> = misses.iter().map(|(_, key)| key.as_slice()).collect();
  let raw_li = txn.batch_get(&keys, deadline).await.map_err(kv_diag)?;
  if raw_li.len() != misses.len() {
    return Err(internal("SYS_STATS batch_get response count mismatch"));
  }

  let mut pending = Vec::new();
  let mut missing_cols = Vec::new();
  let mut updates = Vec::new();
  for ((meta, key), raw) in misses.into_iter().zip(raw_li) {
    if let Some(stats_opt) = stats_cache.get_if_fresh(&key, meta.table_version, raw.as_deref()) {
      if let Some(stats) = stats_opt {
        loaded.table_catalog_map.insert(meta.table_id, stats);
      }
      continue;
    }
    let Some(raw) = raw else {
      updates.push((meta, key, None, None));
      continue;
    };
    let sample = TableSample::decode(&raw).map_err(|err| stats_payload_err(meta, err))?;
    for col in meta.column_li.iter().filter(|c| !c.dropped) {
      if !sample.contains(col.col_id) {
        let col_key = stats_key(
          meta.org_id,
          meta.db_id,
          meta.phys_table_id,
          i64::from(col.col_id.get()),
        );
        missing_cols.push((pending.len(), col.col_id, col_key));
      }
    }
    pending.push(PendingStats {
      meta,
      key,
      raw,
      sample,
    });
  }

  // Partial ANALYZE leaves untouched columns in their per-column rows.
  if !missing_cols.is_empty() {
    let keys: Vec<_> = missing_cols
      .iter()
      .map(|(_, _, key)| key.as_slice())
      .collect();
    let values = txn.batch_get(&keys, deadline).await.map_err(kv_diag)?;
    if values.len() != missing_cols.len() {
      return Err(internal(
        "SYS_STATS column batch_get response count mismatch",
      ));
    }
    for ((idx, id, _), value) in missing_cols.into_iter().zip(values) {
      if let Some(raw) = value {
        let entry = &mut pending[idx];
        entry
          .sample
          .merge_column(id, &raw)
          .map_err(|err| stats_payload_err(entry.meta, err))?;
      }
    }
  }
  txn.rollback().await.map_err(kv_diag)?;

  // Publish only after every table has decoded successfully.
  for PendingStats {
    meta,
    key,
    raw,
    sample,
  } in pending
  {
    let mut catalog = StatsCatalog::new();
    catalog
      .insert_sample(meta.table_id, Some(meta), sample)
      .map_err(|err| stats_payload_err(meta, err))?;
    let stats = Rc::new(catalog);
    loaded
      .table_catalog_map
      .insert(meta.table_id, Rc::clone(&stats));
    updates.push((meta, key, Some(raw), Some(stats)));
  }
  if generation != stats_cache.generation() {
    return Ok(loaded);
  }
  for (meta, key, raw, stats) in updates {
    stats_cache.insert(
      key,
      CachedStatsEntry {
        org_id: meta.org_id,
        db_id: meta.db_id,
        table_id: meta.table_id,
        phys_table_id: meta.phys_table_id,
        table_version: meta.table_version,
        raw,
        stats,
      },
    );
  }
  Ok(loaded)
}

/// Collects catalog descriptors for every table scanned in `plan`.
pub(super) fn collect_table_meta_map<B: KvStore + Clone + 'static>(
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
pub(super) fn optimize_plan_with_stats<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &mut PlanIr,
  params: &[OwnedDatum],
  stats: &LoadedStats,
  meta_map: &HashMap<TableId, TableMeta>,
) -> ReorderReport {
  if !stats.table_catalog_map.is_empty() {
    specialize_params(plan, params);
  }
  let report =
    OptimizerPipeline::optimize_full(plan, dialect_policy::<PgDialect>(), stats, Some(meta_map));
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
pub(super) async fn optimize_query_plan<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  params: &[OwnedDatum],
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
  let has_indexed_scan = meta_map.values().any(|meta| !meta.index_li.is_empty());
  if !has_join && !has_indexed_scan {
    if !has_logical {
      return Ok((plan_rc, ReorderReport::default(), None));
    }
    let mut opt_plan = (*plan_rc).clone();
    let changed = OptimizerPipeline::optimize_logical(&mut opt_plan, dialect_policy::<PgDialect>());
    return if changed {
      Ok((Rc::new(opt_plan), ReorderReport::default(), None))
    } else {
      Ok((plan_rc, ReorderReport::default(), None))
    };
  }
  let stats = load_stats_catalog(ctx, &plan_rc).await?;
  let mut opt_plan = (*plan_rc).clone();
  let report = optimize_plan_with_stats(ctx, &mut opt_plan, params, &stats, &meta_map);
  Ok((Rc::new(opt_plan), report, Some(Rc::new(stats))))
}

/// Trims predicate-only columns from filters produced by join reordering.
///
/// Reordering runs after the binder-time column prune, so a filter pushed to
/// the inner side of a join still exposes every column its predicate read.
/// Narrowing its output keeps those payload columns out of outer join hash
/// tables.
pub(super) fn narrow_after_reorder<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &mut PlanIr,
) {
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
