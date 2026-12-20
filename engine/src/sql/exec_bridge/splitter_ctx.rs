//! Per-leaf splitter context derived from the catalog.

use core::ops::Range;

use anydb_base::{ColId, HandleKind, OwnedDatum};
use anydb_catalog::{ColumnMeta, ConstraintKind, TableMeta};
use anydb_expr::ColumnHint;
use anydb_kv::KvClient;
use anydb_plan::{
  column_hint,
  ir::{IndexScanNode, ScanNode},
  numeric_bounds,
  opt::SCOPE_COL_ID,
};
use anydb_tuple::{encode_tikv_column_default, is_tikv_table_scan_wire};

use super::*;

/// Builds the splitter context of one leaf from the scan it contains using a
/// catalog metadata lookup closure.
pub(super) fn build_splitter_ctx_from_lookup(
  plan: &PlanRef<'_>,
  root: PlanId,
  param_value_li: &[OwnedDatum],
  cop_cache: bool,
  lookup: impl Fn(TableId) -> Option<TableMeta>,
) -> SplitterCtx {
  let mut out = SplitterCtx {
    cop_cache,
    param_value_li: param_value_li.to_vec(),
    ..SplitterCtx::default()
  };
  let mut seen = vec![false; plan.node_li.len()];
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(slot) = seen.get_mut(id.index()) else {
      continue;
    };
    if *slot {
      continue;
    }
    *slot = true;
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if let Some(meta) = lookup(scan.table_id) {
          out.tier_policy = meta.tier_policy;
          // A base-table scan carries no secondary index metadata.
          out.index_meta = None;
          out.col_hint_li = scan_col_hint_li(plan, scan, &meta);
          out.table_scan_pushdown_ok = table_scan_pushdown_ok(plan, scan, &meta);
        }
        break;
      }
      Some(PlanNode::IndexScan(scan)) => {
        if let Some(meta) = lookup(scan.table_id) {
          out.tier_policy = meta.tier_policy;
          out.index_meta = meta
            .index_li
            .iter()
            .find(|index| index.index_id == scan.index_id)
            .cloned();
          out.col_hint_li = index_scan_col_hint_li(plan, scan, &meta);
        }
        break;
      }
      Some(node) => push_child_plan_id_li(node, &mut stack),
      None => {}
    }
  }
  out
}

/// Builds the splitter context of one leaf from the scan it contains.
pub(super) fn build_splitter_ctx_for_leaf<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  root: PlanId,
  param_value_li: &[OwnedDatum],
) -> SplitterCtx {
  build_splitter_ctx_from_lookup(
    plan,
    root,
    param_value_li,
    ctx.engine.backend.copr_cache_enabled(),
    |table_id| ctx.table_meta(table_id).ok(),
  )
}

/// Whether a base table scan's columns and historical defaults match TiKV's
/// Row v2 and `ColumnInfo.default_val` wire contract.
pub(super) fn table_scan_pushdown_ok(
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  meta: &TableMeta,
) -> bool {
  let Some(col_ref_li) = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)
  else {
    return false;
  };
  if col_ref_li.is_empty() {
    if matches!(meta.try_handle_kind(), Ok(HandleKind::IntHandle)) {
      return true;
    }
    return scan_fallback_wire_ok(meta);
  }
  col_ref_li.iter().all(|&col_id| {
    col_id == SCOPE_COL_ID || meta.column(col_id).is_some_and(column_wire_ok)
  })
}

/// Whether a zero-column scan on a non-int-handle table has a pushable live
/// fallback column matching `compile::dag::scan_fallback_col`.
fn scan_fallback_wire_ok(table: &TableMeta) -> bool {
  let live_ok = |col_id: ColId| table.column(col_id).is_some_and(column_wire_ok);
  table
    .constraint_li
    .iter()
    .filter(|constraint| {
      matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    })
    .find_map(|constraint| constraint.col_li.first().copied())
    .is_some_and(live_ok)
    || table.column_li.iter().any(column_wire_ok)
}

/// Whether one catalog column and its `missing_val` encode cleanly for TiKV.
fn column_wire_ok(column: &ColumnMeta) -> bool {
  if column.dropped {
    return false;
  }
  let (prec, scale) = if column.pg_type == SqlType::Numeric {
    numeric_bounds(column.typmod).unzip()
  } else {
    (None, None)
  };
  let numeric_finite = !column.has_non_finite_numeric;
  is_tikv_table_scan_wire(column.pg_type, prec, scale, numeric_finite)
    && column.missing_val.as_ref().is_none_or(|datum| {
      encode_tikv_column_default(column.pg_type, prec, scale, numeric_finite, datum).is_some()
    })
}

/// Column hints of one scan, indexed by its output row slot.
fn scan_col_hint_li(plan: &PlanRef<'_>, scan: &ScanNode, meta: &TableMeta) -> Vec<ColumnHint> {
  scan_col_li(plan, scan.col_li.clone(), meta)
}

/// Column hints of an index scan, indexed by its output row slot.
fn index_scan_col_hint_li(
  plan: &PlanRef<'_>,
  scan: &IndexScanNode,
  meta: &TableMeta,
) -> Vec<ColumnHint> {
  scan_col_li(plan, scan.col_li.clone(), meta)
}

/// Maps one scan column range onto declared column facts.
fn scan_col_li(plan: &PlanRef<'_>, col_li: Range<u32>, meta: &TableMeta) -> Vec<ColumnHint> {
  let Some(col_ref_li) = plan
    .col_ref_li
    .get(col_li.start as usize..col_li.end as usize)
  else {
    return Vec::new();
  };
  col_ref_li
    .iter()
    .map(|col_id| {
      meta
        .column(*col_id)
        .map_or_else(|| ColumnHint::new(SqlType::Unknown), column_hint)
    })
    .collect()
}

/// Appends the plan inputs of one node so a leaf walk can descend through it.
fn push_child_plan_id_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(window) => out.push(window.input),
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    _ => {}
  }
}
