//! Per-leaf splitter context derived from the catalog.

use core::ops::Range;

use anydb_base::OwnedDatum;
use anydb_catalog::TableMeta;
use anydb_expr::ColumnHint;
use anydb_kv::KvClient;
use anydb_plan::{
  column_hint,
  ir::{IndexScanNode, ScanNode},
};

use super::*;

/// Builds the splitter context of one join leaf from the scan it contains.
pub(super) fn build_splitter_ctx_for_leaf<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  root: PlanId,
  param_value_li: &[OwnedDatum],
) -> SplitterCtx {
  let mut out = SplitterCtx {
    cop_cache: ctx.engine.backend.copr_cache_enabled(),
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
        if let Ok(meta) = ctx.table_meta(scan.table_id) {
          out.tier_policy = meta.tier_policy;
          out.index_meta = meta.index_li.first().cloned();
          out.col_hint_li = scan_col_hint_li(plan, scan, &meta);
        }
        break;
      }
      Some(PlanNode::IndexScan(scan)) => {
        if let Ok(meta) = ctx.table_meta(scan.table_id) {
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
