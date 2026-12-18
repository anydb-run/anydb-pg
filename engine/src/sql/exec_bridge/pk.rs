//! Primary-key point and range extraction.

use anydb_plan::opt::index::{ExprProbe, IndexExprPredicate, index_expression_matches};

use super::{
  prelude::*,
  range::{build_expr_key_bound, collect_expr_adapt_for, expr_probe},
  *,
};

/// Table metadata, projection and statement timestamp for point-key extraction.
pub(super) struct PkPointCtx<'a> {
  pub(super) meta: &'a TableMeta,
  pub(super) projection: Option<&'a [ColId]>,
  pub(super) now_micro: Option<i64>,
}

pub(super) struct PkBranchCtx<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) meta: &'a TableMeta,
  pub(super) projection: Option<&'a [ColId]>,
  pub(super) slot: &'a SlotValue,
  pub(super) pk_li: &'a [ColId],
  pub(super) now_micro: Option<i64>,
}

pub(super) fn collect_pk_handle_branch_li(
  ctx: &PkBranchCtx<'_>,
  pred_li: &[ExprId],
  prefix_eq_li: &[(ColId, OwnedDatum)],
  out_li: &mut Vec<Handle>,
) -> bool {
  let PkBranchCtx {
    plan,
    meta,
    projection,
    slot,
    pk_li,
    now_micro,
  } = *ctx;
  let mut eq_li = prefix_eq_li.to_vec();
  let mut or_li = Vec::new();
  for expr in collect_conjunct_li(&plan.expr, pred_li) {
    if matches!(plan.expr.node(expr), Some(ExprNode::Or(..))) {
      or_li.push(expr);
      continue;
    }
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr)
    else {
      continue;
    };
    let (cid, val_expr) = if let Some(cid) = unwrap_same_family_col(plan, *left, meta, projection) {
      (cid, *right)
    } else if let Some(cid) = unwrap_same_family_col(plan, *right, meta, projection) {
      (cid, *left)
    } else {
      continue;
    };
    if !pk_li.contains(&cid)
      || eq_li.iter().any(|(existing, _)| *existing == cid)
      || !expr_is_const(plan, val_expr)
    {
      continue;
    }
    let Some(val) = eval_const_expr(plan, val_expr, slot, now_micro) else {
      continue;
    };
    if !val.is_null() {
      eq_li.push((cid, val));
    }
  }
  let eq_pred_li: Vec<IndexPredicate> = eq_li
    .iter()
    .map(|(col_id, _)| IndexPredicate::eq(*col_id))
    .collect();
  if OptimizerPipeline::pk_point_col_li(meta, &eq_pred_li).is_some() {
    if out_li.len() >= MAX_POINT_GET_KEY_CNT {
      return false;
    }
    let Some(handle) = encode_pk_handle(meta, &eq_li) else {
      return false;
    };
    out_li.push(handle);
    return true;
  }
  for or_expr in or_li {
    let branch_li = collect_disjunct_li(&plan.expr, or_expr);
    let mut local_li = Vec::with_capacity(branch_li.len());
    let mut ok = !branch_li.is_empty();
    for branch in branch_li {
      if !collect_pk_handle_branch_li(ctx, &[branch], &eq_li, &mut local_li)
        || out_li.len().saturating_add(local_li.len()) > MAX_POINT_GET_KEY_CNT
      {
        ok = false;
        break;
      }
    }
    if ok {
      out_li.extend(local_li);
      return true;
    }
  }
  false
}

/// Extracts exact single-column or composite primary-key [`Handle`]s from `AND`/`OR` PK equalities.
pub(crate) fn extract_pk_point_handle_li(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  meta: &TableMeta,
  projection: Option<&[ColId]>,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<Vec<Handle>> {
  let point_ctx = PkPointCtx {
    meta,
    projection,
    now_micro,
  };
  extract_pk_point_handle_li_with_prefix(plan, pred_li, &point_ctx, slot, &[])
}

pub(super) fn extract_pk_point_handle_li_with_prefix(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  point_ctx: &PkPointCtx<'_>,
  slot: &SlotValue,
  prefix_eq_li: &[(ColId, OwnedDatum)],
) -> Option<Vec<Handle>> {
  let PkPointCtx {
    meta,
    projection,
    now_micro,
  } = *point_ctx;
  let pk_li = pk_col_li(meta)?;
  let ctx = PkBranchCtx {
    plan,
    meta,
    projection,
    slot,
    pk_li,
    now_micro,
  };
  let filtered_prefix: Vec<(ColId, OwnedDatum)> = prefix_eq_li
    .iter()
    .filter(|(cid, _)| pk_li.contains(cid))
    .cloned()
    .collect();
  // A prefix that already pins every primary-key column is a point lookup by
  // construction; ask the shared optimizer so the local extractor and the
  // planner agree on what a composite point key is.
  let prefix_pred_li: Vec<IndexPredicate> = filtered_prefix
    .iter()
    .map(|(col_id, _)| IndexPredicate::eq(*col_id))
    .collect();
  if OptimizerPipeline::pk_point_col_li(meta, &prefix_pred_li).is_some()
    && let Some(handle) = encode_pk_handle(meta, &filtered_prefix)
  {
    return Some(vec![handle]);
  }
  let mut handle_li = Vec::new();
  if !collect_pk_handle_branch_li(&ctx, pred_li, &filtered_prefix, &mut handle_li)
    || handle_li.is_empty()
  {
    return None;
  }
  if handle_li.len() > 1 {
    let mut seen = HashSet::with_capacity(handle_li.len());
    handle_li.retain(|handle| seen.insert(handle.clone()));
  }
  Some(handle_li)
}

pub(super) struct PredTarget<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) meta: &'a TableMeta,
  pub(super) projection: Option<&'a [ColId]>,
  pub(super) slot: &'a SlotValue,
  pub(super) now_micro: Option<i64>,
}

pub(super) struct OrRangeCtx<'a> {
  pub(super) target: PredTarget<'a>,
  pub(super) pk_key_li: &'a [ColId],
  pub(super) base_ctx: &'a ScanPredContext,
}

pub(super) fn merge_key_range_li(mut range_li: TableRangeLi) -> TableRangeLi {
  range_li.retain(|(start, stop)| match (start, stop) {
    (Some(s), Some(e)) => s < e,
    _ => true,
  });
  range_li.sort_by(|(sa, ea), (sb, eb)| {
    sa.cmp(sb).then_with(|| match (ea, eb) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Greater,
      (Some(_), None) => Ordering::Less,
      (Some(a), Some(b)) => a.cmp(b),
    })
  });
  let mut merged: TableRangeLi = Vec::with_capacity(range_li.len());
  for (start, stop) in range_li {
    if let Some((_, prev_stop)) = merged.last_mut() {
      let overlap = match (prev_stop.as_ref(), start.as_ref()) {
        (None, _) | (Some(_), None) => true,
        (Some(ps), Some(s)) => s.as_slice() <= ps.as_slice(),
      };
      if overlap {
        *prev_stop = match (prev_stop.take(), stop) {
          (None, _) | (_, None) => None,
          (Some(ps), Some(e)) => Some(if ps >= e { ps } else { e }),
        };
        continue;
      }
    }
    merged.push((start, stop));
  }
  merged
}

pub(super) fn collect_binary_pred_into(
  target: &PredTarget<'_>,
  root_expr: ExprId,
  eq_li: &mut Vec<(ColId, OwnedDatum)>,
  range_li: &mut Vec<(ColId, BinaryOp, OwnedDatum)>,
) -> bool {
  let PredTarget {
    plan,
    meta,
    projection,
    slot,
    now_micro,
  } = *target;
  for expr in collect_conjunct_li(&plan.expr, &[root_expr]) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(expr) else {
      continue;
    };
    let (norm_op, cid, val_expr) =
      if let Some(cid) = unwrap_same_family_col(plan, *left, meta, projection) {
        (*op, cid, *right)
      } else if let Some(cid) = unwrap_same_family_col(plan, *right, meta, projection) {
        (flip_range_op(*op), cid, *left)
      } else {
        continue;
      };
    if !matches!(
      norm_op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) || !expr_is_const(plan, val_expr)
    {
      continue;
    }
    let Some(val) = eval_const_expr(plan, val_expr, slot, now_micro) else {
      continue;
    };
    if val.is_null() {
      return false;
    }
    if norm_op == BinaryOp::Eq {
      if !eq_li.iter().any(|(existing, _)| *existing == cid) {
        eq_li.push((cid, val));
      }
    } else {
      range_li.push((cid, norm_op, val));
    }
  }
  true
}

pub(super) fn extract_or_pk_range_li(
  ctx: &OrRangeCtx<'_>,
  pred_li: &[ExprId],
) -> Option<TableRangeLi> {
  for expr in collect_conjunct_li(&ctx.target.plan.expr, pred_li) {
    let Some(ExprNode::Or(..)) = ctx.target.plan.expr.node(expr) else {
      continue;
    };
    let branch_li = collect_disjunct_li(&ctx.target.plan.expr, expr);
    if branch_li.is_empty() {
      continue;
    }
    let mut raw_range_li: TableRangeLi = Vec::with_capacity(branch_li.len());
    let mut bounded = true;
    for branch in branch_li {
      let mut eq_li = ctx.base_ctx.eq_li.clone();
      let mut range_li = ctx.base_ctx.range_li.clone();
      if !collect_binary_pred_into(&ctx.target, branch, &mut eq_li, &mut range_li) {
        // An equality/range against NULL makes this OR branch unsatisfiable.
        continue;
      }
      let branch_ctx = ScanPredContext {
        eq_li,
        range_li,
        in_eq_li: Vec::new(),
        direct_pred_li: Vec::new(),
        crossed_join: ctx.base_ctx.crossed_join,
      };
      let bound = if let [single_pk] = ctx.pk_key_li {
        extract_single_pk_bound(ctx.target.meta, *single_pk, &branch_ctx)
      } else {
        build_composite_key_bound(&[], ctx.pk_key_li, ctx.target.meta, &branch_ctx, true)
      };
      if !bound.range_li.is_empty() {
        raw_range_li.extend(bound.range_li);
      } else if bound.start.is_some() || bound.stop.is_some() {
        raw_range_li.push((bound.start, bound.stop));
      } else {
        bounded = false;
        break;
      }
      if raw_range_li.len() > MAX_POINT_GET_KEY_CNT {
        bounded = false;
        break;
      }
    }
    if bounded && !raw_range_li.is_empty() {
      let merged = merge_key_range_li(raw_range_li);
      if !merged.is_empty() {
        return Some(merged);
      }
    }
  }
  None
}

pub(super) fn collect_dml_pred_ctx(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> ScanPredContext {
  let mut eq_li = Vec::new();
  let mut range_li = Vec::new();
  let target = PredTarget {
    plan,
    meta,
    projection: None,
    slot,
    now_micro,
  };
  collect_binary_pred_into(&target, filter, &mut eq_li, &mut range_li);
  ScanPredContext {
    eq_li,
    range_li,
    in_eq_li: Vec::new(),
    direct_pred_li: vec![filter],
    crossed_join: false,
  }
}

pub(crate) fn extract_dml_pk_range_li(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<TableRangeLi> {
  let pk_key_li = pk_col_li(meta)?;
  let pred_ctx = collect_dml_pred_ctx(plan, filter, meta, slot, now_micro);
  let bound = if let [single_pk] = pk_key_li {
    extract_single_pk_bound(meta, *single_pk, &pred_ctx)
  } else {
    build_composite_key_bound(&[], pk_key_li, meta, &pred_ctx, true)
  };
  if !bound.range_li.is_empty() {
    let merged = merge_key_range_li(bound.range_li);
    return (!merged.is_empty()).then_some(merged);
  }
  if bound.start.is_some() || bound.stop.is_some() {
    return Some(vec![(bound.start, bound.stop)]);
  }
  extract_or_pk_range_li(
    &OrRangeCtx {
      target: PredTarget {
        plan,
        meta,
        projection: None,
        slot,
        now_micro,
      },
      pk_key_li,
      base_ctx: &pred_ctx,
    },
    &[filter],
  )
}

/// Selects the secondary index scan of one DML target.
///
/// `meta` resolves the filter slots and owns the logical index list, while
/// `phys_meta` is the physical leaf that stores the entries. A single-leaf
/// partitioned target therefore encodes the child prefix and the child index
/// identifier instead of scanning the empty parent index range.
pub(crate) fn select_dml_secondary_index(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  phys_meta: &TableMeta,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<DmlSecondaryIndex> {
  let pred_ctx = collect_dml_pred_ctx(plan, filter, meta, slot, now_micro);
  let mut pred_li = Vec::with_capacity(pred_ctx.eq_li.len() + pred_ctx.range_li.len());
  for (col_id, _) in &pred_ctx.eq_li {
    pred_li.push(IndexPredicate::eq(*col_id));
  }
  for (col_id, ..) in &pred_ctx.range_li {
    pred_li.push(IndexPredicate::range(*col_id));
  }
  let slot_col_li: Vec<ColId> = meta
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect();
  let adapt = collect_expr_adapt_for(plan, &pred_ctx, &slot_col_li, slot, now_micro);
  let expr_pred_li: Vec<IndexExprPredicate> = adapt
    .bound_li
    .iter()
    .map(|entry| IndexExprPredicate {
      expr: expr_probe(plan.expr, &slot_col_li, &adapt.param_li, entry.root),
      class: entry.class,
    })
    .collect();
  let conj_li: Vec<ExprProbe> = adapt
    .conj_root_li
    .iter()
    .map(|&root| expr_probe(plan.expr, &slot_col_li, &adapt.param_li, root))
    .collect();
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: &[],
    order_col_li: &[],
    used_slot_li: None,
    expr_pred_li: &expr_pred_li,
    conj_li: &conj_li,
    order_expr_li: &[],
    sort_key_li: &[],
  };
  let mut candidate_meta = meta.clone();
  candidate_meta
    .index_li
    .retain(|index| physical_index(phys_meta, meta, index).is_some());
  let choice = OptimizerPipeline::select_index(&candidate_meta, &probe)?;
  let score: DmlIndexScore = (choice.eq_prefix_len, choice.range_after_prefix);
  if score == (0, false) {
    return None;
  }
  let index_id = choice.index.index_id;
  let expr_selected = choice.index.expr_raw.is_some();
  let logical_index = meta
    .index_li
    .iter()
    .find(|index| index.index_id == index_id)?;
  let phys_index = physical_index(phys_meta, meta, logical_index)?;
  let base_prefix = index_prefix(
    phys_meta.phys_table_id,
    phys_index.index_id,
    phys_meta.scope_id,
  )
  .ok()?;
  if expr_selected {
    let entry = adapt.bound_li.iter().find(|entry| {
      let probe = expr_probe(plan.expr, &slot_col_li, &adapt.param_li, entry.root);
      index_expression_matches(logical_index, meta, &probe)
    })?;
    let (start, stop) = build_expr_key_bound(&base_prefix, entry)?;
    return Some(DmlSecondaryIndex {
      index: phys_index,
      start,
      stop,
    });
  }
  let key_col_li = logical_key_col_li(phys_meta, &phys_index, meta)?;
  let bound = build_composite_key_bound(&base_prefix, &key_col_li, meta, &pred_ctx, false);
  Some(DmlSecondaryIndex {
    index: phys_index,
    start: bound.start.unwrap_or(base_prefix),
    stop: bound.stop.unwrap_or_default(),
  })
}

/// Resolves the index a physical leaf maintains for one logical index.
///
/// A leaf that does not maintain the index yields `None`, so the caller keeps
/// the safe full scan instead of probing a physical prefix with no entry.
fn physical_index(
  phys_meta: &TableMeta,
  logical: &TableMeta,
  index: &IndexMeta,
) -> Option<IndexMeta> {
  if phys_meta.table_id == logical.table_id {
    return Some(index.clone());
  }
  phys_meta
    .index_li
    .iter()
    .find(|candidate| candidate.index_id == index.index_id)
    .or_else(|| {
      phys_meta.index_li.iter().find(|candidate| {
        candidate
          .name
          .as_str()
          .eq_ignore_ascii_case(index.name.as_str())
      })
    })
    .cloned()
}

/// Maps the key columns of a physical index back into the logical table order.
fn logical_key_col_li(
  phys_meta: &TableMeta,
  phys_index: &IndexMeta,
  logical: &TableMeta,
) -> Option<Vec<ColId>> {
  if phys_meta.table_id == logical.table_id {
    return Some(phys_index.key_col_li.clone());
  }
  let mut out = Vec::with_capacity(phys_index.key_col_li.len());
  for col_id in &phys_index.key_col_li {
    let name = phys_meta.column(*col_id)?.name.as_str();
    let mapped = logical
      .column_li
      .iter()
      .find(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name))?;
    out.push(mapped.col_id);
  }
  Some(out)
}
