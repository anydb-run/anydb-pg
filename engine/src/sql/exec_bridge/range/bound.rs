//! Key-range bound construction and expression predicate adaptation.

use anydb_base::{next_key, prefix_end_or_empty};
use anydb_plan::{
  BoundValue,
  opt::keyrange::{ColumnRange, commute_comparison, comparison_column_range, prefix_key},
};
use hipstr::{LocalHipByt, LocalHipStr};

use super::*;

pub(in super::super) fn extract_pk_range_and_limit_ctx(ctx: &ScanHintCtx<'_>) -> RangeLimitHint {
  let Some(pk_key_li) = pk_col_li(ctx.meta) else {
    let limit = if !ctx.pred_ctx.crossed_join && ctx.pred_ctx.direct_pred_li.is_empty() {
      resolve_scan_order_limit(ctx, &[], 0).1
    } else {
      None
    };
    return RangeLimitHint {
      limit,
      ..RangeLimitHint::default()
    };
  };
  let mut bound = if let [single_pk] = pk_key_li {
    extract_single_pk_bound(ctx.meta, *single_pk, ctx.pred_ctx)
  } else {
    build_composite_key_bound(&[], pk_key_li, ctx.meta, ctx.pred_ctx, true)
  };
  // The shared optimizer proves a predicate unsatisfiable when it returns no
  // range while every conjunct was SARGable. A zero-row limit then skips the
  // storage scan instead of re-deriving the contradiction locally.
  if let Some(first_pk) = pk_key_li.first()
    && let Some(slot) = ctx.projection.iter().position(|col| col == first_pk)
    && let Ok(slot) = u32::try_from(slot)
  {
    for filter in &ctx.pred_ctx.direct_pred_li {
      if let Ok(pruned) =
        OptimizerPipeline::scan_range(ctx.plan, Some(*filter), slot, ctx.meta.scope_id)
        && pruned.full
        && pruned.range_li.is_empty()
      {
        return RangeLimitHint {
          limit: Some(0),
          ..RangeLimitHint::default()
        };
      }
    }
  }
  if bound.eq_prefix_len == 0
    && !bound.has_range
    && bound.range_li.is_empty()
    && let Some(range_li) = extract_or_pk_range_li(
      &OrRangeCtx {
        target: PredTarget {
          plan: ctx.plan,
          meta: ctx.meta,
          projection: Some(ctx.projection),
          slot: ctx.slot,
          now_micro: ctx.now_micro,
        },
        pk_key_li,
        base_ctx: ctx.pred_ctx,
      },
      &ctx.pred_ctx.direct_pred_li,
    )
  {
    bound.range_li = range_li;
    bound.has_range = true;
    bound.every_bound_exact = false;
  }
  let covered_len = (bound.eq_prefix_len + usize::from(bound.has_range)).min(pk_key_li.len());
  let all_exact = bound.every_bound_exact
    && conjuncts_all_covered_by_key(ctx, pk_key_li, covered_len, !bound.range_li.is_empty());
  let (reverse, limit_opt, matches_sort) = if !ctx.pred_ctx.crossed_join {
    resolve_scan_order_limit(ctx, pk_key_li, bound.eq_prefix_len.min(pk_key_li.len()))
  } else {
    (false, None, false)
  };
  let limit = if all_exact { limit_opt } else { None };
  RangeLimitHint {
    start: bound.start,
    stop: bound.stop,
    range_li: bound.range_li,
    limit,
    reverse,
    eq_prefix_len: bound.eq_prefix_len,
    has_range: bound.has_range,
    matches_sort,
  }
}

pub(in super::super) struct ExprBoundEntry {
  pub(in super::super) root: ExprId,
  pub(in super::super) expr_ty: SqlType,
  pub(in super::super) class: PredClass,
  pub(in super::super) op: BinaryOp,
  pub(in super::super) val: OwnedDatum,
}

pub(in super::super) struct ExprAdapt {
  pub(in super::super) param_li: Vec<Option<OwnedDatum>>,
  pub(in super::super) conj_root_li: Vec<ExprId>,
  pub(in super::super) bound_li: Vec<ExprBoundEntry>,
}

fn query_param_li(plan: &PlanRef<'_>) -> Vec<Option<OwnedDatum>> {
  plan
    .slot_li
    .iter()
    .map(|slot| match slot {
      Slot::Literal(BoundValue::Text(text)) => {
        Some(OwnedDatum::Text(LocalHipStr::from(text.as_str())))
      }
      Slot::Literal(BoundValue::Bytea(raw)) => {
        Some(OwnedDatum::Bytea(LocalHipByt::from(raw.as_slice())))
      }
      _ => None,
    })
    .collect()
}

pub(in super::super) fn expr_probe<'a>(
  ir: ExprIr<'a>,
  slot_col_li: &'a [ColId],
  param_li: &'a [Option<OwnedDatum>],
  root: ExprId,
) -> ExprProbe<'a> {
  ExprProbe {
    ir,
    root,
    slot_col_li,
    param_li,
  }
}

pub(in super::super) fn collect_expr_adapt_for(
  plan: &PlanRef<'_>,
  pred_ctx: &ScanPredContext,
  _slot_col_li: &[ColId],
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> ExprAdapt {
  let param_li = query_param_li(plan);
  let mut conj_root_li = Vec::new();
  let mut bound_li = Vec::new();
  if pred_ctx.crossed_join {
    return ExprAdapt {
      param_li,
      conj_root_li,
      bound_li,
    };
  }
  for expr in collect_conjunct_li(&plan.expr, &pred_ctx.direct_pred_li) {
    conj_root_li.push(expr);
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(expr) else {
      continue;
    };
    let (expr_root, val_expr, norm_op) = if expr_is_const(plan, *right) {
      (*left, *right, *op)
    } else if expr_is_const(plan, *left) {
      let Some(norm_op) = commute_comparison(*op) else {
        continue;
      };
      (*right, *left, norm_op)
    } else {
      continue;
    };
    let class = match norm_op {
      BinaryOp::Eq => PredClass::Eq,
      BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt => PredClass::Range,
      _ => continue,
    };
    let Some(val) = eval_const_expr(plan, val_expr, slot, now_micro) else {
      continue;
    };
    if val.is_null() {
      continue;
    }
    let expr_ty = plan.expr_ty(expr_root).sql_type;
    bound_li.push(ExprBoundEntry {
      root: expr_root,
      expr_ty,
      class,
      op: norm_op,
      val,
    });
  }
  ExprAdapt {
    param_li,
    conj_root_li,
    bound_li,
  }
}

pub(super) fn collect_expr_adapt(ctx: &ScanHintCtx<'_>) -> ExprAdapt {
  collect_expr_adapt_for(
    ctx.plan,
    ctx.pred_ctx,
    ctx.projection,
    ctx.slot,
    ctx.now_micro,
  )
}

type ExprKeySpan = (Vec<u8>, Vec<u8>);

pub(in super::super) fn build_expr_key_bound(
  base_prefix: &[u8],
  entry: &ExprBoundEntry,
) -> Option<ExprKeySpan> {
  if entry.op != BinaryOp::Eq && !index_key_order_preserving(entry.expr_ty) {
    return None;
  }
  let mut col_key = IndexKeyBuf::new();
  anydb_exec::encode_pk_col_bytes(&entry.val, entry.expr_ty, &mut col_key)?;
  let ColumnRange::Bounds { begin, end } =
    comparison_column_range(entry.expr_ty, &col_key, entry.op)?
  else {
    return None;
  };
  let base_start = base_prefix.to_vec();
  let base_stop = if base_prefix.is_empty() {
    Vec::new()
  } else {
    prefix_end_or_empty(base_prefix)
  };
  let start = match begin {
    KeyBound::Unbounded => base_start,
    KeyBound::Included(key) => prefix_key(base_prefix, &key),
    KeyBound::Excluded(key) => next_key(&prefix_key(base_prefix, &key)),
  };
  let stop = match end {
    KeyBound::Unbounded => base_stop,
    KeyBound::Excluded(key) => prefix_key(base_prefix, &key),
    KeyBound::Included(key) => next_key(&prefix_key(base_prefix, &key)),
  };
  Some((start, stop))
}

pub(super) fn materialize_index_pick(
  ctx: &ScanHintCtx<'_>,
  index: &IndexMeta,
  adapt: &ExprAdapt,
) -> Option<SecondaryIndexPick> {
  let base_prefix = index_prefix(ctx.meta.phys_table_id, index.index_id, ctx.meta.scope_id).ok()?;
  if index.expr_raw.is_some() {
    let entry = adapt.bound_li.iter().find(|entry| {
      let probe = expr_probe(ctx.plan.expr, ctx.projection, &adapt.param_li, entry.root);
      index_expression_matches(index, ctx.meta, &probe)
    });
    let (start, stop) = match entry {
      Some(entry) => build_expr_key_bound(&base_prefix, entry)?,
      None => (base_prefix.clone(), prefix_end_or_empty(&base_prefix)),
    };
    return Some(SecondaryIndexPick {
      index: index.clone(),
      start,
      stop,
      reverse: false,
      limit: None,
    });
  }
  let bound = build_composite_key_bound(
    &base_prefix,
    &index.key_col_li,
    ctx.meta,
    ctx.pred_ctx,
    false,
  );
  let covered_len =
    (bound.eq_prefix_len + usize::from(bound.has_range)).min(index.key_col_li.len());
  let all_exact = bound.every_bound_exact
    && !bound.upper_only_nullable
    && bound.range_li.is_empty()
    && conjuncts_all_covered_by_key(ctx, &index.key_col_li, covered_len, false);
  // The physical index path orders by its key columns followed by the
  // primary-key handle tail, so order pushdown must match the same sequence
  // the plan advertises for this index.
  let order_col_li =
    index_order_col_li(ctx.meta, index).unwrap_or_else(|| index.key_col_li.clone());
  let (reverse, limit_opt, _matches_sort) = if !ctx.pred_ctx.crossed_join {
    resolve_scan_order_limit(
      ctx,
      &order_col_li,
      bound.eq_prefix_len.min(index.key_col_li.len()),
    )
  } else {
    (false, None, false)
  };
  Some(SecondaryIndexPick {
    index: index.clone(),
    start: bound.start.unwrap_or(base_prefix),
    stop: bound.stop.unwrap_or_default(),
    reverse,
    limit: if all_exact { limit_opt } else { None },
  })
}
