//! Sort-key probing and secondary-index candidate selection.

use anydb_plan::{
  StatsCatalogSpi,
  opt::{AccessPath, AccessProbe, DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, select_access_path},
};

use super::*;

struct SortProbe {
  col_li: Vec<ColId>,
  expr_root_li: Vec<ExprId>,
  key_li: Vec<IndexSortKey>,
  limit: Option<u32>,
}

#[derive(Clone, Copy)]
struct SortPair {
  col: Option<ColId>,
  expr: Option<ExprId>,
  desc: bool,
  nulls_first: bool,
  nullable: bool,
}

/// Adapts the scan sort keys to the shared optimizer's order probe.
///
/// Returns empty lists when the sort cannot be proven to follow an index key
/// order, so the optimizer never scores an index as ordered on a guess.
fn collect_sort_probe(ctx: &ScanHintCtx<'_>) -> SortProbe {
  let ScanHintCtx {
    plan,
    scan_id,
    pred_ctx,
    meta,
    projection,
    slot,
    now_micro,
    ..
  } = *ctx;
  let empty = || SortProbe {
    col_li: Vec::new(),
    expr_root_li: Vec::new(),
    key_li: Vec::new(),
    limit: None,
  };
  let mut slot_map: Vec<Option<usize>> = (0..projection.len()).map(Some).collect();
  let mut expr_identity = true;
  let mut expr_slot_map: Option<Vec<Option<ExprId>>> = None;
  let mut cur = scan_id;
  let mut matched: Option<Vec<SortPair>> = None;
  let mut limit_val: Option<u32> = None;
  loop {
    let consumer_li = node_consumer_li(plan, cur);
    let [next_id] = consumer_li.as_slice() else {
      break;
    };
    match plan.node(*next_id) {
      Some(PlanNode::Filter { .. }) => cur = *next_id,
      Some(PlanNode::Project { item_li, .. }) => {
        let Some(slice) = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
        else {
          return empty();
        };
        if slice.iter().any(|item| plan.expr_contains_srf(item.expr)) {
          return empty();
        }
        let mut next_map = Vec::with_capacity(slice.len());
        let mut next_expr = Vec::with_capacity(slice.len());
        for item in slice {
          let mapped = unwrap_same_family_slot(plan, item.expr)
            .and_then(|(s, _)| slot_map.get(s).copied().flatten());
          next_map.push(mapped);
          let expr = if let Some(prev) = expr_slot_map.as_ref() {
            unwrap_same_family_slot(plan, item.expr)
              .and_then(|(s, _)| prev.get(s).copied().flatten())
          } else {
            expr_identity.then_some(item.expr)
          };
          next_expr.push(expr);
        }
        slot_map = next_map;
        expr_identity = false;
        expr_slot_map = Some(next_expr);
        cur = *next_id;
      }
      Some(PlanNode::Sort { key_li, .. }) => {
        let Some(slice) = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          return empty();
        };
        if slice.is_empty() {
          return empty();
        }
        let mut pair_li = Vec::with_capacity(slice.len());
        for key in slice {
          let raw_slot = unwrap_same_family_slot(plan, key.expr).map(|(s, _)| s);
          let col = raw_slot
            .and_then(|raw_slot| slot_map.get(raw_slot).copied().flatten())
            .and_then(|scan_slot| projection.get(scan_slot).copied());
          let expr_root = if let Some(map) = expr_slot_map.as_ref() {
            raw_slot.and_then(|raw_slot| map.get(raw_slot).copied().flatten())
          } else if expr_identity {
            Some(key.expr)
          } else {
            None
          };
          let nullable = if let Some(cid) = col {
            let Some(col_meta) = meta.column(cid) else {
              return empty();
            };
            if !index_key_order_preserving(col_meta.pg_type) {
              return empty();
            }
            !(col_meta.not_null
              || pred_ctx.eq_li.iter().any(|(c, _)| *c == cid)
              || pred_ctx.range_li.iter().any(|(c, ..)| *c == cid))
          } else if let Some(root) = expr_root {
            let ty = plan.expr_ty(root);
            if !index_key_order_preserving(ty.sql_type) {
              return empty();
            }
            ty.nullable
          } else {
            true
          };
          pair_li.push(SortPair {
            col,
            expr: expr_root,
            desc: key.dir == SortDir::Desc,
            nulls_first: resolve_sort_nulls_first(key),
            nullable,
          });
        }
        matched = Some(pair_li);
        cur = *next_id;
      }
      Some(PlanNode::Limit {
        limit,
        offset,
        ties,
        ..
      }) => {
        if ties.is_none()
          && let Some(lim_expr) = limit
          && let Some(val) = eval_const_expr(plan, *lim_expr, slot, now_micro)
          && let Some(lim_i64) = datum_to_i64(&val)
          && lim_i64 >= 0
        {
          let off_i64 = match offset {
            Some(off_expr) => eval_const_expr(plan, *off_expr, slot, now_micro)
              .and_then(|v| datum_to_i64(&v))
              .unwrap_or(-1),
            None => 0,
          };
          if off_i64 >= 0
            && let Ok(total) = u32::try_from(lim_i64.saturating_add(off_i64))
          {
            limit_val = Some(total.max(1));
          }
        }
        break;
      }
      _ => break,
    }
  }
  let Some(pair_li) = matched else {
    return empty();
  };
  let col_li = if pair_li.iter().all(|pair| pair.col.is_some()) {
    pair_li.iter().filter_map(|pair| pair.col).collect()
  } else {
    Vec::new()
  };
  let key_li = if col_li.is_empty() {
    Vec::new()
  } else {
    pair_li
      .iter()
      .filter_map(|pair| {
        pair.col.map(|col_id| IndexSortKey {
          col_id,
          desc: pair.desc,
          nulls_first: pair.nulls_first,
          nullable: pair.nullable,
        })
      })
      .collect()
  };
  let expr_root_li = if pair_li.len() == 1 {
    pair_li[0].expr.into_iter().collect()
  } else {
    Vec::new()
  };
  SortProbe {
    col_li,
    expr_root_li,
    key_li,
    limit: limit_val,
  }
}

/// Default range selectivity when column statistics are unavailable.
const DEFAULT_RANGE_SELECTIVITY: f64 = 0.25;

fn estimate_scan_row_width(meta: &TableMeta, projection: &[ColId]) -> f64 {
  let mut width = 0.0_f64;
  for &col_id in projection {
    let ty = meta.column(col_id).map_or(SqlType::Int8, |c| c.pg_type);
    width += match ty {
      SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => 1.0,
      SqlType::Int2 | SqlType::Uint2 => 2.0,
      SqlType::Int4 | SqlType::Uint4 | SqlType::Float4 | SqlType::Date | SqlType::Oid => 4.0,
      SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float8
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Time => 8.0,
      SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid => 16.0,
      _ => 32.0,
    };
  }
  width.max(8.0)
}

fn estimate_access_selectivity(
  meta: &TableMeta,
  pred_li: &[IndexPredicate],
  expr_pred_li: &[IndexExprPredicate<'_>],
  limit: Option<u64>,
  table_row_cnt: f64,
  stats: Option<&dyn StatsCatalogSpi>,
) -> (f64, f64) {
  let rows = table_row_cnt.max(1.0);
  let mut sel = 1.0_f64;
  let mut corr = 0.0_f64;
  let mut saw_corr = false;

  for pred in pred_li {
    let col_stat = stats.and_then(|s| s.col_stat(meta.table_id, pred.col_id));
    if !saw_corr && let Some(st) = col_stat {
      corr = st.correlation;
      saw_corr = true;
    }
    let factor = match pred.class {
      PredClass::Eq => col_stat
        .and_then(|st| (st.ndv > 0).then_some(1.0 / (st.ndv as f64)))
        .unwrap_or(DEFAULT_POINT_SELECTIVITY),
      PredClass::Range => DEFAULT_RANGE_SELECTIVITY,
    };
    sel *= factor;
  }

  if pred_li.is_empty() && !expr_pred_li.is_empty() {
    sel = if expr_pred_li.iter().any(|p| p.class == PredClass::Eq) {
      DEFAULT_POINT_SELECTIVITY
    } else {
      DEFAULT_RANGE_SELECTIVITY
    };
  }

  if let Some(lim) = limit {
    let lim_sel = (lim.max(1) as f64) / rows;
    sel = sel.min(lim_sel);
  }

  (sel.clamp(1.0 / rows, 1.0), corr)
}

pub(in super::super) fn select_best_secondary_index_with_stats(
  ctx: &ScanHintCtx<'_>,
  _pk_hint: &RangeLimitHint,
  stats: Option<&dyn StatsCatalogSpi>,
) -> Option<SecondaryIndexPick> {
  let mut pred_li = Vec::with_capacity(ctx.pred_ctx.eq_li.len() + ctx.pred_ctx.range_li.len());
  for (col_id, _) in &ctx.pred_ctx.eq_li {
    pred_li.push(IndexPredicate::eq(*col_id));
  }
  for (col_id, ..) in &ctx.pred_ctx.range_li {
    pred_li.push(IndexPredicate::range(*col_id));
  }
  let adapt = collect_expr_adapt(ctx);
  let expr_pred_li: Vec<IndexExprPredicate> = adapt
    .bound_li
    .iter()
    .map(|entry| IndexExprPredicate {
      expr: expr_probe(ctx.plan.expr, ctx.projection, &adapt.param_li, entry.root),
      class: entry.class,
    })
    .collect();
  let conj_li: Vec<ExprProbe> = adapt
    .conj_root_li
    .iter()
    .map(|&root| expr_probe(ctx.plan.expr, ctx.projection, &adapt.param_li, root))
    .collect();
  let sort_probe = collect_sort_probe(ctx);
  let order_expr_li: Vec<ExprProbe> = sort_probe
    .expr_root_li
    .iter()
    .map(|&root| expr_probe(ctx.plan.expr, ctx.projection, &adapt.param_li, root))
    .collect();
  let probe = IndexProbe {
    pred_li: &pred_li,
    projection_li: ctx.projection,
    order_col_li: &sort_probe.col_li,
    used_slot_li: ctx.used_slot_li,
    expr_pred_li: &expr_pred_li,
    conj_li: &conj_li,
    order_expr_li: &order_expr_li,
    sort_key_li: &sort_probe.key_li,
  };
  let table_row_cnt = stats.map_or(DEFAULT_ROW_CNT, |s| s.table_row_cnt(ctx.meta.table_id));
  let (selectivity, correlation) = estimate_access_selectivity(
    ctx.meta,
    &pred_li,
    &expr_pred_li,
    sort_probe.limit.map(u64::from),
    table_row_cnt,
    stats,
  );
  let row_width = estimate_scan_row_width(ctx.meta, ctx.projection);
  let (path, choice_opt, _) = select_access_path(
    ctx.meta,
    &AccessProbe {
      probe,
      table_row_cnt,
      selectivity,
      correlation,
      row_width,
    },
  );
  if path == AccessPath::TableScan {
    return None;
  }
  let choice = choice_opt?;
  materialize_index_pick(ctx, choice.index, &adapt)
}
