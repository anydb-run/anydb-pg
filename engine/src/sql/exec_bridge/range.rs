//! Key range bounds and secondary-index selection.

use anydb_base::{next_key, strinc};
use anydb_index::index_key_order_preserving;
use anydb_plan::{
  SortKey,
  opt::{
    index::{
      ExprProbe, IndexExprPredicate, IndexPredicate, IndexProbe, IndexSortKey, PredClass,
      index_expression_matches,
    },
    keyrange::{ColumnRange, comparison_column_range, key_successor, prefix_key},
    order::index_order_col_li,
  },
};
use anydb_sql_ir::NullOrder;

use super::{prelude::*, *};

mod bound;
mod prune;
mod sort;

pub(super) use bound::{
  build_expr_key_bound, collect_expr_adapt_for, expr_probe, extract_pk_range_and_limit_ctx,
};
use bound::{collect_expr_adapt, materialize_index_pick};
pub(super) use prune::prune_partition_phys_li;
pub(super) use sort::select_best_secondary_index_with_stats;

#[derive(Default)]
pub(super) struct RangeLimitHint {
  pub(super) start: Option<Vec<u8>>,
  pub(super) stop: Option<Vec<u8>>,
  pub(super) range_li: TableRangeLi,
  pub(super) limit: Option<u32>,
  pub(super) reverse: bool,
}

pub(super) struct SecondaryIndexPick {
  pub(super) index: IndexMeta,
  pub(super) start: Vec<u8>,
  pub(super) stop: Vec<u8>,
  pub(super) reverse: bool,
  pub(super) limit: Option<u32>,
}

pub(crate) struct DmlSecondaryIndex {
  pub index: IndexMeta,
  pub start: Vec<u8>,
  pub stop: Vec<u8>,
}

pub(super) fn datum_to_i64(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

pub(super) fn node_consumer_li(plan: &PlanRef<'_>, target: PlanId) -> Vec<PlanId> {
  let mut out = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == target,
      PlanNode::Aggregate(agg) => agg.input == target,
      PlanNode::Window(win) => win.input == target,
      PlanNode::Join(join) => join.left == target || join.right == target,
      PlanNode::SetOp { left, right, .. } => *left == target || *right == target,
      _ => false,
    };
    if uses && let Ok(idx_u32) = u32::try_from(idx) {
      out.push(PlanId(idx_u32));
    }
  }
  out
}

pub(super) struct ScanHintCtx<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) scan_id: PlanId,
  pub(super) pred_ctx: &'a ScanPredContext,
  pub(super) meta: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) used_slot_li: Option<&'a [usize]>,
  pub(super) slot: &'a SlotValue,
  /// Statement timestamp shared with the scan predicate collection.
  pub(super) now_micro: Option<i64>,
}

pub(super) type DmlIndexScore = (usize, bool);

/// Whether any expression node in the subtree rooted at `root` is set-returning.
fn expr_has_srf(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if plan.is_set_returning(id) {
      return true;
    }
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      _ => {}
    }
  }
  false
}

fn resolve_sort_nulls_first(key: &SortKey) -> bool {
  let resolved = if key.null_order == NullOrder::Default {
    anydb_exec::default_null_order::<PgDialect>(key.dir)
  } else {
    key.null_order
  };
  matches!(resolved, NullOrder::First)
}

pub(super) fn resolve_scan_order_limit(
  ctx: &ScanHintCtx<'_>,
  key_col_li: &[ColId],
  fixed_prefix_len: usize,
) -> (bool, Option<u32>, bool) {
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
  let mut slot_map: Vec<Option<usize>> = (0..projection.len()).map(Some).collect();
  let mut cur = scan_id;
  let mut sort_matched: Option<bool> = None;
  let mut has_unmatched_sort = false;
  let mut limit_val: Option<u32> = None;
  let mut saw_project = false;

  loop {
    let consumer_li = node_consumer_li(plan, cur);
    let [next_id] = consumer_li.as_slice() else {
      break;
    };
    match plan.node(*next_id) {
      Some(PlanNode::Filter { .. }) => {
        if saw_project {
          break;
        }
        cur = *next_id;
      }
      Some(PlanNode::Project { item_li, .. }) => {
        let Some(slice) = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
        else {
          break;
        };
        if slice
          .iter()
          .any(|item| expr_has_srf(plan, item.expr))
        {
          break;
        }
        saw_project = true;
        let mut next_map = Vec::with_capacity(slice.len());
        for item in slice {
          let mapped = unwrap_same_family_slot(plan, item.expr)
            .and_then(|(s, _)| slot_map.get(s).copied().flatten());
          next_map.push(mapped);
        }
        slot_map = next_map;
        cur = *next_id;
      }
      Some(PlanNode::Sort { key_li, .. }) => {
        let Some(slice) = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          has_unmatched_sort = true;
          break;
        };
        let mut dir_opt: Option<bool> = None;
        let mut expected_idx = fixed_prefix_len;
        let mut ok = !slice.is_empty();
        for key in slice {
          let Some(raw_slot) = unwrap_same_family_slot(plan, key.expr).map(|(s, _)| s) else {
            ok = false;
            break;
          };
          let Some(scan_slot) = slot_map.get(raw_slot).copied().flatten() else {
            ok = false;
            break;
          };
          let Some(&cid) = projection.get(scan_slot) else {
            ok = false;
            break;
          };
          if key_col_li[..fixed_prefix_len].contains(&cid) {
            continue;
          }
          if key_col_li.get(expected_idx) != Some(&cid) {
            ok = false;
            break;
          }
          let Some(col_meta) = meta.column(cid) else {
            ok = false;
            break;
          };
          let is_non_null = col_meta.not_null
            || pred_ctx.eq_li.iter().any(|(c, _)| *c == cid)
            || pred_ctx.range_li.iter().any(|(c, ..)| *c == cid);
          if !index_key_order_preserving(col_meta.pg_type) {
            ok = false;
            break;
          }
          let key_desc = key.dir == SortDir::Desc;
          match dir_opt {
            Some(prev) if prev != key_desc => {
              ok = false;
              break;
            }
            Some(_) => {}
            None => dir_opt = Some(key_desc),
          }
          if !is_non_null && resolve_sort_nulls_first(key) != !key_desc {
            ok = false;
            break;
          }
          expected_idx = expected_idx.saturating_add(1);
        }
        if ok {
          sort_matched = Some(dir_opt.unwrap_or(false));
        } else {
          has_unmatched_sort = true;
        }
        cur = *next_id;
      }
      Some(PlanNode::Limit {
        limit,
        offset,
        ties,
        ..
      }) => {
        if ties.is_some() {
          break;
        }
        if let Some(lim_expr) = limit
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
  if has_unmatched_sort {
    return (false, None, false);
  }
  let reverse = sort_matched.unwrap_or(false);
  let matches_sort = sort_matched.is_some();
  (reverse, limit_val, matches_sort)
}

pub(super) struct CompositeBound {
  pub(super) eq_prefix_len: usize,
  pub(super) has_range: bool,
  pub(super) every_bound_exact: bool,
  pub(super) upper_only_nullable: bool,
  pub(super) start: Option<Vec<u8>>,
  pub(super) stop: Option<Vec<u8>>,
  pub(super) range_li: TableRangeLi,
}

pub(super) fn build_composite_key_bound(
  base_prefix: &[u8],
  key_col_li: &[ColId],
  meta: &TableMeta,
  pred_ctx: &ScanPredContext,
  is_pk: bool,
) -> CompositeBound {
  let mut prefix = IndexKeyBuf::from_slice(base_prefix);
  let mut eq_prefix_len = 0usize;
  let mut every_bound_exact = true;
  for &cid in key_col_li {
    let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == cid) else {
      break;
    };
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |c| c.pg_type);
    if anydb_exec::encode_pk_col_bytes(val, col_ty, &mut prefix).is_some() {
      eq_prefix_len += 1;
    } else {
      every_bound_exact = false;
      break;
    }
  }
  if eq_prefix_len == key_col_li.len() {
    let start = Some(prefix.to_vec());
    let stop = if is_pk {
      let mut s = prefix.to_vec();
      s.push(0);
      Some(s)
    } else {
      strinc(&prefix)
    };
    return CompositeBound {
      eq_prefix_len,
      has_range: false,
      every_bound_exact,
      upper_only_nullable: false,
      start,
      stop,
      range_li: Vec::new(),
    };
  }
  let next_cid = key_col_li[eq_prefix_len];
  let next_ty = meta
    .column(next_cid)
    .map_or(SqlType::Unknown, |c| c.pg_type);
  let mut local_start: Option<Vec<u8>> = None;
  let mut local_stop: Option<Vec<u8>> = None;
  let mut has_range = false;
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != next_cid {
      continue;
    }
    if !index_key_order_preserving(next_ty) {
      every_bound_exact = false;
      continue;
    }
    let mut col_key = IndexKeyBuf::new();
    if anydb_exec::encode_pk_col_bytes(val, next_ty, &mut col_key).is_none() {
      every_bound_exact = false;
      continue;
    }
    has_range = true;
    let Some(range) = comparison_column_range(next_ty, &col_key, *op) else {
      continue;
    };
    let ColumnRange::Bounds { begin, end } = range else {
      // A strict bound at the column maximum matches nothing; keep the scan
      // open so the residual filter rejects every row.
      every_bound_exact = false;
      continue;
    };
    let start = match begin {
      KeyBound::Unbounded => None,
      KeyBound::Included(key) => Some(prefix_key(prefix.as_slice(), &key)),
      KeyBound::Excluded(key) => Some(next_key(&prefix_key(prefix.as_slice(), &key))),
    };
    let stop = match end {
      KeyBound::Unbounded => None,
      KeyBound::Excluded(key) => Some(prefix_key(prefix.as_slice(), &key)),
      KeyBound::Included(key) => Some(next_key(&prefix_key(prefix.as_slice(), &key))),
    };
    if let Some(b) = start
      && local_start.as_ref().is_none_or(|prev| b > *prev)
    {
      local_start = Some(b);
    }
    if let Some(b) = stop
      && local_stop.as_ref().is_none_or(|prev| b < *prev)
    {
      local_stop = Some(b);
    }
  }

  let mut multi_li: TableRangeLi = Vec::new();
  let prefix_stop = if prefix.is_empty() {
    None
  } else {
    strinc(&prefix)
  };
  if !has_range && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == next_cid) {
    let last_col = eq_prefix_len + 1 == key_col_li.len();
    for val in val_li {
      let mut col_key = IndexKeyBuf::new();
      if anydb_exec::encode_pk_col_bytes(val, next_ty, &mut col_key).is_none() {
        multi_li.clear();
        every_bound_exact = false;
        break;
      }
      let start_b = prefix_key(prefix.as_slice(), &col_key);
      let stop_b = if is_pk && last_col {
        let mut s = start_b.clone();
        s.push(0);
        Some(s)
      } else {
        match key_successor(next_ty, &col_key) {
          Some(next) => Some(prefix_key(prefix.as_slice(), &next)),
          None => match &prefix_stop {
            Some(stop) => Some(stop.clone()),
            None => {
              every_bound_exact = false;
              None
            }
          },
        }
      };
      multi_li.push((Some(start_b), stop_b));
    }
    if !multi_li.is_empty() {
      multi_li.sort();
      multi_li.dedup();
      has_range = true;
    }
  }

  let upper_only_nullable = local_start.is_none()
    && local_stop.is_some()
    && meta.column(next_cid).is_none_or(|c| !c.not_null);
  let prefix_start = (!prefix.is_empty()).then(|| prefix.to_vec());
  let start = match (prefix_start, local_start) {
    (Some(p), Some(l)) => Some(p.max(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  let stop = match (prefix_stop, local_stop) {
    (Some(p), Some(l)) => Some(p.min(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  CompositeBound {
    eq_prefix_len,
    has_range,
    every_bound_exact,
    upper_only_nullable,
    start,
    stop,
    range_li: multi_li,
  }
}

pub(super) fn conjuncts_all_covered_by_key(
  ctx: &ScanHintCtx<'_>,
  key_col_li: &[ColId],
  covered_len: usize,
  has_or_eq: bool,
) -> bool {
  let ScanHintCtx {
    plan,
    pred_ctx,
    meta,
    projection,
    now_micro,
    ..
  } = *ctx;
  for conjunct in collect_conjunct_li(&plan.expr, &pred_ctx.direct_pred_li) {
    if has_or_eq
      && matches!(plan.expr.node(conjunct), Some(ExprNode::Or(..)))
      && let Some((s, _)) = collect_single_col_or_eq(plan, conjunct, 0, ctx.slot, now_micro)
      && let Some(cid) = resolve_col_id(s as u32, meta, Some(projection))
      && key_col_li[..covered_len].contains(&cid)
    {
      continue;
    }
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      return false;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return false;
    }
    let cid = if let Some((s, _)) = unwrap_same_family_slot(plan, *left)
      && expr_is_const(plan, *right)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right)
      && expr_is_const(plan, *left)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else {
      None
    };
    let Some(cid) = cid else {
      return false;
    };
    if !key_col_li[..covered_len].contains(&cid) {
      return false;
    }
  }
  true
}

pub(super) fn build_index_lookup_hint(
  ctx: &ScanHintCtx<'_>,
  index: &IndexMeta,
) -> Option<SecondaryIndexPick> {
  let adapt = collect_expr_adapt(ctx);
  materialize_index_pick(ctx, index, &adapt)
}

#[cfg(test)]
mod r31p19_tests {
  use super::*;
  use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
  use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};

  fn table_meta() -> TableMeta {
    let column_li = vec![
      ColumnMeta::new(ColId::new(1), "p", SqlType::Int4),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "b", SqlType::Int4),
    ];
    TableMeta {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(1),
      name: "t".into(),
      pg_oid: FIRST_USER_OID,
      phys_table_id: 1024,
      scope_id: None,
      temporary: false,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li,
      constraint_li: Vec::new(),
      foreign_key_li: Vec::new(),
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    }
  }

  #[test]
  fn composite_in_hits_column_max_and_clamps_to_prefix_stop() {
    let meta = table_meta();
    let mut pred_ctx = ScanPredContext::default();
    pred_ctx.eq_li.push((ColId::new(1), OwnedDatum::Int4(1)));
    pred_ctx.in_eq_li.push((
      ColId::new(2),
      vec![OwnedDatum::Int4(10), OwnedDatum::Int4(i32::MAX)],
    ));
    let bound = build_composite_key_bound(
      &[],
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
      &meta,
      &pred_ctx,
      true,
    );
    let mut prefix = IndexKeyBuf::new();
    anydb_exec::encode_pk_col_bytes(&OwnedDatum::Int4(1), SqlType::Int4, &mut prefix)
      .expect("prefix key");
    let expected = strinc(&prefix).expect("prefix successor");
    assert_eq!(bound.range_li.len(), 2);
    assert_eq!(bound.range_li[1].1.as_deref(), Some(expected.as_slice()));
  }
}
