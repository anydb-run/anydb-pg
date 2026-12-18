//! Static partition-key pruning from one scan's direct filters.

use core::cmp::Ordering;

use anydb_partition::{BoundValue, PartPred, PartValue, PartitionDirectory, PartitionScheme};

use super::*;
use crate::tier2::datum_to_part_value;

/// Static partition-key constraints collected from one scan's direct filters.
#[derive(Default)]
struct PartKeyCond {
  eq_li: Vec<(ColId, PartValue)>,
  in_li: Vec<(ColId, Vec<PartValue>)>,
  range_li: Vec<(ColId, BinaryOp, PartValue)>,
}

impl PartKeyCond {
  fn is_empty(&self) -> bool {
    self.eq_li.is_empty() && self.in_li.is_empty() && self.range_li.is_empty()
  }

  fn add_eq(&mut self, col: ColId, val: PartValue) {
    if !self.eq_li.iter().any(|(existing, _)| *existing == col) {
      self.eq_li.push((col, val));
    }
  }

  fn add_in(&mut self, col: ColId, val_li: Vec<PartValue>) {
    if !self.in_li.iter().any(|(existing, _)| *existing == col) {
      self.in_li.push((col, val_li));
    }
  }

  fn add_range(&mut self, col: ColId, op: BinaryOp, val: PartValue) {
    self.range_li.push((col, op, val));
  }

  fn eq(&self, col: ColId) -> Option<&PartValue> {
    self
      .eq_li
      .iter()
      .find(|(existing, _)| *existing == col)
      .map(|(_, val)| val)
  }

  fn in_value_li(&self, col: ColId) -> Option<&[PartValue]> {
    self
      .in_li
      .iter()
      .find(|(existing, _)| *existing == col)
      .map(|(_, val_li)| val_li.as_slice())
  }

  /// Combined lower/upper interval of one column, if any range predicate exists.
  fn range_interval(&self, col: ColId) -> Option<(BoundValue, bool, BoundValue, bool)> {
    let mut lower: Option<(PartValue, bool)> = None;
    let mut upper: Option<(PartValue, bool)> = None;
    for (cid, op, val) in &self.range_li {
      if *cid != col {
        continue;
      }
      match op {
        BinaryOp::Ge | BinaryOp::Gt => {
          let inclusive = *op == BinaryOp::Ge;
          match &mut lower {
            None => lower = Some((val.clone(), inclusive)),
            Some((old, old_inclusive)) => match val.cmp(old) {
              Ordering::Greater => {
                *old = val.clone();
                *old_inclusive = inclusive;
              }
              Ordering::Equal => *old_inclusive &= inclusive,
              Ordering::Less => {}
            },
          }
        }
        BinaryOp::Le | BinaryOp::Lt => {
          let inclusive = *op == BinaryOp::Le;
          match &mut upper {
            None => upper = Some((val.clone(), inclusive)),
            Some((old, old_inclusive)) => match val.cmp(old) {
              Ordering::Less => {
                *old = val.clone();
                *old_inclusive = inclusive;
              }
              Ordering::Equal => *old_inclusive &= inclusive,
              Ordering::Greater => {}
            },
          }
        }
        _ => {}
      }
    }
    if lower.is_none() && upper.is_none() {
      return None;
    }
    let (lower_bound, lower_inclusive) = lower
      .map_or((BoundValue::Min, true), |(val, inclusive)| {
        (BoundValue::Value(val), inclusive)
      });
    let (upper_bound, upper_inclusive) = upper
      .map_or((BoundValue::Max, true), |(val, inclusive)| {
        (BoundValue::Value(val), inclusive)
      });
    Some((lower_bound, lower_inclusive, upper_bound, upper_inclusive))
  }

  fn level_pred(&self, key_col_li: &[ColId]) -> PartPred {
    if key_col_li.is_empty() {
      return PartPred::All;
    }
    let mut prefix = Vec::with_capacity(key_col_li.len());
    for &col in key_col_li {
      let Some(val) = self.eq(col) else {
        break;
      };
      prefix.push(val.clone());
    }
    if prefix.len() == key_col_li.len() {
      return PartPred::Point(prefix);
    }
    if prefix.len() + 1 != key_col_li.len() {
      return PartPred::All;
    }
    let col = key_col_li[prefix.len()];
    if let Some(val_li) = self.in_value_li(col) {
      let key_li = val_li
        .iter()
        .map(|val| {
          let mut tuple = prefix.clone();
          tuple.push(val.clone());
          tuple
        })
        .collect();
      return PartPred::PointList(key_li);
    }
    let Some((lower, lower_inclusive, upper, upper_inclusive)) = self.range_interval(col) else {
      return PartPred::All;
    };
    let mut lower_tuple: Vec<BoundValue> = prefix.iter().cloned().map(BoundValue::Value).collect();
    lower_tuple.push(lower);
    let mut upper_tuple: Vec<BoundValue> = prefix.iter().cloned().map(BoundValue::Value).collect();
    upper_tuple.push(upper);
    PartPred::Range {
      lower: lower_tuple,
      upper: upper_tuple,
      lower_inclusive,
      upper_inclusive,
    }
  }
}

/// Shared inputs of one scan's partition predicate extraction.
struct PartScanCtx<'a> {
  plan: &'a PlanRef<'a>,
  projection: &'a [ColId],
  slot: &'a SlotValue,
  now_micro: Option<i64>,
}

impl PartScanCtx<'_> {
  fn direct_col(&self, expr: ExprId) -> Option<ColId> {
    let Some(ExprNode::Column(slot)) = self.plan.expr.node(expr) else {
      return None;
    };
    self.projection.get(*slot as usize).copied()
  }

  /// Whether `expr` is built only from literals, resolved parameter slots and
  /// casts/unary operators over them, so it never depends on a row or subquery.
  fn static_value_expr(&self, expr: ExprId) -> bool {
    let Some(node) = self.plan.expr.node(expr) else {
      return false;
    };
    match node {
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_) => true,
      ExprNode::Param(slot) => matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(_) | Slot::Param(_))
      ),
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } => self.static_value_expr(*arg),
      _ => false,
    }
  }

  fn static_part_value(&self, expr: ExprId) -> Option<PartValue> {
    if !self.static_value_expr(expr) {
      return None;
    }
    let datum = eval_const_expr(self.plan, expr, self.slot, self.now_micro)?;
    if datum.is_null() {
      return None;
    }
    datum_to_part_value(&datum)
  }

  fn collect_or_eq(&self, expr: ExprId, out: &mut PartKeyCond) {
    let branch_li = collect_disjunct_li(&self.plan.expr, expr);
    if branch_li.len() < 2 {
      return;
    }
    let mut col_opt = None;
    let mut val_li = Vec::with_capacity(branch_li.len());
    for branch in branch_li {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = self.plan.expr.node(branch)
      else {
        return;
      };
      let (col, val_expr) = if let Some(col) = self.direct_col(*left) {
        (col, *right)
      } else if let Some(col) = self.direct_col(*right) {
        (col, *left)
      } else {
        return;
      };
      match col_opt {
        Some(prev) if prev != col => return,
        Some(_) => {}
        None => col_opt = Some(col),
      }
      let Some(val) = self.static_part_value(val_expr) else {
        return;
      };
      val_li.push(val);
    }
    if let Some(col) = col_opt {
      out.add_in(col, val_li);
    }
  }

  fn collect_binary(&self, op: BinaryOp, left: ExprId, right: ExprId, out: &mut PartKeyCond) {
    let (col, norm_op, val_expr) = if let Some(col) = self.direct_col(left) {
      (col, op, right)
    } else if let Some(col) = self.direct_col(right) {
      (col, flip_range_op(op), left)
    } else {
      return;
    };
    if !matches!(
      norm_op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return;
    }
    let Some(val) = self.static_part_value(val_expr) else {
      return;
    };
    match norm_op {
      BinaryOp::Eq => out.add_eq(col, val),
      _ => out.add_range(col, norm_op, val),
    }
  }

  fn collect_cond(&self, pred_li: &[ExprId]) -> PartKeyCond {
    let mut out = PartKeyCond::default();
    for expr in collect_conjunct_li(&self.plan.expr, pred_li) {
      match self.plan.expr.node(expr) {
        Some(ExprNode::Or(..)) => self.collect_or_eq(expr, &mut out),
        Some(ExprNode::Binary { op, left, right }) => {
          self.collect_binary(*op, *left, *right, &mut out);
        }
        _ => {}
      }
    }
    out
  }
}

/// Partition key column tuple of every level while all branches share the same
/// key columns; the first differing level stops the walk, so deeper levels are
/// conservatively left unpruned.
fn partition_key_level_li(dir: &PartitionDirectory) -> Vec<Vec<ColId>> {
  let mut out = Vec::new();
  let mut scheme_li: Vec<&PartitionScheme> = vec![dir.root()];
  while let Some(first) = scheme_li.first() {
    let key_col_li = first.key_col_li().to_vec();
    if scheme_li
      .iter()
      .any(|scheme| scheme.key_col_li() != key_col_li.as_slice())
    {
      break;
    }
    out.push(key_col_li);
    let mut next = Vec::new();
    for scheme in scheme_li {
      for part in scheme.part_li() {
        if let Some(sub) = part.sub.as_deref() {
          next.push(sub);
        }
      }
    }
    if next.is_empty() {
      break;
    }
    scheme_li = next;
  }
  out
}

/// Physical table ids kept by declarative partition pruning.
///
/// Returns `None` when no static predicate applies, or when pruning cannot be
/// proven, so the caller keeps every leaf as a conservative fallback.
pub(in super::super) fn prune_partition_phys_li(
  plan: &PlanRef<'_>,
  pred_ctx: &ScanPredContext,
  projection: &[ColId],
  slot: &SlotValue,
  now_micro: Option<i64>,
  dir: &PartitionDirectory,
) -> Option<Vec<i64>> {
  if pred_ctx.direct_pred_li.is_empty() {
    return None;
  }
  let cond = PartScanCtx {
    plan,
    projection,
    slot,
    now_micro,
  }
  .collect_cond(&pred_ctx.direct_pred_li);
  if cond.is_empty() {
    return None;
  }
  let key_level_li = partition_key_level_li(dir);
  if key_level_li.is_empty() {
    return None;
  }
  let pred_li: Vec<PartPred> = key_level_li
    .iter()
    .map(|key_col_li| cond.level_pred(key_col_li))
    .collect();
  if pred_li.iter().all(|pred| matches!(pred, PartPred::All)) {
    return None;
  }
  let pruned = dir.prune(&pred_li).ok()?;
  Some(pruned.into_iter().map(|part| part.phys_table_id).collect())
}
