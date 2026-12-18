//! Scan predicate collection and column-slot resolution.
use anydb_plan::opt::keyrange::is_lossless_widening_cast;
use anydb_sql_dialect::NoSysView;

use super::{prelude::*, *};

#[derive(Default)]
pub(super) struct ScanPredContext {
  pub(super) eq_li: Vec<(ColId, OwnedDatum)>,
  pub(super) range_li: Vec<(ColId, BinaryOp, OwnedDatum)>,
  pub(super) in_eq_li: Vec<(ColId, Vec<OwnedDatum>)>,
  pub(super) direct_pred_li: Vec<ExprId>,
  pub(super) crossed_join: bool,
}

pub(super) fn plan_node_width(plan: &PlanRef<'_>, id: PlanId) -> Option<usize> {
  match plan.node(id)? {
    PlanNode::SingleRow => Some(0),
    PlanNode::Scan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
    PlanNode::Values(val_li) => Some(val_li.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::Filter { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => plan_node_width(plan, *input),
    PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
    PlanNode::Aggregate(agg) => Some(
      (agg.group_li.end - agg.group_li.start) as usize
        + (agg.agg_li.end - agg.agg_li.start) as usize,
    ),
    PlanNode::Window(win) => {
      Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
    }
    PlanNode::Join(join) => {
      Some(plan_node_width(plan, join.left)? + plan_node_width(plan, join.right)?)
    }
    PlanNode::SetOp { left, .. } => plan_node_width(plan, *left),
    PlanNode::ViewScan(_)
    | PlanNode::SysViewScan(_)
    | PlanNode::Insert(_)
    | PlanNode::Update(_)
    | PlanNode::Delete(_)
    | PlanNode::Merge(_)
    | PlanNode::Copy(_)
    | PlanNode::Ddl(_)
    | PlanNode::Explain(_) => None,
  }
}

pub(super) fn same_type_family(left: SqlType, right: SqlType) -> bool {
  if left == right {
    return true;
  }
  let int_pair = matches!(
    left,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  ) && matches!(
    right,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  );
  let text_pair = matches!(left, SqlType::Text | SqlType::Varchar | SqlType::Name)
    && matches!(right, SqlType::Text | SqlType::Varchar | SqlType::Name);
  int_pair || text_pair
}

pub(super) fn unwrap_same_family_slot(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
) -> Option<(usize, SqlType)> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some((*slot as usize, plan.expr_ty(expr).sql_type)),
      ExprNode::Cast { arg, to, type_mod } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        if is_lossless_widening_cast(from_ty, *to, *type_mod) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

pub(super) const fn flip_range_op(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
  }
}

/// Evaluates one constant expression under the statement timestamp.
pub(super) fn eval_const_expr(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<OwnedDatum> {
  if has_typmod_cast(plan, expr) {
    return None;
  }
  let mut env = EvalEnv::<NoSysView>::pg();
  env.now_micro = now_micro;
  env.effect = slot.effect.as_deref();
  eval_expr_env(plan, expr, &[], slot, env).ok()
}

/// Whether any cast in `id` carries a type modifier such as `varchar(2)`.
///
/// Static extraction cannot reproduce the runtime truncation and padding
/// rules of a modified type, so such a literal stays in the residual filter.
fn has_typmod_cast(plan: &PlanRef<'_>, id: ExprId) -> bool {
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  match node {
    ExprNode::Cast { arg, type_mod, .. } => *type_mod >= 0 || has_typmod_cast(plan, *arg),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) => has_typmod_cast(plan, *arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => has_typmod_cast(plan, *left) || has_typmod_cast(plan, *right),
    ExprNode::Case { when_li, default } => {
      plan
        .expr
        .arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().any(|child| has_typmod_cast(plan, *child)))
        || has_typmod_cast(plan, *default)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => plan
      .expr
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().any(|child| has_typmod_cast(plan, *child))),
    _ => false,
  }
}

pub(super) fn collect_single_col_or_eq(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot_offset: usize,
  eval_slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<(usize, Vec<OwnedDatum>)> {
  let disjunct_li = collect_disjunct_li(&plan.expr, expr);
  if disjunct_li.len() < 2 || disjunct_li.len() > 64 {
    return None;
  }
  let mut target_slot: Option<usize> = None;
  let mut val_li = Vec::with_capacity(disjunct_li.len());
  for branch in disjunct_li {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(branch)
    else {
      return None;
    };
    let (slot_idx, val_expr) = if let Some((s, _)) = unwrap_same_family_slot(plan, *left) {
      (s + slot_offset, *right)
    } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right) {
      (s + slot_offset, *left)
    } else {
      return None;
    };
    if !expr_is_const(plan, val_expr) {
      return None;
    }
    let val = eval_const_expr(plan, val_expr, eval_slot, now_micro)?;
    if val.is_null() {
      return None;
    }
    match target_slot {
      Some(prev) if prev != slot_idx => return None,
      Some(_) => {}
      None => target_slot = Some(slot_idx),
    }
    val_li.push(val);
  }
  target_slot.map(|s| (s, val_li))
}

/// Inputs of one scan predicate collection.
pub(super) struct ScanPredReq<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) scan_id: PlanId,
  pub(super) scan_filter: Option<ExprId>,
  pub(super) meta: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) slot: &'a SlotValue,
  pub(super) now_micro: Option<i64>,
}

pub(super) fn collect_scan_context_pred(req: &ScanPredReq<'_>) -> ScanPredContext {
  let ScanPredReq {
    plan,
    scan_id,
    scan_filter,
    meta,
    projection,
    slot,
    now_micro,
  } = *req;
  let mut frame_li: Vec<(Vec<ExprId>, usize)> = Vec::new();
  let mut direct_pred_li = Vec::new();
  if let Some(f) = scan_filter {
    frame_li.push((vec![f], 0));
    direct_pred_li.push(f);
  }
  let mut cur = scan_id;
  let mut cur_offset = 0usize;
  let mut crossed_join = false;
  while let Some(parent_id) = unique_plan_parent(plan, cur) {
    match plan.node(parent_id) {
      Some(PlanNode::Filter { pred, .. }) => {
        if cur == scan_id {
          direct_pred_li.push(*pred);
        }
        frame_li.push((vec![*pred], cur_offset));
        cur = parent_id;
      }
      Some(PlanNode::Join(join))
        if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
          && !matches!(plan.node(join.right), Some(PlanNode::Lateral { .. })) =>
      {
        if join.right == cur {
          let Some(left_len) = plan_node_width(plan, join.left) else {
            break;
          };
          cur_offset = cur_offset.saturating_add(left_len);
        }
        if let Some(on) = join.on {
          frame_li.push((vec![on], cur_offset));
        }
        crossed_join = true;
        cur = parent_id;
      }
      _ => break,
    }
  }
  let top_offset = cur_offset;
  let scan_width = projection.len();
  let mut const_map: HashMap<usize, OwnedDatum> = HashMap::new();
  let mut eq_pair_li: Vec<(usize, usize)> = Vec::new();
  let mut top_range_li: Vec<(usize, BinaryOp, OwnedDatum)> = Vec::new();
  let mut top_in_li: Vec<(usize, Vec<OwnedDatum>)> = Vec::new();

  for (root_li, offset_at_node) in frame_li {
    let shift = top_offset.saturating_sub(offset_at_node);
    for expr in collect_conjunct_li(&plan.expr, &root_li) {
      if matches!(plan.expr.node(expr), Some(ExprNode::Or(..))) {
        if let Some((slot_idx, val_li)) =
          collect_single_col_or_eq(plan, expr, shift, slot, now_micro)
        {
          top_in_li.push((slot_idx, val_li));
        }
        continue;
      }
      let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(expr) else {
        continue;
      };
      if *op == BinaryOp::Eq
        && let Some((ls, lt)) = unwrap_same_family_slot(plan, *left)
        && let Some((rs, rt)) = unwrap_same_family_slot(plan, *right)
        && same_type_family(lt, rt)
      {
        let a = ls + shift;
        let b = rs + shift;
        if a != b {
          eq_pair_li.push((a, b));
        }
        continue;
      }
      let (norm_op, s_opt, val_expr) = if let Some((s, _)) = unwrap_same_family_slot(plan, *left) {
        (*op, Some(s + shift), *right)
      } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right) {
        (flip_range_op(*op), Some(s + shift), *left)
      } else {
        (BinaryOp::Eq, None, *left)
      };
      let Some(target_slot) = s_opt else {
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
        continue;
      }
      if norm_op == BinaryOp::Eq {
        const_map.entry(target_slot).or_insert(val);
      } else {
        top_range_li.push((target_slot, norm_op, val));
      }
    }
  }

  let mut changed = true;
  while changed {
    changed = false;
    for &(a, b) in &eq_pair_li {
      if !const_map.contains_key(&a)
        && let Some(v) = const_map.get(&b).cloned()
      {
        const_map.insert(a, v);
        changed = true;
      }
      if !const_map.contains_key(&b)
        && let Some(v) = const_map.get(&a).cloned()
      {
        const_map.insert(b, v);
        changed = true;
      }
    }
  }

  let map_local = |top_slot: usize| -> Option<ColId> {
    let local = top_slot.checked_sub(top_offset)?;
    if local >= scan_width {
      return None;
    }
    resolve_col_id(local as u32, meta, Some(projection))
  };

  let mut eq_li = Vec::new();
  for (s, val) in const_map {
    if let Some(cid) = map_local(s)
      && !eq_li.iter().any(|(existing, _)| *existing == cid)
    {
      eq_li.push((cid, val));
    }
  }
  let mut range_li = Vec::new();
  for (s, op, val) in top_range_li {
    if let Some(cid) = map_local(s) {
      range_li.push((cid, op, val));
    }
  }
  let mut in_eq_li = Vec::new();
  for (s, val_li) in top_in_li {
    if let Some(cid) = map_local(s) {
      in_eq_li.push((cid, val_li));
    }
  }

  ScanPredContext {
    eq_li,
    range_li,
    in_eq_li,
    direct_pred_li,
    crossed_join,
  }
}

pub(super) fn eval_const_text(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Option<String> {
  if !expr_is_const(plan, expr) {
    return None;
  }
  let datum = eval_const_expr(plan, expr, slot, now_micro)?;
  match datum {
    OwnedDatum::Text(s) => Some(s.as_str().to_owned()),
    _ => None,
  }
}

pub(super) fn active_col_at(meta: &TableMeta, slot_idx: u32) -> Option<ColId> {
  meta
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .nth(slot_idx as usize)
    .map(|col| col.col_id)
}

pub(super) fn resolve_col_id(
  slot_idx: u32,
  meta: &TableMeta,
  projection: Option<&[ColId]>,
) -> Option<ColId> {
  match projection {
    Some(proj) => proj.get(slot_idx as usize).copied(),
    None => active_col_at(meta, slot_idx),
  }
}

pub(super) fn unwrap_same_family_col(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
  meta: &TableMeta,
  projection: Option<&[ColId]>,
) -> Option<ColId> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return resolve_col_id(*slot, meta, projection),
      ExprNode::Cast { arg, to, type_mod } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        if is_lossless_widening_cast(from_ty, *to, *type_mod) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

pub(super) const MAX_POINT_GET_KEY_CNT: usize = 1024;

pub(super) fn collect_disjunct_li(ir: &ExprIr<'_>, expr: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![expr];
  while let Some(id) = stack.pop() {
    match ir.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out
}
