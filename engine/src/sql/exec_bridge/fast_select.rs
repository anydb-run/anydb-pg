//! Cached primary-key and unique-index point read fast path.
use core::mem::replace;

use anydb_base::KeyspaceId;
use anydb_catalog::{IndexMeta, IndexState};
use anydb_exec::predicate_holds_env;
use anydb_index::{IndexKeyBuf, decode_unique_value, encode_key_col_into, index_prefix_into};
use anydb_kv::{GetReq, KvClient, KvError};
use anydb_plan::{BoundValue, CatalogView, StmtKind};
use anydb_sql_dialect::NoSysView;
use anydb_store::{ReadShape, RowKeyAad};

use super::{prelude::*, *};
use crate::{
  engine::PRIV_SELECT,
  sql::{diag::store_error_diag, dml_host::coerce_for_column},
};

/// Constant or bound-parameter `LIMIT`/`OFFSET` operand.
#[derive(Debug, Clone, Copy)]
pub(crate) enum LimitArg { Const(usize), Param(usize) }

/// Pre-resolved executor metadata of a single-table point select.
pub(crate) struct PointSelectFastPlan {
  pub store: TableStore, pub has_pk: bool, pub unique_index_li: Vec<IndexMeta>,
  pub lock: Option<(StoreLockStrength, LockWait)>, pub pred_li: Vec<ExprId>,
  pub projection: Vec<ColId>, pub project_slot_li: Vec<usize>,
  pub item_expr_li: Option<Vec<ExprId>>, pub is_identity_project: bool,
  pub limit: Option<LimitArg>, pub inner_limit: Option<LimitArg>, pub offset: Option<LimitArg>,
  pub needs_effect: bool, pub has_param: bool,
}

impl fmt::Debug for PointSelectFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointSelectFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("col_cnt", &self.projection.len())
      .finish_non_exhaustive()
  }
}

/// Whether `expr` only uses operators a host-free evaluator can run.
///
/// A `Param` leaf may only reference a bound literal or query parameter. A
/// subquery, outer, aggregate or window slot is produced by the executor and
/// reads as `NULL` when evaluated without its runtime host.
pub(super) fn plain_pred(plan: &PlanRef<'_>, expr: ExprId, depth: u32) -> bool {
  if depth > 64 { return false; }
  match plan.expr.node(expr) {
    Some(
      ExprNode::Null | ExprNode::Bool(_) | ExprNode::Int1(_) | ExprNode::Uint1(_)
      | ExprNode::Int2(_) | ExprNode::Uint2(_) | ExprNode::Int4(_) | ExprNode::Uint4(_)
      | ExprNode::Int8(_) | ExprNode::Uint8(_) | ExprNode::Int128(_) | ExprNode::Uint128(_)
      | ExprNode::Float4(_) | ExprNode::Float8(_) | ExprNode::Text(_) | ExprNode::Bytea(_)
      | ExprNode::Uuid(_) | ExprNode::Column(_),
    ) => true,
    Some(ExprNode::Param(slot)) => matches!(plan.slot_li.get(*slot as usize), Some(Slot::Literal(_) | Slot::Param(_))),
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      plain_pred(plan, *arg, depth.saturating_add(1))
    }
    Some(ExprNode::Binary { left, right, .. } | ExprNode::And(left, right)
      | ExprNode::Or(left, right) | ExprNode::IsDistinct { left, right, .. }) => {
      plain_pred(plan, *left, depth.saturating_add(1)) && plain_pred(plan, *right, depth.saturating_add(1))
    }
    _ => false,
  }
}

const fn is_calendar_ty(ty: SqlType) -> bool {
  matches!(ty, SqlType::Date | SqlType::Time | SqlType::TimeTz | SqlType::Timestamp | SqlType::TimestampTz | SqlType::Interval)
}

/// Whether evaluating `expr` can consult session time-zone or side effects.
pub(super) fn expr_needs_effect(plan: &PlanRef<'_>, expr: ExprId, depth: u32) -> bool {
  if depth > 64 { return true; }
  if is_calendar_ty(plan.expr_ty(expr).sql_type) { return true; }
  let Some(node) = plan.expr.node(expr) else { return false; };
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Cast { arg, to, .. } => is_calendar_ty(*to) || expr_needs_effect(plan, *arg, next),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) => expr_needs_effect(plan, *arg, next),
    ExprNode::Binary { left, right, .. } | ExprNode::And(left, right)
    | ExprNode::Or(left, right) | ExprNode::IsDistinct { left, right, .. } => {
      expr_needs_effect(plan, *left, next) || expr_needs_effect(plan, *right, next)
    }
    ExprNode::Param(slot) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(Slot::Literal(BoundValue::Date(_) | BoundValue::Timestamp(_) | BoundValue::Interval(_)))
    ),
    ExprNode::FuncCall { .. } => true,
    _ => false,
  }
}

/// Whether `plan` references any positional or named query parameter slot.
pub(super) fn has_slot_param(plan: &PlanRef<'_>) -> bool {
  plan.slot_li.iter().any(|slot| matches!(slot, Slot::Param(_)))
}

/// Whether every column reference of `expr` addresses the decoded row.
pub(super) fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize, depth: u32) -> bool {
  if depth > 64 { return false; }
  match ir.node(expr) {
    Some(ExprNode::Column(slot)) => (*slot as usize) < col_cnt,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      slots_within(ir, *arg, col_cnt, depth.saturating_add(1))
    }
    Some(ExprNode::Binary { left, right, .. } | ExprNode::And(left, right)
      | ExprNode::Or(left, right) | ExprNode::IsDistinct { left, right, .. }) => {
      slots_within(ir, *left, col_cnt, depth.saturating_add(1))
        && slots_within(ir, *right, col_cnt, depth.saturating_add(1))
    }
    _ => true,
  }
}

fn parse_limit_arg(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<LimitArg> {
  for _ in 0..8 {
    match plan.expr.node(expr)? {
      ExprNode::Cast { arg, .. } => expr = *arg,
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
        Slot::Param(idx) => return Some(LimitArg::Param(*idx as usize)),
        _ => return None,
      },
      ExprNode::Int1(v) => return usize::try_from(*v).ok().map(LimitArg::Const), ExprNode::Int2(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Int4(v) => return usize::try_from(*v).ok().map(LimitArg::Const), ExprNode::Int8(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Uint1(v) => return Some(LimitArg::Const(usize::from(*v))), ExprNode::Uint2(v) => return Some(LimitArg::Const(usize::from(*v))),
      ExprNode::Uint4(v) => return usize::try_from(*v).ok().map(LimitArg::Const), ExprNode::Uint8(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      _ => return None,
    }
  }
  None
}

fn datum_nonneg_limit(datum: &OwnedDatum) -> Option<Option<usize>> {
  let n = match datum {
    OwnedDatum::Null => return Some(None),
    OwnedDatum::Int1(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int2(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int4(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int8(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Uint1(v) => usize::from(*v),
    OwnedDatum::Uint2(v) => usize::from(*v),
    OwnedDatum::Uint4(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Uint8(v) => usize::try_from(*v).ok()?,
    _ => return None,
  };
  Some(Some(n))
}

fn resolve_limit_arg(arg: LimitArg, param_li: &[OwnedDatum]) -> Option<Option<usize>> {
  match arg { LimitArg::Const(n) => Some(Some(n)), LimitArg::Param(i) => datum_nonneg_limit(param_li.get(i)?) }
}

fn resolve_fast_limit(fast: &PointSelectFastPlan, param_li: &[OwnedDatum]) -> Option<Option<usize>> {
  if let Some(off) = fast.offset && !matches!(resolve_limit_arg(off, param_li)?, None | Some(0)) { return None; }
  let outer = match fast.limit { Some(lim) => resolve_limit_arg(lim, param_li)?, None => None };
  let inner = match fast.inner_limit { Some(lim) => resolve_limit_arg(lim, param_li)?, None => None };
  Some(match (outer, inner) { (Some(a), Some(b)) => Some(a.min(b)), (a, b) => a.or(b) })
}

const fn is_point_unique_key_type(ty: SqlType) -> bool {
  use SqlType as T;
  matches!(
    ty,
    T::Bool | T::Int1 | T::Int2 | T::Int4 | T::Int8 | T::Uint1 | T::Uint2 | T::Uint4 | T::Uint8
      | T::Text | T::Varchar | T::Bytea | T::Uuid | T::Date | T::Time | T::Timestamp | T::TimestampTz | T::Oid
  )
}

fn eligible_unique_index_li(meta: &TableMeta) -> Vec<IndexMeta> {
  meta
    .index_li
    .iter()
    .filter(|idx| {
      idx.unique && idx.is_btree() && idx.state == IndexState::Public
        && idx.expr_raw.is_none() && idx.pred_raw.is_none() && idx.key_attr_li.is_empty()
        && !idx.key_col_li.is_empty()
        && idx.key_col_li.iter().all(|cid| {
          meta.column(*cid).is_some_and(|col| !col.dropped && is_point_unique_key_type(col.pg_type))
        })
    })
    .cloned()
    .collect()
}

/// Resolved point probe target for one execution of a cached fast plan.
enum PointProbe<'a> {
  Pk(Vec<Handle>),
  UniqueIndex { index_name: &'a str, key: Vec<u8> },
}

struct UniqueEqCtx<'a> {
  plan_ref: &'a PlanRef<'a>,
  conjunct_li: &'a [ExprId],
  meta: &'a TableMeta,
  projection: &'a [ColId],
  slot: &'a SlotValue,
  now_micro: i64,
}

fn resolve_unique_eq_val(ctx: &UniqueEqCtx<'_>, key_col: ColId) -> Option<OwnedDatum> {
  let UniqueEqCtx {
    plan_ref,
    conjunct_li,
    meta,
    projection,
    slot,
    now_micro,
  } = ctx;
  for &expr in *conjunct_li {
    let Some(ExprNode::Binary { op: BinaryOp::Eq, left, right }) = plan_ref.expr.node(expr) else {
      continue;
    };
    let (cid, val_expr) = if let Some(cid) = unwrap_same_family_col(plan_ref, *left, meta, Some(projection)) {
      (cid, *right)
    } else if let Some(cid) = unwrap_same_family_col(plan_ref, *right, meta, Some(projection)) {
      (cid, *left)
    } else {
      continue;
    };
    if cid != key_col || !expr_is_const(plan_ref, val_expr) {
      continue;
    }
    if let Some(val) = eval_const_expr(plan_ref, val_expr, slot, Some(*now_micro))
      && !val.is_null()
    {
      return Some(val);
    }
  }
  None
}

fn resolve_point_probe<'a>(
  plan_ref: &PlanRef<'_>,
  fast: &'a PointSelectFastPlan,
  slot: &SlotValue,
  now_micro: i64,
) -> Option<PointProbe<'a>> {
  let meta = fast.store.meta();
  if fast.has_pk
    && let Some(handle_li) = extract_pk_point_handle_li(
      plan_ref, &fast.pred_li, meta, Some(&fast.projection), slot, Some(now_micro),
    )
  {
    return Some(PointProbe::Pk(handle_li));
  }
  if fast.unique_index_li.is_empty() {
    return None;
  }
  let conjunct_li = collect_conjunct_li(&plan_ref.expr, &fast.pred_li);
  'idx: for idx in &fast.unique_index_li {
    let mut key_buf = IndexKeyBuf::new();
    if index_prefix_into(meta.phys_table_id, idx.index_id, meta.scope_id, &mut key_buf).is_err() {
      continue 'idx;
    }
    let eq_ctx = UniqueEqCtx {
      plan_ref,
      conjunct_li: &conjunct_li,
      meta,
      projection: &fast.projection,
      slot,
      now_micro,
    };
    for &key_col in &idx.key_col_li {
      let Some(val) = resolve_unique_eq_val(&eq_ctx, key_col) else {
        continue 'idx;
      };
      let Some(col_meta) = meta.column(key_col) else { continue 'idx; };
      let Ok(coerced) = coerce_for_column(col_meta, val) else { continue 'idx; };
      if coerced.is_null() || encode_key_col_into(coerced.as_datum(), &mut key_buf).is_err() {
        continue 'idx;
      }
    }
    return Some(PointProbe::UniqueIndex { index_name: idx.name.as_str(), key: key_buf.into_vec() });
  }
  None
}

impl PointSelectFastPlan {
  /// Recognizes the reachable single-table point-select shape regardless of dead nodes.
  pub(crate) fn build<B: KvClient>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B>,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.has_materialized_cte()
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let root = plan.root();
    // Walk only the reachable root chain so unreachable dead nodes never
    // disqualify a valid point lookup.
    let (project_id, limit, offset) = match plan.node(root)? {
      PlanNode::Limit { input, limit, offset, ties } => {
        if ties.is_some() { return None; }
        let offset = match offset { Some(e) => Some(parse_limit_arg(&plan_ref, *e)?), None => None };
        let limit = match limit { Some(e) => Some(parse_limit_arg(&plan_ref, *e)?), None => None };
        (*input, limit, offset)
      }
      _ => (root, None, None),
    };
    let PlanNode::Project { input, item_li } = plan.node(project_id)? else {
      return None;
    };
    let (mut cur_id, inner_limit) = match plan.node(*input)? {
      PlanNode::Limit { input: next, limit: lim, offset: off, ties } => {
        if ties.is_some() { return None; }
        if let Some(e) = off && !matches!(parse_limit_arg(&plan_ref, *e)?, LimitArg::Const(0)) { return None; }
        let inner = match lim { Some(e) => Some(parse_limit_arg(&plan_ref, *e)?), None => None };
        (*next, inner)
      }
      _ => (*input, None),
    };
    let mut pred_li = Vec::new();
    let mut depth = 0_u32;
    let (scan_id, scan) = loop {
      if depth > 64 {
        return None;
      }
      depth = depth.saturating_add(1);
      match plan.node(cur_id)? {
        PlanNode::Filter { input: next, pred } => {
          pred_li.push(*pred);
          cur_id = *next;
        }
        PlanNode::Scan(scan) => break (cur_id, scan),
        _ => return None,
      }
    };
    let lock = match plan.lock_li.as_slice() {
      [] => None,
      [spec] if spec.plan == scan_id => {
        let strength = match spec.strength {
          AstLockStrength::Update => StoreLockStrength::Update,
          AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
          AstLockStrength::Share => StoreLockStrength::Share,
          AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
        };
        let wait = match spec.wait {
          AstLockWait::Block => LockWait::Block,
          AstLockWait::NoWait => LockWait::NoWait,
          AstLockWait::SkipLocked => LockWait::SkipLocked,
        };
        Some((strength, wait))
      }
      _ => return None,
    };
    if scan.tier_policy != TierPolicy::HOT_ONLY
      || plan_has_tsvector_match(&plan_ref)
      || plan_uses_ext(&plan_ref)
    {
      return None;
    }
    let projection = extract_col_ref_li(&plan_ref, scan.col_li.clone()).ok()?;
    let col_cnt = projection.len();
    let item_li = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?;
    if item_li.is_empty() {
      return None;
    }
    let mut project_slot_li = Vec::with_capacity(item_li.len());
    let mut all_column = true;
    for item in item_li {
      match plan_ref.expr.node(item.expr) {
        Some(ExprNode::Column(slot)) => {
          let slot = *slot as usize;
          if slot >= col_cnt {
            return None;
          }
          project_slot_li.push(slot);
        }
        Some(_)
          if plain_pred(&plan_ref, item.expr, 0)
            && slots_within(&plan_ref.expr, item.expr, col_cnt, 0) =>
        {
          all_column = false;
        }
        _ => return None,
      }
    }
    let item_expr_li: Option<Vec<ExprId>> = if all_column {
      None
    } else {
      Some(item_li.iter().map(|item| item.expr).collect())
    };
    if all_column {
      project_slot_li.shrink_to_fit();
    } else {
      project_slot_li.clear();
    }
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    if pred_li.is_empty()
      || !pred_li.iter().all(|expr| plain_pred(&plan_ref, *expr, 0))
      || !pred_li
        .iter()
        .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    if meta.tier_policy != TierPolicy::HOT_ONLY
      || engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      return None;
    }
    let has_pk = pk_col_li(meta).is_some();
    let unique_index_li = eligible_unique_index_li(meta);
    if !has_pk && unique_index_li.is_empty() {
      return None;
    }
    let needs_effect = pred_li.iter().any(|expr| expr_needs_effect(&plan_ref, *expr, 0))
      || item_expr_li.as_ref().is_some_and(|li| li.iter().any(|expr| expr_needs_effect(&plan_ref, *expr, 0)));
    let has_param = has_slot_param(&plan_ref);
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    let is_identity_project = project_slot_li.len() == col_cnt
      && project_slot_li.iter().enumerate().all(|(slot, &project)| slot == project);
    Some(Rc::new(Self {
      store, has_pk, unique_index_li, lock, pred_li, projection,
      project_slot_li, item_expr_li, is_identity_project, limit, inner_limit, offset,
      needs_effect, has_param,
    }))
  }
}

/// Projects a decoded row into output order without cloning untouched columns.
///
/// An identity projection moves the row through; distinct slots move each value
/// out of the row; a repeated slot falls back to cloning because the earlier
/// occurrence already consumed its value. A non-column item list is evaluated
/// against the intact row.
fn project_row(fast: &PointSelectFastPlan, plan: &PlanRef<'_>, mut row: DataRow, slot: &SlotValue, env: EvalEnv<'_, NoSysView>) -> PgResult<DataRow> {
  if let Some(expr_li) = &fast.item_expr_li {
    let mut out = Vec::with_capacity(expr_li.len());
    for &expr in expr_li { out.push(eval_expr_env(plan, expr, &row, slot, env).map_err(exec_diag)?); }
    return Ok(out);
  }
  if fast.is_identity_project { return Ok(row); }
  let distinct = if row.len() <= 64 {
    let mut bits = 0_u64;
    fast.project_slot_li.iter().all(|&i| { let ok = i < row.len() && (bits & (1_u64 << i)) == 0; bits |= 1_u64 << (i & 63); ok })
  } else {
    let mut seen = vec![false; row.len()];
    fast.project_slot_li.iter().all(|&i| seen.get_mut(i).is_some_and(|f| !replace(f, true)))
  };
  let mut out = Vec::with_capacity(fast.project_slot_li.len());
  for &i in &fast.project_slot_li {
    out.push(if distinct {
      row.get_mut(i).map_or(OwnedDatum::Null, |c| replace(c, OwnedDatum::Null))
    } else {
      row.get(i).cloned().unwrap_or(OwnedDatum::Null)
    });
  }
  Ok(out)
}

struct OneRowCtx<'a> {
  keyspace_id: KeyspaceId,
  slot: &'a SlotValue,
  now_micro: i64,
  effect: Option<&'a RefCell<EvalEffect>>,
}

fn decode_filter_project_one(
  fast: &PointSelectFastPlan, plan_ref: &PlanRef<'_>, key: &[u8], raw: &[u8], ctx: OneRowCtx<'_>,
) -> PgResult<Vec<DataRow>> {
  let row = fast.store.decode_projected(raw, &fast.projection, RowKeyAad::new(ctx.keyspace_id, key)).map_err(store_error_diag)?;
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None, policy: dialect_policy::<PgDialect>(), now_micro: Some(ctx.now_micro), effect: ctx.effect,
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(plan_ref, *pred, &row, ctx.slot, env).map_err(exec_diag)? { return Ok(Vec::new()); }
  }
  Ok(vec![project_row(fast, plan_ref, row, ctx.slot, env)?])
}

fn filter_and_project_rows(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row_li: Vec<Option<DataRow>>,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
  fallback_on_miss: bool,
) -> PgResult<Option<Vec<DataRow>>> {
  let mut out_li = Vec::with_capacity(row_li.len());
  for row in row_li.into_iter().flatten() {
    let mut held = true;
    for pred in &fast.pred_li {
      if !predicate_holds_env(plan_ref, *pred, &row, slot, env).map_err(exec_diag)? { held = false; break; }
    }
    if held {
      out_li.push(project_row(fast, plan_ref, row, slot, env)?);
    } else if fallback_on_miss {
      // A concurrent update may have moved the unique key onto another row.
      return Ok(None);
    }
  }
  Ok(Some(out_li))
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to a primary-key or unique-index point set.
pub(crate) async fn execute_point_select_fast<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  super::analyze::check_one_table_priv_in(
    ctx.engine, ctx.auth, ctx.catalog.as_deref(), fast.store.meta(), PRIV_SELECT, ctx.backend_pid,
  )?;
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else { return Ok(None); };
  let plan_ref = PlanIr::as_ref(plan);
  let param_vec = if fast.has_param && !param_li.is_empty() { param_li.to_vec() } else { Vec::new() };
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = SlotValue { param_li: param_vec, effect, ..SlotValue::default() };
  let Some(probe) = resolve_point_probe(&plan_ref, fast, &slot, ctx.stmt_now_micro) else {
    return Ok(None);
  };
  let meta = fast.store.meta();
  let (row_li, is_unique_probe) = match probe {
    PointProbe::Pk(handle_li) => {
      if handle_li.is_empty() { return Ok(Some(Vec::new())); }
      let mut txn = ctx.txn.lock().await;
      let keyspace_id = txn.keyspace_id();
      txn.track_read(ReadShape::Point, meta.phys_table_id, meta.scope_id).await.map_err(store_error_diag)?;
      let row_li = if let Some((strength, policy)) = fast.lock {
        let key_li: Vec<Vec<u8>> = handle_li.iter().map(|handle| fast.store.row_key(handle)).collect();
        let raw_li = if let [key] = key_li.as_slice() {
          vec![txn.get_for_update_row(key, strength, policy).await.map_err(store_error_diag)?]
        } else {
          txn.batch_get_for_update(&key_li, strength, policy).await.map_err(store_error_diag)?
        };
        let mut out = Vec::with_capacity(raw_li.len());
        for (key, raw) in key_li.iter().zip(raw_li) {
          let Some(raw) = raw else {
            continue;
          };
          let aad = anydb_store::RowKeyAad::new(keyspace_id, key);
          out.push(Some(fast.store.decode_projected(&raw, &fast.projection, aad).map_err(store_error_diag)?));
        }
        out
      } else {
        fast.store.batch_get_projected_row_li(&mut txn, &handle_li, &fast.projection).await.map_err(store_error_diag)?
      };
      (row_li, false)
    }
    PointProbe::UniqueIndex { key, .. } => {
      let mut txn = ctx.txn.lock().await;
      let keyspace_id = txn.keyspace_id();
      txn.track_read(ReadShape::Predicate, meta.phys_table_id, meta.scope_id).await.map_err(store_error_diag)?;
      let Some(idx_val) = txn.get(&key).await.map_err(store_error_diag)? else {
        return Ok(Some(Vec::new()));
      };
      let handle = decode_unique_value(&idx_val, fast.store.handle_layout().handle_kind()).map_err(|err| store_error_diag(err.into()))?;
      let row_key = fast.store.row_key(&handle);
      let raw = if let Some((strength, policy)) = fast.lock {
        txn.get_for_update_row(&row_key, strength, policy).await.map_err(store_error_diag)?
      } else {
        txn.get(&row_key).await.map_err(store_error_diag)?
      };
      let row = match raw {
        Some(raw) => {
          let aad = anydb_store::RowKeyAad::new(keyspace_id, &row_key);
          Some(fast.store.decode_projected(&raw, &fast.projection, aad).map_err(store_error_diag)?)
        }
        None => None,
      };
      (vec![row], true)
    }
  };
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None, policy: dialect_policy::<PgDialect>(), now_micro: Some(ctx.stmt_now_micro),
    effect: fast.needs_effect.then_some(ctx.effect.as_ref()),
  };
  let mut out = filter_and_project_rows(fast, &plan_ref, row_li, &slot, env, is_unique_probe && fast.lock.is_some())?;
  if let (Some(rows), Some(limit)) = (out.as_mut(), resolved_limit) { rows.truncate(limit); }
  Ok(out)
}

/// Session facts the autocommit fast path needs before the bridge exists.
pub(crate) struct AutocommitSelectCtx<'a, B: KvClient = anydb_kv::TiKvClient> {
  /// Engine owning the storage backend.
  pub engine: &'a EngineCtx<B>,
  /// Effective session `timezone`, used by calendar predicates.
  pub time_zone: &'a str,
}

/// Performs a single-key leader read at `u64::MAX`, falling back to a real TSO on `KeyLocked`.
async fn autocommit_get_one<B: KvClient>(
  backend: &B,
  key: Vec<u8>,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  let raw_li = match backend.get(GetReq {
    key_li: vec![key.clone()], ts: u64::MAX, mode: ReadMode::Leader, budget, now: Instant::now(), request_source: None,
  }).await {
    Ok(raw_li) => raw_li,
    Err(KvError::KeyLocked(_)) => {
      let ts = backend.tso().await.map_err(|err| store_error_diag(err.into()))?;
      backend.get(GetReq {
        key_li: vec![key], ts, mode: ReadMode::Leader, budget, now: Instant::now(), request_source: None,
      }).await.map_err(|err| store_error_diag(err.into()))?
    }
    Err(err) => return Err(store_error_diag(err.into())),
  };
  Ok(raw_li.into_iter().next().flatten())
}

/// Performs a single-region multi-key leader read at `u64::MAX`, falling back
/// to a real TSO on `KeyLocked` or when the keys are not known to share one region.
async fn autocommit_get_many<B: KvClient>(
  backend: &B,
  key_li: Vec<Vec<u8>>,
  budget: TimeoutBudget,
) -> PgResult<Vec<Option<Vec<u8>>>> {
  let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  if backend.region_cnt(&key_ref_li) == Some(1) {
    match backend.get(GetReq {
      key_li: key_li.clone(), ts: u64::MAX, mode: ReadMode::Leader,
      budget, now: Instant::now(), request_source: None,
    }).await {
      Ok(raw_li) => return Ok(raw_li),
      Err(KvError::KeyLocked(_)) => {}
      Err(err) => return Err(store_error_diag(err.into())),
    }
  }
  let ts = backend.tso().await.map_err(|err| store_error_diag(err.into()))?;
  backend.get(GetReq {
    key_li, ts, mode: ReadMode::Leader, budget, now: Instant::now(), request_source: None,
  }).await.map_err(|err| store_error_diag(err.into()))
}

/// Executes a cached unlocked point select without opening a transaction.
pub(crate) async fn execute_point_select_autocommit<B: KvClient>(
  ctx: AutocommitSelectCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  stmt_now_micro: i64,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<DataRow>>> {
  if fast.lock.is_some() { return Ok(None); }
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else { return Ok(None); };
  if resolved_limit == Some(0) { return Ok(Some(Vec::new())); }
  let AutocommitSelectCtx { engine, time_zone } = ctx;
  let plan_ref = PlanIr::as_ref(plan);
  let effect_cell = fast.needs_effect.then(|| {
    let mut effect = EvalEffect::default();
    effect.set_time_zone_name(time_zone);
    Rc::new(RefCell::new(effect))
  });
  let param_vec = if fast.has_param && !param_li.is_empty() { param_li.to_vec() } else { Vec::new() };
  let slot = SlotValue { param_li: param_vec, effect: effect_cell.clone(), ..SlotValue::default() };
  let Some(probe) = resolve_point_probe(&plan_ref, fast, &slot, stmt_now_micro) else { return Ok(None); };
  let backend = engine.kv_backend();
  let keyspace_id = backend.keyspace().id();
  let (key_li, raw_li) = match probe {
    PointProbe::Pk(handle_li) => {
      if handle_li.is_empty() { return Ok(Some(Vec::new())); }
      if let [handle] = handle_li.as_slice() {
        let key = fast.store.row_key(handle);
        let Some(raw) = autocommit_get_one(&backend, key.clone(), budget).await? else { return Ok(Some(Vec::new())); };
        let one = OneRowCtx { keyspace_id, slot: &slot, now_micro: stmt_now_micro, effect: effect_cell.as_deref() };
        return Ok(Some(decode_filter_project_one(fast, &plan_ref, &key, &raw, one)?));
      }
      let key_li: Vec<Vec<u8>> = handle_li.iter().map(|handle| fast.store.row_key(handle)).collect();
      let raw_li = autocommit_get_many(&backend, key_li.clone(), budget).await?;
      (key_li, raw_li)
    }
    PointProbe::UniqueIndex { key, .. } => {
      let Some(idx_val) = autocommit_get_one(&backend, key, budget).await? else { return Ok(Some(Vec::new())); };
      let handle = decode_unique_value(&idx_val, fast.store.handle_layout().handle_kind()).map_err(|err| store_error_diag(err.into()))?;
      let row_key = fast.store.row_key(&handle);
      let Some(raw) = autocommit_get_one(&backend, row_key.clone(), budget).await? else { return Ok(Some(Vec::new())); };
      let one = OneRowCtx { keyspace_id, slot: &slot, now_micro: stmt_now_micro, effect: effect_cell.as_deref() };
      return Ok(Some(decode_filter_project_one(fast, &plan_ref, &row_key, &raw, one)?));
    }
  };
  let mut row_li = Vec::with_capacity(raw_li.len());
  for (key, raw) in key_li.iter().zip(raw_li) {
    let Some(raw) = raw else { continue; };
    let aad = anydb_store::RowKeyAad::new(keyspace_id, key);
    row_li.push(Some(fast.store.decode_projected(&raw, &fast.projection, aad).map_err(store_error_diag)?));
  }
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None, policy: dialect_policy::<PgDialect>(), now_micro: Some(stmt_now_micro), effect: effect_cell.as_deref(),
  };
  let mut out = filter_and_project_rows(fast, &plan_ref, row_li, &slot, env, false)?;
  if let (Some(rows), Some(limit)) = (out.as_mut(), resolved_limit) { rows.truncate(limit); }
  Ok(out)
}

fn lock_label(strength: StoreLockStrength) -> &'static str {
  match strength {
    StoreLockStrength::Update => " (FOR UPDATE)", StoreLockStrength::NoKeyUpdate => " (FOR NO KEY UPDATE)",
    StoreLockStrength::Share => " (FOR SHARE)", StoreLockStrength::KeyShare => " (FOR KEY SHARE)",
  }
}

type ExplainOptPair = (Box<str>, Box<str>);

impl PointSelectFastPlan {
  /// Annotates plain-text `EXPLAIN` output with `PointGet` / `BatchPointGet`
  /// when the reachable plan qualifies for the point-access fast path.
  pub(crate) fn annotate_explain<B: KvClient>(
    ctx: &BridgeCtx<'_, B>,
    plan: &PlanIr,
    option_li: &[ExplainOptPair],
    inner_root: PlanId,
    param_li: &[OwnedDatum],
    rendered: String,
  ) -> String {
    annotate_explain_point_access(ctx, plan, option_li, inner_root, param_li, rendered)
  }
}

fn annotate_explain_point_access<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  option_li: &[ExplainOptPair],
  inner_root: PlanId,
  param_li: &[OwnedDatum],
  rendered: String,
) -> String {
  let is_text = !option_li.iter().any(|(name, value)| {
    name.eq_ignore_ascii_case("format") && !value.eq_ignore_ascii_case("text")
  });
  let Some(catalog) = ctx.catalog.as_deref() else {
    return rendered;
  };
  if !is_text {
    return rendered;
  }
  let mut inner_plan = plan.clone().with_root(inner_root);
  inner_plan.stmt_kind = StmtKind::Select;
  let inner_rc = Rc::new(inner_plan);
  let Some(fast) = PointSelectFastPlan::build(&inner_rc, catalog, ctx.engine) else {
    return rendered;
  };
  let plan_ref = PlanIr::as_ref(&inner_rc);
  let param_vec = if fast.has_param && !param_li.is_empty() { param_li.to_vec() } else { Vec::new() };
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = SlotValue { param_li: param_vec, effect, ..SlotValue::default() };
  let Some(probe) = resolve_point_probe(&plan_ref, &fast, &slot, ctx.stmt_now_micro) else {
    return rendered;
  };
  let table = fast.store.meta().name.as_str();
  let suffix = fast.lock.map_or("", |(strength, _)| lock_label(strength));
  let replacement = match probe {
    PointProbe::Pk(handle_li) if handle_li.len() > 1 => {
      format!("BatchPointGet on {table} (keys={}){suffix}", handle_li.len())
    }
    PointProbe::Pk(_) => format!("PointGet on {table}{suffix}"),
    PointProbe::UniqueIndex { index_name, .. } => {
      format!("PointGet on {table} using {index_name}{suffix}")
    }
  };
  let seq_target = format!("Seq Scan on {table}");
  let idx_prefix = format!("Index Scan on {table} using ");
  let mut replaced = false;
  let out_li: Vec<String> = rendered
    .lines()
    .map(|line| {
      if !replaced && let Some(pos) = line.find(&seq_target) {
        replaced = true;
        return format!("{}{replacement}{}", &line[..pos], &line[pos + seq_target.len()..]);
      }
      if !replaced && let Some(pos) = line.find(&idx_prefix) {
        replaced = true;
        return format!("{}{replacement}", &line[..pos]);
      }
      line.to_owned()
    })
    .collect();
  out_li.join("\n")
}
