//! Cached primary-key point read fast path.
//!
//! A point select is fully described by the bound plan and the catalog snapshot
//! it was prepared against. Resolving the store and the projection slots once
//! lets a cache hit skip the splitter, the compiler and the generic row
//! pipeline. An autocommit statement can even skip the transaction entirely.
use anydb_exec::predicate_holds_env;
use anydb_kv::{GetReq, KvClient, KvError};
use anydb_plan::{CatalogView, StmtKind};
use anydb_sql_dialect::NoSysView;

use super::{prelude::*, *};
use crate::{engine::PRIV_SELECT, sql::diag::store_error_diag};

/// Pre-resolved executor metadata of a single-table primary-key point select.
///
/// The binder output of `SELECT ... WHERE pk = ...` is stable for the whole
/// catalog epoch, so the table store, the scan projection and the predicate
/// list are resolved once at prepare time. A cache hit then reads the row and
/// projects it without running the splitter, the compiler or a `PhysExec<B>` tree.
pub(crate) struct PointSelectFastPlan {
  /// Store bound to the pinned table descriptor.
  pub store: TableStore,
  /// Scan and post-scan predicates, all of which must hold for the row.
  pub pred_li: Vec<ExprId>,
  /// Columns decoded from the stored row.
  pub projection: Vec<ColId>,
  /// Scan slots of the final projection, in output order.
  pub project_slot_li: Vec<usize>,
  /// Non-column projection expressions evaluated against the decoded row.
  pub item_expr_li: Option<Vec<ExprId>>,
  /// Whether the final projection is the decoded row in scan order.
  pub is_identity_project: bool,
  /// Constant `LIMIT`, applied after every matched row is projected.
  pub limit: Option<usize>,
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
  if depth > 64 {
    return false;
  }
  match plan.expr.node(expr) {
    Some(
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
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_),
    ) => true,
    Some(ExprNode::Param(slot)) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(Slot::Literal(_) | Slot::Param(_))
    ),
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      plain_pred(plan, *arg, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      plain_pred(plan, *left, depth.saturating_add(1))
        && plain_pred(plan, *right, depth.saturating_add(1))
    }
    _ => false,
  }
}

/// Whether every column reference of `expr` addresses the decoded row.
pub(super) fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(ExprNode::Column(slot)) => (*slot as usize) < col_cnt,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      slots_within(ir, *arg, col_cnt, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      slots_within(ir, *left, col_cnt, depth.saturating_add(1))
        && slots_within(ir, *right, col_cnt, depth.saturating_add(1))
    }
    _ => true,
  }
}

/// Evaluates a non-negative integer literal, or returns `None` for any other
/// expression so a parameterized `LIMIT`/`OFFSET` keeps the generic path.
fn literal_nonneg(plan: &PlanRef<'_>, expr: ExprId) -> Option<u64> {
  match plan.expr.node(expr)? {
    ExprNode::Int1(value) => u64::try_from(*value).ok(),
    ExprNode::Uint1(value) => Some(u64::from(*value)),
    ExprNode::Int2(value) => u64::try_from(*value).ok(),
    ExprNode::Uint2(value) => Some(u64::from(*value)),
    ExprNode::Int4(value) => u64::try_from(*value).ok(),
    ExprNode::Uint4(value) => Some(u64::from(*value)),
    ExprNode::Int8(value) => u64::try_from(*value).ok(),
    ExprNode::Uint8(value) => Some(*value),
    _ => None,
  }
}

impl PointSelectFastPlan {
  /// Recognizes the single-table point-select shape and resolves its metadata.
  pub(crate) fn build<B: KvClient>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B>,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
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
    // A constant `LIMIT`/`OFFSET` above the projection only truncates the
    // matched rows; a parameterized or non-zero offset keeps the generic path.
    let (project_id, limit) = match plan.node(root)? {
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() {
          return None;
        }
        if let Some(offset) = offset
          && literal_nonneg(&plan_ref, *offset) != Some(0)
        {
          return None;
        }
        let limit = match limit {
          Some(expr) => Some(usize::try_from(literal_nonneg(&plan_ref, *expr)?).ok()?),
          None => None,
        };
        (*input, limit)
      }
      _ => (root, None),
    };
    let expected_node_cnt = if project_id == root { 3 } else { 4 };
    if plan.node_li.len() != expected_node_cnt {
      return None;
    }
    let PlanNode::Project {
      input: filter_id,
      item_li,
    } = plan.node(project_id)?
    else {
      return None;
    };
    let PlanNode::Filter {
      input: scan_id,
      pred,
    } = plan.node(*filter_id)?
    else {
      return None;
    };
    let PlanNode::Scan(scan) = plan.node(*scan_id)? else {
      return None;
    };
    if !scan.sys_col_li.is_empty()
      || scan.tier_policy != TierPolicy::HOT_ONLY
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
        // A plain expression is evaluated against the decoded row, so a
        // function call or a column outside the scan stays on the generic path.
        Some(_)
          if plain_pred(&plan_ref, item.expr, 0)
            && slots_within(&plan_ref.expr, item.expr, col_cnt, 0) =>
        {
          all_column = false;
        }
        _ => return None,
      }
    }
    let item_expr_li = if all_column {
      None
    } else {
      Some(item_li.iter().map(|item| item.expr).collect())
    };
    if all_column {
      project_slot_li.shrink_to_fit();
    } else {
      project_slot_li.clear();
    }
    let mut pred_li = vec![*pred];
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    // A function call could read session or cluster state that only the full
    // executor binds; keep those predicates on the generic path.
    if !pred_li.iter().all(|expr| plain_pred(&plan_ref, *expr, 0)) {
      return None;
    }
    if !pred_li
      .iter()
      .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    // A partitioned table stores its rows in child tables, so a point read of
    // the parent's store would miss them; the generic path routes the key.
    if meta.tier_policy != TierPolicy::HOT_ONLY
      || engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      return None;
    }
    pk_col_li(meta)?;
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    let is_identity_project = project_slot_li.len() == col_cnt
      && project_slot_li
        .iter()
        .enumerate()
        .all(|(slot, &project)| slot == project);
    Some(Rc::new(Self {
      store,
      pred_li,
      projection,
      project_slot_li,
      item_expr_li,
      is_identity_project,
      limit,
    }))
  }
}

/// Projects a decoded row into output order without cloning untouched columns.
///
/// An identity projection moves the row through; distinct slots move each value
/// out of the row; a repeated slot falls back to cloning because the earlier
/// occurrence already consumed its value. A non-column item list is evaluated
/// against the intact row.
fn project_row(
  fast: &PointSelectFastPlan,
  plan: &PlanRef<'_>,
  row: DataRow,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
) -> PgResult<DataRow> {
  if let Some(expr_li) = &fast.item_expr_li {
    let mut out = Vec::with_capacity(expr_li.len());
    for &expr in expr_li {
      out.push(eval_expr_env(plan, expr, &row, slot, env).map_err(exec_diag)?);
    }
    return Ok(out);
  }
  if fast.is_identity_project {
    return Ok(row);
  }
  let mut seen = vec![false; row.len()];
  let mut distinct = true;
  for &slot in &fast.project_slot_li {
    match seen.get_mut(slot) {
      Some(flag) if !*flag => *flag = true,
      _ => {
        distinct = false;
        break;
      }
    }
  }
  Ok(if distinct {
    let mut value_li: Vec<Option<OwnedDatum>> = row.into_iter().map(Some).collect();
    fast
      .project_slot_li
      .iter()
      .map(|&slot| {
        value_li
          .get_mut(slot)
          .and_then(Option::take)
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  } else {
    fast
      .project_slot_li
      .iter()
      .map(|&slot| row.get(slot).cloned().unwrap_or(OwnedDatum::Null))
      .collect()
  })
}

/// Applies the constant `LIMIT` of a fast plan.
fn apply_limit(fast: &PointSelectFastPlan, mut row_li: Vec<DataRow>) -> Vec<DataRow> {
  if let Some(limit) = fast.limit {
    row_li.truncate(limit);
  }
  row_li
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to a primary-key point set.
pub(crate) async fn execute_point_select_fast<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  super::analyze::check_one_table_priv_in(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let plan_ref = PlanIr::as_ref(plan);
  // The key predicate may cast a calendar value, so constant folding needs the
  // session effect that carries the statement time zone.
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  if handle_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  // One batched fetch answers every key of an `IN` list in a single round trip.
  let row_li = {
    let mut txn = ctx.txn.lock().await;
    fast
      .store
      .batch_get_projected_row_li(&mut txn, &handle_li, &fast.projection)
      .await
      .map_err(store_error_diag)?
  };
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: Some(ctx.effect.as_ref()),
  };
  let mut out_li = Vec::with_capacity(row_li.len());
  for row in row_li.into_iter().flatten() {
    let mut held = true;
    for pred in &fast.pred_li {
      if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
        held = false;
        break;
      }
    }
    if held {
      out_li.push(project_row(fast, &plan_ref, row, &slot, env)?);
    }
  }
  Ok(Some(apply_limit(fast, out_li)))
}

/// Session facts the autocommit fast path needs before the bridge exists.
pub(crate) struct AutocommitSelectCtx<'a, B: KvClient = anydb_kv::TiKvClient> {
  /// Engine owning the storage backend.
  pub engine: &'a EngineCtx<B>,
  /// Effective session `timezone`, used by calendar predicates.
  pub time_zone: &'a str,
}

/// Executes a cached point select without opening a transaction.
///
/// Autocommit has no overlay and no commit, so one snapshot read at a fresh
/// timestamp answers the statement. Every part of the fast plan was checked to
/// be host-free at build time, so no session transaction is observable.
pub(crate) async fn execute_point_select_autocommit<B: KvClient>(
  ctx: AutocommitSelectCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  stmt_now_micro: i64,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<DataRow>>> {
  let AutocommitSelectCtx { engine, time_zone } = ctx;
  let plan_ref = PlanIr::as_ref(plan);
  // The autocommit fast path runs before the bridge exists, so it rebuilds the
  // session effect from the effective `timezone` for calendar predicates.
  let mut effect = EvalEffect::default();
  effect.set_time_zone_name(time_zone);
  let effect_cell = Rc::new(RefCell::new(effect));
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&effect_cell)),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(stmt_now_micro),
  ) else {
    return Ok(None);
  };
  if handle_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let backend = engine.kv_backend();
  // A single-key leader point read skips PD TSO by probing at `u64::MAX`.
  // When that key carries an active lock, `get_one` returns `KeyLocked`
  // without invoking `CheckTxnStatus(u64::MAX)` so we fetch a real timestamp
  // and retry through normal lock resolution.
  let raw_li = if let [handle] = handle_li.as_slice() {
    match backend
      .get(GetReq {
        key_li: vec![fast.store.row_key(handle)],
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await
    {
      Ok(raw_li) => raw_li,
      Err(KvError::KeyLocked(_)) => {
        let ts = backend
          .tso()
          .await
          .map_err(|err| store_error_diag(err.into()))?;
        backend
          .get(GetReq {
            key_li: vec![fast.store.row_key(handle)],
            ts,
            mode: ReadMode::Leader,
            budget,
            now: Instant::now(),
            request_source: None,
          })
          .await
          .map_err(|err| store_error_diag(err.into()))?
      }
      Err(err) => return Err(store_error_diag(err.into())),
    }
  } else {
    let ts = backend
      .tso()
      .await
      .map_err(|err| store_error_diag(err.into()))?;
    // One snapshot round trip answers every key of an `IN` list.
    backend
      .get(GetReq {
        key_li: handle_li
          .iter()
          .map(|handle| fast.store.row_key(handle))
          .collect(),
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| store_error_diag(err.into()))?
  };
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(stmt_now_micro),
    effect: Some(&effect_cell),
  };
  let mut out_li = Vec::with_capacity(raw_li.len());
  for raw in raw_li.into_iter().flatten() {
    let row = fast
      .store
      .decode_projected(&raw, &fast.projection)
      .map_err(store_error_diag)?;
    let mut held = true;
    for pred in &fast.pred_li {
      if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
        held = false;
        break;
      }
    }
    if held {
      out_li.push(project_row(fast, &plan_ref, row, &slot, env)?);
    }
  }
  Ok(Some(apply_limit(fast, out_li)))
}
