//! `EXPLAIN` rendering and runtime statistics.

use anydb_base::DatabaseId;
use anydb_expr::ColumnHint;
use anydb_gen::ExplainFormat;
use anydb_plan::{
  column_hint,
  ir::SortKey,
  opt::{
    ExistsBoundOp, ExistsPartialAggSpec, JoinKindPlan, PlanCost, ReadStrategy, ReorderReport,
    order::resolve_sort,
  },
};
use anydb_spi_kv::KvStore;

use super::{ctx::split_plan_leaves, prelude::*, *};
use crate::engine::OrgId;

pub(super) type ExplainOptionItem = (Box<str>, Box<str>);

/// Renders `EXPLAIN` / `EXPLAIN (TIKV)` / `EXPLAIN ANALYZE` using real splitter metadata.
pub(crate) async fn execute_explain<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  option_li: &[ExplainOptionItem],
  inner_root: PlanId,
  param_li: Vec<OwnedDatum>,
) -> PgResult<String> {
  Box::pin(async move {
    let mapped: Vec<(String, String)> = option_li
      .iter()
      .map(|(name, value)| (name.to_string(), value.to_string()))
      .collect();
    let option = ExplainOption::from_option_li(mapped)
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;

    check_billing_privilege(plan, ctx.auth)?;
    let mut inner_plan = plan.clone().with_root(inner_root);
    if !matches!(
      inner_plan.node(inner_root),
      Some(
        PlanNode::Insert(_)
          | PlanNode::Update(_)
          | PlanNode::Delete(_)
          | PlanNode::Merge(_)
          | PlanNode::Copy(_)
          | PlanNode::Ddl(_)
          | PlanNode::Explain(_)
      )
    ) {
      inner_plan.stmt_kind = StmtKind::Select;
    }
    let stats_cat = stats::load_stats_catalog(ctx, &inner_plan).await?;
    let meta_map = stats::collect_table_meta_map(ctx, &inner_plan);
    let reorder_report =
      stats::optimize_plan_with_stats(ctx, &mut inner_plan, &param_li, &stats_cat, &meta_map);
    let opt_root = inner_plan.root();
    let inner_ref = PlanIr::as_ref(&inner_plan);
    let mut leaf_li = split_plan_leaves(ctx, &inner_ref, opt_root, &param_li)?;
    if option.scan {
      rewrite_exists_partial_leaves(ctx, &inner_ref, &reorder_report, &param_li, &mut leaf_li);
    }
    let fallback_pushdown = if leaf_li.is_empty() {
      let split_ctx = build_splitter_ctx_for_leaf(ctx, &inner_ref, opt_root, &param_li);
      Some(
        PushdownSplitter::<PgDialect>::new(inner_ref, split_ctx)
          .split(opt_root)
          .map_err(plan_diag_err)?,
      )
    } else {
      None
    };
    let pushdown = leaf_li
      .first()
      .map(|leaf| &leaf.plan)
      .or(fallback_pushdown.as_ref());
    let scan_stat =
      (option.analyze && option.scan).then(|| Rc::new(RefCell::new(ScanRuntimeStat::default())));

    let mut explain_plan = inner_plan.clone();
    annotate_explain_index_scans(ctx, &mut explain_plan, &param_li, Some(&stats_cat));
    for node in &mut explain_plan.node_li {
      if let PlanNode::Scan(scan) = node
        && let Ok(meta) = ctx.table_meta(scan.table_id)
        && ctx
          .engine
          .tier2
          .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
      {
        scan.order_li.clear();
      }
    }
    elide_explain_redundant_sort(&mut explain_plan, |dir| {
      anydb_exec::default_null_order::<PgDialect>(dir)
    });
    let explain_ref = PlanIr::as_ref(&explain_plan);
    let cost_li = OptimizerPipeline::estimate_cost(
      &explain_ref,
      opt_root,
      &stats_cat,
      Some(&reorder_report.join_kind_li),
    );
    let stat_src = if option.analyze {
      // `ANALYZE` actually runs the statement, including any data-modifying
      // CTE, so table privileges are enforced before the first write.
      check_plan_table_priv_with_transition_in(
        ctx.engine,
        ctx.auth,
        ctx.catalog.as_deref(),
        plan,
        ctx.transition_table_map.as_deref(),
        ctx.backend_pid,
      )?;
      let started = Instant::now();
      let row_li = execute_query_plan(ctx, &inner_plan, param_li, None, scan_stat.clone()).await?;
      let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
      AnalyzeStatSrc {
        stat: Some(NodeStat {
          startup_ms: 0.0,
          total_ms: elapsed_ms,
          row_cnt: u64::try_from(row_li.len()).unwrap_or(u64::MAX),
          loop_cnt: 1,
          ..NodeStat::default()
        }),
        root: opt_root,
        cost_li,
        join_kind_li: reorder_report.join_kind_li,
      }
    } else {
      AnalyzeStatSrc {
        stat: None,
        root: opt_root,
        cost_li,
        join_kind_li: reorder_report.join_kind_li,
      }
    };

    let stat_guard = scan_stat.as_ref().map(|stat| stat.borrow());
    let scan_explain = pushdown.map(|push| ScanExplain::from_pushdown(push, stat_guard.as_deref()));
    let name_src = build_explain_name_src(ctx.engine, ctx.auth);
    let mut rendered = explain(
      &explain_ref,
      &option,
      &name_src,
      &stat_src,
      option.scan.then_some(scan_explain.as_ref()).flatten(),
    )
    .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))?;
    if option.scan && option.format == ExplainFormat::Text && leaf_li.len() > 1 {
      for extra in &leaf_li[1..] {
        let extra_dag = ScanExplain::from_pushdown(&extra.plan, None);
        if extra_dag.operator_li.is_empty() {
          continue;
        }
        let ops: Vec<String> = extra_dag
          .operator_li
          .iter()
          .map(|op| {
            if op.detail_li.is_empty() {
              op.op.clone()
            } else {
              let detail: Vec<String> = op
                .detail_li
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
              format!("{} {}", op.op, detail.join(" "))
            }
          })
          .collect();
        rendered.push_str(&format!("\nLeaf Scan: {}", ops.join(" -> ")));
      }
    }
    Ok(rendered)
  })
  .await
}

/// Whether `input` already provides the ordering required by a `Sort`, using
/// the retained physical-order contract resolution API.
fn explain_input_sorted(
  plan: &PlanRef<'_>,
  input: PlanId,
  key_slice: &[SortKey],
  resolve_null: &impl Fn(anydb_sql_ir::SortDir) -> anydb_sql_ir::NullOrder,
) -> bool {
  let Some(contract) = resolve_sort(plan, input, key_slice, resolve_null) else {
    return false;
  };
  if contract.is_guaranteed() {
    return true;
  }
  let Some(leaf) = contract.leaf_opt() else {
    return false;
  };
  match plan.node(leaf) {
    Some(PlanNode::Scan(scan)) => contract.accepts_any(&scan.order_li),
    Some(PlanNode::IndexScan(scan)) => contract.accepts_any(&scan.order_li),
    _ => false,
  }
}

/// Removes redundant `Sort` nodes from a clone used only for `EXPLAIN`
/// rendering and cost display.
fn elide_explain_redundant_sort(
  plan: &mut PlanIr,
  resolve_null: impl Fn(anydb_sql_ir::SortDir) -> anydb_sql_ir::NullOrder,
) {
  let node_cnt = plan.node_li.len();
  let (mut elided, mut bypass) = (vec![false; node_cnt], vec![None; node_cnt]);
  loop {
    let mut changed = false;
    {
      let view = plan.as_ref();
      for idx in 0..node_cnt {
        if elided[idx] {
          continue;
        }
        let Some(PlanNode::Sort { input, key_li }) = view.node(PlanId(idx as u32)) else {
          continue;
        };
        let Some(key_slice) = view
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          continue;
        };
        if explain_input_sorted(&view, *input, key_slice, &resolve_null) {
          elided[idx] = true;
          bypass[idx] = Some(*input);
          changed = true;
        }
      }
    }
    if !changed {
      break;
    }
    apply_explain_sort_bypass(plan, node_cnt, &elided, &bypass);
  }
}

fn explain_canonical_sort_id(mut id: PlanId, elided: &[bool], bypass: &[Option<PlanId>]) -> PlanId {
  for _ in 0..elided.len().max(1) {
    let idx = id.index();
    if !elided.get(idx).copied().unwrap_or(false) {
      break;
    }
    let Some(next) = bypass.get(idx).copied().flatten() else {
      break;
    };
    id = next;
  }
  id
}

fn apply_explain_sort_bypass(
  plan: &mut PlanIr,
  node_cnt: usize,
  elided: &[bool],
  bypass: &[Option<PlanId>],
) {
  let canonical = |id: PlanId| explain_canonical_sort_id(id, elided, bypass);
  for node in plan.node_li.iter_mut().take(node_cnt) {
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } => *input = canonical(*input),
      PlanNode::CteRef(input) => *input = canonical(*input),
      PlanNode::Aggregate(agg) => agg.input = canonical(agg.input),
      PlanNode::Window(win) => win.input = canonical(win.input),
      PlanNode::Join(join) => {
        join.left = canonical(join.left);
        join.right = canonical(join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        *left = canonical(*left);
        *right = canonical(*right);
      }
      PlanNode::Explain(exp) => exp.input = canonical(exp.input),
      _ => {}
    }
  }
  plan.node_li.truncate(node_cnt);
  plan.root = canonical(plan.root);
}

pub(super) fn build_explain_name_src<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
) -> ExplainNameSrc {
  let dir = engine.catalog.dir.borrow();
  let mut relation_li = HashMap::new();
  let mut index_li = HashMap::new();
  for (name, table) in dir.table_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
    let schema = dir
      .schema_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        table.meta.schema_id,
      )
      .map_or("public", |schema| schema.name.as_str());
    relation_li.insert(table.meta.table_id, RelationName::new(schema, name));
    for index in &table.meta.index_li {
      index_li.insert(index.index_id, index.name.as_str().to_owned());
    }
  }
  let view_li = RELATION_LI
    .iter()
    .map(|spec| (spec.oid, RelationName::new(spec.schema, spec.name)))
    .collect();
  ExplainNameSrc {
    relation_li,
    index_li,
    view_li,
  }
}

pub(super) struct ExplainNameSrc {
  pub(super) relation_li: HashMap<TableId, RelationName>,
  pub(super) index_li: HashMap<IndexId, String>,
  pub(super) view_li: HashMap<u32, RelationName>,
}

impl ExplainName for ExplainNameSrc {
  fn relation(&self, table_id: TableId) -> Option<&RelationName> {
    self.relation_li.get(&table_id)
  }

  fn index_name(&self, index_id: IndexId) -> Option<&str> {
    self.index_li.get(&index_id).map(String::as_str)
  }

  fn view(&self, view_id: u32) -> Option<&RelationName> {
    self.view_li.get(&view_id)
  }
}

pub(super) struct AnalyzeStatSrc {
  pub(super) stat: Option<NodeStat>,
  pub(super) root: PlanId,
  pub(super) cost_li: HashMap<PlanId, PlanCost>,
  pub(super) join_kind_li: HashMap<PlanId, JoinKindPlan>,
}

impl ExplainStat for AnalyzeStatSrc {
  fn node(&self, id: PlanId) -> NodeStat {
    if id == self.root {
      self.stat.unwrap_or_default()
    } else {
      NodeStat::default()
    }
  }

  fn cost(&self, id: PlanId) -> Option<PlanCost> {
    self.cost_li.get(&id).copied()
  }

  fn join_kind(&self, id: PlanId) -> Option<JoinKindPlan> {
    self.join_kind_li.get(&id).copied()
  }
}

/// Computes which output slots of `scan_id` are actually referenced by its
/// enclosing filter/project/aggregate chain so unreferenced columns can be skipped
/// during `decode_row`.
pub(super) fn compute_scan_used_slot_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_width: usize,
) -> Option<Vec<usize>> {
  if plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_)))
  {
    return None;
  }
  let mut used: Vec<usize> = Vec::new();
  if let Some(PlanNode::Scan(scan)) = plan.node(scan_id)
    && let Some(filter) = scan.filter
  {
    collect_expr_col(plan, filter, scan_width, &mut used);
  }
  let mut cur = scan_id;
  loop {
    let parent_id = unique_plan_parent(plan, cur)?;
    match plan.node(parent_id)? {
      PlanNode::Filter { pred, .. } => {
        collect_expr_col(plan, *pred, scan_width, &mut used);
        cur = parent_id;
      }
      PlanNode::Project { item_li, .. } => {
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        for item in slice {
          collect_expr_col(plan, item.expr, scan_width, &mut used);
        }
        break;
      }
      PlanNode::Aggregate(agg) => {
        let group_slice = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        for &expr in group_slice {
          collect_expr_col(plan, expr, scan_width, &mut used);
        }
        let agg_ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
        for &idx in agg_ref_slice {
          let item = plan.agg_item_li.get(idx as usize)?;
          if let Some(arg) = item.arg {
            collect_expr_col(plan, arg, scan_width, &mut used);
          }
          if let Some(delim) = item.delim {
            collect_expr_col(plan, delim, scan_width, &mut used);
          }
          if let Some(filter) = item.filter {
            collect_expr_col(plan, filter, scan_width, &mut used);
          }
        }
        break;
      }
      _ => return None,
    }
  }
  used.sort_unstable();
  used.dedup();
  Some(used)
}

pub(super) fn unique_plan_parent(plan: &PlanRef<'_>, child: PlanId) -> Option<PlanId> {
  let mut found: Option<PlanId> = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses_child = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == child,
      PlanNode::Aggregate(agg) => agg.input == child,
      PlanNode::Window(win) => win.input == child,
      PlanNode::Join(join) => join.left == child || join.right == child,
      PlanNode::SetOp { left, right, .. } => *left == child || *right == child,
      PlanNode::Insert(ins) => ins.source_plan == Some(child),
      PlanNode::Update(upd) => plan
        .plan_ref_li
        .get(upd.from_plan_li.start as usize..upd.from_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Delete(del) => plan
        .plan_ref_li
        .get(del.using_plan_li.start as usize..del.using_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Merge(m) => m.source == child,
      PlanNode::Copy(c) => c.query == Some(child),
      PlanNode::Explain(e) => e.input == child,
      PlanNode::SingleRow
      | PlanNode::Scan(_)
      | PlanNode::IndexScan(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::Ddl(_) => false,
    };
    if uses_child {
      if found.is_some() {
        return None;
      }
      found = u32::try_from(idx).ok().map(PlanId);
    }
  }
  found
}

/// Computes the output column count of `node_id` for semi-join column splitting.
fn explain_plan_width(plan: &PlanRef<'_>, node_id: PlanId) -> Option<usize> {
  match plan.node(node_id)? {
    PlanNode::Scan(scan) => Some(
      scan
        .col_li
        .end
        .saturating_sub(scan.col_li.start) as usize
        + scan.sys_col_li.len(),
    ),
    PlanNode::IndexScan(scan) => Some(
      scan
        .col_li
        .end
        .saturating_sub(scan.col_li.start) as usize
        + scan.sys_col_li.len(),
    ),
    PlanNode::ViewScan(view) => Some(view.col_len as usize),
    PlanNode::SysViewScan(view) => Some(view.col_len as usize),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::CteRef(input) => explain_plan_width(plan, *input),
    PlanNode::Project { item_li, .. } => {
      Some(item_li.end.saturating_sub(item_li.start) as usize)
    }
    PlanNode::Aggregate(agg) => Some(
      agg.group_li.end.saturating_sub(agg.group_li.start) as usize
        + agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize,
    ),
    PlanNode::Window(win) => {
      let in_w = explain_plan_width(plan, win.input)?;
      Some(in_w + win.window_li.end.saturating_sub(win.window_li.start) as usize)
    }
    PlanNode::Join(join) => {
      if join.kind.emits_left_only() {
        explain_plan_width(plan, join.left)
      } else if join.kind.is_outer_semi() {
        explain_plan_width(plan, join.left).map(|w| w + 1)
      } else {
        Some(explain_plan_width(plan, join.left)? + explain_plan_width(plan, join.right)?)
      }
    }
    PlanNode::SetOp { left, .. } => explain_plan_width(plan, *left),
    PlanNode::Values(vals) => Some(vals.col_len as usize),
    PlanNode::SingleRow => Some(0),
    PlanNode::Lateral { input, .. } => explain_plan_width(plan, *input),
    _ => None,
  }
}

/// Annotates `EXPLAIN (SCAN)` leaf pushdowns with `PartialAgg` when a decorrelated
/// `Semi`/`AntiSemi` join lowers its right base-table scan through `ExistsPartialAggSpec`.
fn rewrite_exists_partial_leaves<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  reorder_report: &ReorderReport,
  param_li: &[OwnedDatum],
  leaf_li: &mut [LeafPushdown],
) {
  for (idx, node) in plan.node_li.iter().enumerate() {
    let PlanNode::Join(join) = node else {
      continue;
    };
    let Some(join_id) = u32::try_from(idx).ok().map(PlanId) else {
      continue;
    };
    if !matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi)
      || reorder_report.semi_build_left_li.contains(&join_id)
    {
      continue;
    }
    let Some(on_expr) = join.on else {
      continue;
    };
    let Some(PlanNode::Scan(scan)) = plan.node(join.right) else {
      continue;
    };
    if plan.is_rls_scan(join.right)
      || !scan.sys_col_li.is_empty()
      || scan_lock_of(plan, join.right).is_some()
    {
      continue;
    }
    let Ok(meta) = ctx.table_meta(scan.table_id) else {
      continue;
    };
    if ctx
      .engine
      .tier2
      .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
      || !splitter_ctx::table_scan_pushdown_ok(plan, scan, &meta)
    {
      continue;
    }
    let Some(left_width) = explain_plan_width(plan, join.left) else {
      continue;
    };
    let Some(col_ref_li) = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
    else {
      continue;
    };
    let col_hint_li: Vec<ColumnHint> = col_ref_li
      .iter()
      .map(|col_id| {
        meta
          .column(*col_id)
          .map_or_else(|| ColumnHint::new(SqlType::Unknown), column_hint)
      })
      .collect();
    let pk_col_id_li = scan
      .key_slot
      .and_then(|slot| col_ref_li.get(slot as usize).copied())
      .map_or_else(Vec::new, |col| vec![col]);

    let mut conjunct_li = Vec::new();
    let mut stack = vec![on_expr];
    while let Some(id) = stack.pop() {
      match plan.expr.node(id) {
        Some(ExprNode::And(left, right)) => {
          stack.push(*right);
          stack.push(*left);
        }
        Some(_) => conjunct_li.push(id),
        None => break,
      }
    }
    let mut key_slot_li = Vec::new();
    let mut residual_li = Vec::new();
    for expr_id in conjunct_li {
      if let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan.expr.node(expr_id)
        && let (Some(ExprNode::Column(l_col)), Some(ExprNode::Column(r_col))) =
          (plan.expr.node(*left), plan.expr.node(*right))
      {
        let (l_idx, r_idx) = (*l_col as usize, *r_col as usize);
        if l_idx < left_width && r_idx >= left_width {
          if let Ok(slot) = u32::try_from(r_idx - left_width) {
            key_slot_li.push(slot);
            continue;
          }
        } else if r_idx < left_width
          && l_idx >= left_width
          && let Ok(slot) = u32::try_from(l_idx - left_width)
        {
          key_slot_li.push(slot);
          continue;
        }
      }
      residual_li.push(expr_id);
    }
    if key_slot_li.is_empty() {
      continue;
    }
    let target_buf: [(u32, SqlType, ExistsBoundOp); 1];
    let target_slice = match residual_li.as_slice() {
      [] => &[][..],
      [res_id] => {
        let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(*res_id) else {
          continue;
        };
        let (Some(ExprNode::Column(l_col)), Some(ExprNode::Column(r_col))) =
          (plan.expr.node(*left), plan.expr.node(*right))
        else {
          continue;
        };
        let (l_idx, r_idx) = (*l_col as usize, *r_col as usize);
        let (val_slot, canon_op) = if l_idx >= left_width && r_idx < left_width {
          (l_idx - left_width, *op)
        } else if r_idx >= left_width && l_idx < left_width {
          let flipped = match op {
            BinaryOp::Lt => BinaryOp::Gt,
            BinaryOp::Le => BinaryOp::Ge,
            BinaryOp::Gt => BinaryOp::Lt,
            BinaryOp::Ge => BinaryOp::Le,
            BinaryOp::Ne => BinaryOp::Ne,
            _ => continue,
          };
          (r_idx - left_width, flipped)
        } else {
          continue;
        };
        let bound_op = match canon_op {
          BinaryOp::Ne => ExistsBoundOp::MinMax,
          BinaryOp::Lt | BinaryOp::Le => ExistsBoundOp::Min,
          BinaryOp::Gt | BinaryOp::Ge => ExistsBoundOp::Max,
          _ => continue,
        };
        let Some(val_hint) = col_hint_li.get(val_slot) else {
          continue;
        };
        if val_hint.kind == SqlType::Unknown
          || plan.expr_ty(*left).sql_type != plan.expr_ty(*right).sql_type
        {
          continue;
        }
        let Ok(val_slot_u32) = u32::try_from(val_slot) else {
          continue;
        };
        target_buf = [(val_slot_u32, val_hint.kind, bound_op)];
        &target_buf[..]
      }
      _ => continue,
    };
    let Some(spec) =
      ExistsPartialAggSpec::analyze_bounds(plan, join.right, &key_slot_li, target_slice, &col_hint_li)
    else {
      continue;
    };
    let Some((_, mut partial_pushdown)) = spec.split_dag::<PgDialect>(
      plan,
      scan,
      (&col_hint_li, &pk_col_id_li, param_li),
      ReadStrategy::default(),
    ) else {
      continue;
    };
    partial_pushdown.scan_plan_id = Some(join.right);
    if let Some(leaf) = leaf_li
      .iter_mut()
      .find(|leaf| leaf.scan_plan_id == Some(join.right))
    {
      leaf.plan = partial_pushdown;
    }
  }
}

pub(super) fn collect_expr_col(
  plan: &PlanRef<'_>,
  root: ExprId,
  scan_width: usize,
  out: &mut Vec<usize>,
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        let idx = *slot as usize;
        if idx < scan_width {
          out.push(idx);
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
          && let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone())
        {
          stack.extend_from_slice(left_li);
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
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
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
}
