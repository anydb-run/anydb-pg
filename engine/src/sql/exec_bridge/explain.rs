//! `EXPLAIN` rendering and runtime statistics.

use anydb_base::DatabaseId;
use anydb_exec::{ExistsPartialAggLeaf, PkScanPart, Result as ExecResult};
use anydb_gen::ExplainFormat;
use anydb_pg_sysview::relation_by_oid;
use anydb_plan::{
  CatalogView,
  ir::SortKey,
  opt::{ExistsPartialAggSpec, JoinKindPlan, PlanCost, ReorderReport, order::resolve_sort},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;

use super::{
  ctx::split_plan_leaves,
  leaf::{
    ExistsPartialCtx, PkScanPartReq, build_pk_scan_part_opt, collect_part_child_map,
    plan_exists_partial_agg,
  },
  prelude::*,
  *,
};
use crate::{engine::OrgId, static_rel::to_pg_table_meta};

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
    let mut leaf_li = {
      let inner_ref = PlanIr::as_ref(&inner_plan);
      split_plan_leaves(ctx, &inner_ref, opt_root, &param_li)?
    };
    if option.scan {
      apply_exists_partial_to_explain(ctx, &inner_plan, &reorder_report, &param_li, &mut leaf_li);
    }
    let inner_ref = PlanIr::as_ref(&inner_plan);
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
    let name_src = build_explain_name_src(ctx.engine, ctx.auth, ctx.catalog.as_deref());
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
  catalog: Option<&EmbedCatalog>,
) -> ExplainNameSrc {
  let dir = engine.catalog.dir.borrow();
  let mut relation_li = HashMap::new();
  let mut index_li = HashMap::new();
  for (name, table) in dir.table_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
    let meta = catalog
      .and_then(|cat| cat.table_by_id(table.meta.table_id))
      .map_or(&table.meta, |snap| &snap.meta);
    let schema = dir
      .schema_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta.schema_id,
      )
      .map_or("public", |schema| schema.name.as_str());
    relation_li.insert(meta.table_id, RelationName::new(schema, name));
    for index in &meta.index_li {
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

/// Lightweight [`LeafBuilder`] used exclusively by `EXPLAIN (SCAN)` to query the
/// real [`Compiler`] lowering path so `PartialAgg` pushdown matches execution 1:1.
struct ExplainPartialLeaf<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  plan: Rc<PlanIr>,
  param_owned: &'a [OwnedDatum],
  table_map: &'a HashMap<TableId, TableMeta>,
  transition_table_map: Option<&'a TransitionTableMap>,
  part_child_map: &'a HashMap<TableId, Vec<TableMeta>>,
  pushdown_map: &'a HashMap<PlanId, PushdownPlan>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  recorded: Vec<(PlanId, PushdownPlan)>,
}

impl<B: KvStore + Clone + 'static> ExplainPartialLeaf<'_, B> {
  fn scan_out_ty(
    &self,
    plan: &PlanRef<'_>,
    table_id: TableId,
    col_li: Range<u32>,
    sys_col_li: &[SystemColumn],
  ) -> ExecResult<Vec<SqlType>> {
    let col_ids = extract_col_ref_li(plan, col_li)?;
    let mut out_ty: Vec<SqlType> =
      if let Some((meta, _)) = self.transition_table_map.and_then(|map| map.get(&table_id)) {
        col_ids
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect()
      } else if table_id.get() <= SpiTableId::STATIC_MAX
        && let Some(schema) = self.engine.static_schema(table_id)
      {
        let meta = to_pg_table_meta(schema, OrgId::new(1), DatabaseId::new(1));
        col_ids
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect()
      } else if let Some(meta) = self.table_map.get(&table_id) {
        col_ids
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect()
      } else {
        vec![SqlType::Unknown; col_ids.len()]
      };
    for sys in sys_col_li {
      out_ty.push(sys.sql_type());
    }
    Ok(out_ty)
  }
}

impl<B: KvStore + Clone + 'static> LeafBuilder<B> for ExplainPartialLeaf<'_, B> {
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec<B>>>> {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    let out_ty = match node {
      PlanNode::Scan(scan) => {
        self.scan_out_ty(plan, scan.table_id, scan.col_li.clone(), &scan.sys_col_li)?
      }
      PlanNode::IndexScan(scan) => {
        self.scan_out_ty(plan, scan.table_id, scan.col_li.clone(), &scan.sys_col_li)?
      }
      PlanNode::ViewScan(view) => vec![SqlType::Unknown; view.col_len as usize],
      PlanNode::SysViewScan(scan) => {
        if let Some(rel) = relation_by_oid(scan.view_id) {
          let mut ty_li: Vec<SqlType> = rel.col_li.iter().map(|col| col.sql_type).collect();
          ty_li.resize(scan.col_len as usize, SqlType::Unknown);
          ty_li
        } else {
          vec![SqlType::Unknown; scan.col_len as usize]
        }
      }
      PlanNode::TableFunc(func) => table_func_out_ty(plan, func),
      _ => return Ok(None),
    };
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      out_ty,
      Vec::new(),
    )))))
  }

  fn build_pk_scan_part(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<PkScanPart<B>>> {
    build_pk_scan_part_opt(PkScanPartReq {
      plan,
      id,
      plan_owner: &self.plan,
      txn: &self.txn,
      param_owned: self.param_owned,
      table_map: self.table_map,
      transition_table_map: self.transition_table_map,
      part_child_map: self.part_child_map,
    })
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    self.plan = Rc::clone(plan);
  }

  fn build_exists_partial_agg_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    scan_id: PlanId,
    spec: &ExistsPartialAggSpec,
  ) -> ExecResult<Option<ExistsPartialAggLeaf<B>>> {
    let partial_ctx = ExistsPartialCtx {
      param_owned: self.param_owned,
      table_map: self.table_map,
      transition_table_map: self.transition_table_map,
      part_child_map: self.part_child_map,
      pushdown_map: self.pushdown_map,
    };
    let Some(planned) = plan_exists_partial_agg(&partial_ctx, plan, scan_id, spec) else {
      return Ok(None);
    };
    let layout = planned.layout;
    self.recorded.push((scan_id, planned.pushdown));
    Ok(Some((
      Box::new(PhysExec::Values(ValuesExec::new(
        layout.out_ty.clone(),
        Vec::new(),
      ))),
      layout,
    )))
  }
}

/// Runs the real [`Compiler`] `EXISTS` partial-aggregation hook for `EXPLAIN (SCAN)`
/// so displayed `PartialAgg` leaves match execution without duplicating lowering rules.
fn apply_exists_partial_to_explain<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  inner_plan: &PlanIr,
  reorder_report: &ReorderReport,
  param_li: &[OwnedDatum],
  leaf_li: &mut [LeafPushdown],
) {
  if matches!(
    inner_plan.node(inner_plan.root()),
    Some(
      PlanNode::Insert(_)
        | PlanNode::Update(_)
        | PlanNode::Delete(_)
        | PlanNode::Merge(_)
        | PlanNode::Copy(_)
        | PlanNode::Ddl(_)
        | PlanNode::Explain(_)
    )
  ) || !inner_plan.dml_cte_li.is_empty()
  {
    return;
  }
  let mut table_map = HashMap::default();
  for node in &inner_plan.node_li {
    let tid = match node {
      PlanNode::Scan(scan) => Some(scan.table_id),
      PlanNode::IndexScan(scan) => Some(scan.table_id),
      _ => None,
    };
    if let Some(tid) = tid
      && let Ok(meta) = ctx.table_meta(tid)
    {
      table_map.insert(tid, meta);
    }
  }
  let plan_rc = Rc::new(inner_plan.clone());
  let plan_ref = PlanIr::as_ref(&plan_rc);
  let (part_child_map, _) = collect_part_child_map(ctx.engine, ctx.auth, &plan_ref, &table_map);
  let mut pushdown_map = HashMap::with_capacity(leaf_li.len());
  for leaf in leaf_li.iter() {
    if let Some(scan_id) = leaf.plan.scan_plan_id {
      pushdown_map.insert(scan_id, leaf.plan.clone());
    }
  }
  let leaf = Rc::new(RefCell::new(ExplainPartialLeaf {
    engine: ctx.engine,
    plan: Rc::clone(&plan_rc),
    param_owned: param_li,
    table_map: &table_map,
    transition_table_map: ctx.transition_table_map.as_deref(),
    part_child_map: &part_child_map,
    pushdown_map: &pushdown_map,
    txn: Rc::clone(&ctx.txn),
    recorded: Vec::new(),
  }));
  let compiler = Compiler::<PgDialect, PgQueryProvider<B>, _, B>::new_rc(plan_rc, Rc::clone(&leaf))
    .with_param_li(param_li.to_vec())
    .with_reorder_report(Rc::new(reorder_report.clone()));
  let _ = compiler.build_root();
  let recorded = leaf.borrow_mut().recorded.split_off(0);
  for (scan_id, partial_pushdown) in recorded {
    if let Some(leaf) = leaf_li
      .iter_mut()
      .find(|leaf| leaf.scan_plan_id == Some(scan_id))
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
