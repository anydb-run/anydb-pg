//! TiKV `PartialAgg` leaf builder for decorrelated `EXISTS` subqueries.

use anydb_exec::{DagCompileCtx, ExistsPartialAggLeaf, compile_dag_plan};
use anydb_expr::{ExprId, ExprNode};
use anydb_kv::{CoprClient, REQ_TYPE_DAG};
use anydb_plan::{
  AggFunc, AggItem, ExprTy, ScanNode, column_hint,
  opt::{
    ExistsPartialAggKind, ExistsPartialAggSpec, LocalExec, ReadStrategy,
    TiKvPushdownSplitter,
    order::{collect_eq_fixed, order_satisfies_group},
  },
};
use anydb_sql_ir::SortDir;

use super::{super::splitter_ctx::table_scan_pushdown_ok, *};

/// Shared engine and statement state captured by the `EXISTS` `PartialAgg` leaf closure.
pub(super) struct ExistsAggCfg<B: KvClient> {
  pub(super) overlay_empty: bool,
  pub(super) has_real_transport: bool,
  pub(super) cop_cache: bool,
  pub(super) dag_backend: Option<B>,
  pub(super) copr_client: Option<Rc<CoprClient<B>>>,
  pub(super) txn_start_ts: u64,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) effect: Rc<RefCell<EvalEffect>>,
  pub(super) stmt_now_micro: i64,
  pub(super) param_owned: Vec<OwnedDatum>,
  pub(super) plan_cell: Rc<RefCell<Rc<PlanIr>>>,
  pub(super) table_map: Rc<HashMap<TableId, TableMeta>>,
  pub(super) transition_table_map: Option<Rc<TransitionTableMap>>,
  pub(super) part_child_map: HashMap<TableId, Vec<TableMeta>>,
  pub(super) pushdown_map: Rc<HashMap<PlanId, PushdownPlan>>,
}

/// Result produced by [`make_exists_partial_agg_fn`].
type ExistsAggOut<B> = ExecResult<Option<ExistsPartialAggLeaf<B>>>;

/// Builds the closure implementing [`LeafBuilder::build_exists_partial_agg_leaf`].
pub(super) fn make_exists_partial_agg_fn<B: KvClient>(
  cfg: ExistsAggCfg<B>,
) -> impl FnMut(&PlanRef<'_>, PlanId, &ExistsPartialAggSpec) -> ExistsAggOut<B> + 'static {
  move |plan: &PlanRef<'_>, scan_id: PlanId, spec: &ExistsPartialAggSpec| -> ExistsAggOut<B> {
    if !cfg.overlay_empty || (!cfg.has_real_transport && cfg.copr_client.is_none()) {
      return Ok(None);
    }
    let Some(backend) = cfg.dag_backend.clone() else {
      return Ok(None);
    };
    let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
      return Ok(None);
    };
    if plan.is_rls_scan(scan_id)
      || !scan.sys_col_li.is_empty()
      || scan_lock_of(plan, scan_id).is_some()
      || cfg
        .transition_table_map
        .as_ref()
        .is_some_and(|map| map.contains_key(&scan.table_id))
      || cfg.part_child_map.contains_key(&scan.table_id)
    {
      return Ok(None);
    }
    let existing_pushdown = cfg.pushdown_map.get(&scan_id);
    if let Some(pushdown) = existing_pushdown
      && (!matches!(pushdown.scan_route, ScanRoute::HotTiKv)
        || pushdown.local_li.contains(&LocalExec::KvScan))
    {
      return Ok(None);
    }
    let Some(meta) = cfg.table_map.get(&scan.table_id).cloned() else {
      return Ok(None);
    };
    if !table_scan_pushdown_ok(plan, scan, &meta) {
      return Ok(None);
    }
    let Ok(store) = TableStore::new(meta.clone(), handle_col(&meta)) else {
      return Ok(None);
    };
    let Ok(projection) = extract_col_ref_li(plan, scan.col_li.clone()) else {
      return Ok(None);
    };
    let Some((prefix, layout)) =
      compile_exists_partial_dag(&cfg, plan, scan_id, scan, &meta, spec)
    else {
      return Ok(None);
    };
    let eval_slot = SlotValue {
      param_li: cfg.param_owned.clone(),
      effect: Some(Rc::clone(&cfg.effect)),
      ..SlotValue::default()
    };
    let pred_ctx = collect_scan_context_pred(&ScanPredReq {
      plan,
      scan_id,
      scan_filter: scan.filter,
      meta: &meta,
      projection: &projection,
      slot: &eval_slot,
      now_micro: Some(cfg.stmt_now_micro),
    });
    let hint_ctx = ScanHintCtx {
      plan,
      scan_id,
      pred_ctx: &pred_ctx,
      meta: &meta,
      projection: &projection,
      used_slot_li: None,
      slot: &eval_slot,
      now_micro: Some(cfg.stmt_now_micro),
    };
    let range_hint = extract_pk_range_and_limit_ctx(&hint_ctx);
    let dag_range_li = if !range_hint.range_li.is_empty() {
      range_hint
        .range_li
        .iter()
        .map(|(s, e)| store.row_span(s.as_deref(), e.as_deref()))
        .filter(|(s, e)| e.is_empty() || s < e)
        .collect()
    } else {
      let (s, e) = store.row_span(range_hint.start.as_deref(), range_hint.stop.as_deref());
      if e.is_empty() || s < e {
        vec![(s, e)]
      } else {
        Vec::new()
      }
    };
    if dag_range_li.is_empty() || range_hint.limit == Some(0) {
      return Ok(Some((
        Box::new(PhysExec::Values(ValuesExec::new(
          layout.out_ty.clone(),
          Vec::new(),
        ))),
        layout,
      )));
    }
    let read = existing_pushdown.map_or_else(
      || {
        if cfg.cop_cache {
          ReadStrategy::cop_cache()
        } else {
          ReadStrategy::default()
        }
      },
      |pushdown| pushdown.read,
    );
    let busy_ms = u32::try_from(read.busy_threshold_ms).unwrap_or(u32::MAX);
    let mut dag = TiKvDagExec::new(
      backend,
      prefix.plan,
      dag_range_li[0].0.clone(),
      dag_range_li[0].1.clone(),
      cfg.txn_start_ts,
      layout.out_ty.clone(),
    )
    .with_range_li(dag_range_li)
    .with_read_mode(dag_read_mode(read))
    .with_busy_threshold_ms(busy_ms)
    .with_paging_size(0)
    .with_cop_cache(read.is_cop_cache())
    .with_numeric_scale_li(vec![None; layout.out_ty.len()])
    .with_epoch(Rc::clone(&cfg.txn), meta.phys_table_id, meta.scope_id);
    if let Some(shared_copr) = &cfg.copr_client {
      dag = dag.with_client(Rc::clone(shared_copr));
    }
    Ok(Some((
      Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(dag)))),
      layout,
    )))
  }
}

/// Flattens conjunctive `AND` predicates on a scan filter.
fn flatten_and_pred_li(plan: &PlanRef<'_>, root: ExprId, out: &mut Vec<ExprId>) {
  if let Some(ExprNode::And(lhs, rhs)) = plan.expr.node(root) {
    flatten_and_pred_li(plan, *lhs, out);
    flatten_and_pred_li(plan, *rhs, out);
    return;
  }
  out.push(root);
}

/// Synthesizes a `TableScan -> [Selection] -> PartialAgg` DAG and compiles it.
///
/// Returns `None` if any expression or predicate cannot be pushed to TiKV so
/// the caller falls back cleanly to the unaggregated scan path.
fn compile_exists_partial_dag<B: KvClient>(
  cfg: &ExistsAggCfg<B>,
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan: &ScanNode,
  meta: &TableMeta,
  spec: &ExistsPartialAggSpec,
) -> Option<(anydb_exec::CompiledDag, PartialAggLayout)> {
  // `exists_partial.rs` only calls `sync_plan` when the cloned plan grew new
  // expression nodes, so always overwrite `scan.filter` from the stripped `plan`.
  let mut synth = cfg.plan_cell.borrow().as_ref().clone();
  if let Some(PlanNode::Scan(synth_scan)) = synth.node_mut(scan_id) {
    synth_scan.filter = scan.filter;
  } else {
    return None;
  }
  let mut group_by_li = Vec::with_capacity(spec.key_slot_li.len());
  for (&slot, &col_id) in spec.key_slot_li.iter().zip(&spec.key_col_li) {
    let col = meta.column(col_id)?;
    let expr = synth
      .push_expr(
        ExprNode::Column(slot),
        ExprTy {
          sql_type: col.pg_type,
          nullable: !col.not_null,
        },
      )
      .ok()?;
    group_by_li.push(expr);
  }
  let agg_li = match spec.kind {
    ExistsPartialAggKind::Dedupe => Vec::new(),
    ExistsPartialAggKind::MinMax => {
      let val_slot = spec.val_slot?;
      let val_col = spec.val_col?;
      let col = meta.column(val_col)?;
      let val_expr = synth
        .push_expr(
          ExprNode::Column(val_slot),
          ExprTy {
            sql_type: col.pg_type,
            nullable: !col.not_null,
          },
        )
        .ok()?;
      let mut out = Vec::with_capacity(2);
      for func in [AggFunc::Min, AggFunc::Max] {
        let item_idx = u32::try_from(synth.agg_item_li.len()).ok()?;
        synth.agg_item_li.push(AggItem {
          func,
          arg: Some(val_expr),
          delim: None,
          distinct: false,
          filter: None,
          order_li: 0..0,
          within_group_dir: None,
        });
        let ref_idx = u32::try_from(synth.agg_ref_li.len()).ok()?;
        synth.agg_ref_li.push(item_idx);
        out.push(ref_idx);
      }
      out
    }
  };
  let mut pred_li = Vec::new();
  if let Some(filter) = scan.filter {
    flatten_and_pred_li(plan, filter, &mut pred_li);
  }
  let col_slice = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
  if !pred_li.is_empty() {
    let col_hint_li = col_slice
      .iter()
      .map(|&col_id| {
        meta
          .column(col_id)
          .map_or_else(|| anydb_expr::ColumnHint::new(SqlType::Unknown), column_hint)
      })
      .collect();
    let splitter_ctx = SplitterCtx {
      col_hint_li,
      param_value_li: cfg.param_owned.clone(),
      table_scan_pushdown_ok: true,
      ..SplitterCtx::default()
    };
    if pred_li
      .iter()
      .any(|&pred| !TiKvPushdownSplitter::<PgDialect>::pred_pushdown_safe(*plan, pred, &splitter_ctx))
    {
      return None;
    }
  }
  let map: Vec<Option<ColId>> = col_slice.iter().copied().map(Some).collect();
  let mut fixed_li = Vec::new();
  for &pred in &pred_li {
    collect_eq_fixed(plan, pred, &map, &mut fixed_li);
  }
  let streamed = scan.order_li.iter().any(|order| {
    order
      .key_li
      .first()
      .is_some_and(|first| first.dir == SortDir::Asc)
      && order_satisfies_group(order, &spec.key_col_li, &fixed_li)
  });
  let primary_col_id_li = pk_col_li(meta).map(<[_]>::to_vec).unwrap_or_default();
  let mut exec_li = Vec::with_capacity(3);
  exec_li.push(TiKvExec::TableScan {
    desc: false,
    primary_col_id_li: primary_col_id_li.clone(),
    scope_id: scan.scope_id,
  });
  if !pred_li.is_empty() {
    exec_li.push(TiKvExec::Selection { pred_li });
  }
  let out_len = u32::try_from(group_by_li.len().saturating_add(agg_li.len())).ok()?;
  exec_li.push(TiKvExec::PartialAgg {
    group_by_li,
    agg_li,
    streamed,
  });
  let pushdown = PushdownPlan {
    exec_li,
    local_li: Vec::new(),
    read: ReadStrategy::default(),
    range_li: Vec::new(),
    paging_size: 0,
    scope_id: scan.scope_id,
    has_join: false,
    runtime_filter: None,
    output_offset_li: (0..out_len).collect(),
    out_field_li: Vec::new(),
    primary_col_id_li,
    req_type: REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(scan_id),
    scan_table_id: Some(scan.table_id),
  };
  let compiled = compile_dag_plan::<PgDialect>(
    &synth,
    &pushdown,
    DagCompileCtx::new(meta).with_param_value_li(&cfg.param_owned),
  )
  .ok()?;
  let layout = compiled.partial_agg.clone()?;
  Some((compiled, layout))
}
