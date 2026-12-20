//! TiKV `PartialAgg` leaf builder for decorrelated `EXISTS` subqueries.
//!
//! Delegates DAG synthesis, predicate safety checks, and streaming-order
//! verification to the unified splitter ([`ExistsPartialAggSpec::split_dag`])
//! over a minimal scan fragment instead of cloning the full `PlanIr`.

use anydb_exec::{DagCompileCtx, ExistsPartialAggLeaf, compile_dag_plan};
use anydb_kv::CoprClient;
use anydb_plan::{
  ScanNode, column_hint,
  opt::{ExistsPartialAggSpec, LocalExec, ReadStrategy},
};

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
    let Some((prefix, layout)) =
      compile_exists_partial_dag(&cfg, plan, scan, &meta, spec, read)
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

/// Delegates minimal-IR synthesis and `PartialAgg` pushdown planning to the
/// unified splitter, then compiles the resulting coprocessor DAG.
fn compile_exists_partial_dag<B: KvClient>(
  cfg: &ExistsAggCfg<B>,
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  meta: &TableMeta,
  spec: &ExistsPartialAggSpec,
  read: ReadStrategy,
) -> Option<(anydb_exec::CompiledDag, PartialAggLayout)> {
  let col_slice = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
  let col_hint_li: Vec<anydb_expr::ColumnHint> = col_slice
    .iter()
    .map(|&col_id| {
      meta
        .column(col_id)
        .map_or_else(|| anydb_expr::ColumnHint::new(SqlType::Unknown), column_hint)
    })
    .collect();
  let primary_col_id_li = pk_col_li(meta).map(<[_]>::to_vec).unwrap_or_default();
  let (mini_plan, pushdown) = spec.split_dag::<PgDialect>(
    plan,
    scan,
    (&col_hint_li, &primary_col_id_li, &cfg.param_owned),
    read,
  )?;
  let compiled = compile_dag_plan::<PgDialect>(
    &mini_plan,
    &pushdown,
    DagCompileCtx::new(meta).with_param_value_li(&cfg.param_owned),
  )
  .ok()?;
  let layout = compiled.partial_agg.clone()?;
  Some((compiled, layout))
}
