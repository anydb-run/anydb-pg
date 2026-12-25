//! `EXISTS` subquery partial-aggregation leaf builder.
//!
//! Validates predicate pushdown safety and streaming order via
//! [`ExistsPartialAggSpec::split_dag`] over a minimal scan fragment, then wraps a
//! transactional [`TableScanExec`] inside an [`AggregateExec`] emitting the
//! exact [`PartialAggLayout`] expected by `sql/exec`.

use anydb_exec::{
  AggSpec, AggregateExec, ExistsPartialAggLeaf, PartialAggLayout, PartialStateCol, PhysExec,
  Result as ExecResult,
};
use anydb_expr::ColumnHint;
use anydb_plan::{
  column_hint,
  opt::{ExistsPartialAggSpec, LocalExec, ReadStrategy, ScanPushdown},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;

use super::{super::splitter_ctx::table_scan_pushdown_ok, *};

/// Shared engine and statement state captured by the `EXISTS` `PartialAgg` leaf closure.
pub(super) struct ExistsAggCfg<B: KvStore + Clone + 'static> {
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

/// Optional `EXISTS` partial-aggregation leaf returned for one subquery scan.
type ExistsAggOut<B> = ExecResult<Option<ExistsPartialAggLeaf<B>>>;

/// Returns the `EXISTS` partial-aggregation leaf builder backed by `TableScanExec`
/// + `AggregateExec` when [`ExistsPartialAggSpec::split_dag`] certifies pushdown safety.
pub(super) fn make_exists_partial_agg_fn<B: KvStore + Clone + 'static>(
  cfg: ExistsAggCfg<B>,
) -> impl FnMut(&PlanRef<'_>, PlanId, &ExistsPartialAggSpec) -> ExistsAggOut<B> + 'static {
  move |plan: &PlanRef<'_>, scan_id: PlanId, spec: &ExistsPartialAggSpec| -> ExistsAggOut<B> {
    let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
      return Ok(None);
    };
    if plan.is_rls_scan(scan_id)
      || !scan.sys_col_li.is_empty()
      || scan_lock_of(plan, scan_id).is_some()
      || scan.table_id.get() <= SpiTableId::STATIC_MAX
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
      && pushdown.local_li.contains(&LocalExec::KvScan)
    {
      return Ok(None);
    }
    let Some(meta) = cfg.table_map.get(&scan.table_id).cloned() else {
      return Ok(None);
    };
    if !table_scan_pushdown_ok(plan, scan, &meta) {
      return Ok(None);
    }
    let Ok(projection) = extract_col_ref_li(plan, scan.col_li.clone()) else {
      return Ok(None);
    };
    let col_hint_li: Vec<ColumnHint> = projection
      .iter()
      .map(|col_id| {
        meta
          .column(*col_id)
          .map_or_else(|| ColumnHint::new(SqlType::Unknown), column_hint)
      })
      .collect();
    let pk_col_id_li = scan
      .key_slot
      .and_then(|slot| projection.get(slot as usize).copied())
      .map_or_else(Vec::new, |col| vec![col]);
    let read = existing_pushdown.map_or_else(ReadStrategy::default, |pushdown| pushdown.read);
    let Some((_mini, pushdown)) =
      spec.split_dag::<PgDialect>(plan, scan, (&col_hint_li, &pk_col_id_li, &cfg.param_owned), read)
    else {
      return Ok(None);
    };
    let streamed = pushdown
      .exec_li
      .iter()
      .find_map(|exec| match exec {
        ScanPushdown::PartialAgg { streamed, .. } => Some(*streamed),
        _ => None,
      })
      .unwrap_or(false);

    let scan_out_ty: Vec<SqlType> = projection
      .iter()
      .map(|cid| {
        meta
          .column(*cid)
          .map_or(SqlType::Unknown, |col| col.pg_type)
      })
      .collect();
    let group_col_li: Vec<usize> = spec.key_slot_li.iter().map(|&slot| slot as usize).collect();
    if group_col_li.iter().any(|&col| col >= scan_out_ty.len()) {
      return Ok(None);
    }
    let group_len = group_col_li.len();
    let mut agg_out_ty: Vec<SqlType> = group_col_li.iter().map(|&col| scan_out_ty[col]).collect();
    let mut agg_spec_li = Vec::new();
    let mut agg_state_li = Vec::new();
    for target in &spec.target_li {
      let val_col = target.val_slot as usize;
      if val_col >= scan_out_ty.len() {
        return Ok(None);
      }
      for &func in target.op.agg_func_li() {
        let sum_col = group_len.saturating_add(agg_spec_li.len());
        agg_spec_li.push(AggSpec::new(func, Some(ScalarExpr::Col(val_col))));
        agg_out_ty.push(target.val_ty);
        agg_state_li.push(PartialStateCol {
          count: 0,
          sum: sum_col,
          variance: None,
        });
      }
    }

    let handle = handle_col(&meta);
    let Ok(store) = TableStore::new(meta.clone(), handle) else {
      return Ok(None);
    };
    let owner = Rc::clone(&cfg.plan_cell.borrow());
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
    let proj_len = projection.len();
    let mut table_scan = TableScanExec::new(store, Rc::clone(&cfg.txn), projection, scan_out_ty);
    if !range_hint.range_li.is_empty() {
      table_scan = table_scan.with_range_li(range_hint.range_li);
    } else {
      if let Some(start) = range_hint.start {
        table_scan = table_scan.with_start(start);
      }
      if let Some(stop) = range_hint.stop {
        table_scan = table_scan.with_stop(stop);
      }
    }
    if let Some(filter_expr) = scan.filter {
      let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
        plan: owner,
        expr: filter_expr,
        slot: Rc::new(SlotValue {
          param_li: cfg.param_owned.clone(),
          ..SlotValue::default()
        }),
      })));
      table_scan = table_scan.with_residual(pred);
      let mut filter_slot_li = Vec::new();
      collect_expr_col(plan, filter_expr, proj_len, &mut filter_slot_li);
      filter_slot_li.sort_unstable();
      filter_slot_li.dedup();
      if !filter_slot_li.is_empty() {
        table_scan = table_scan.with_filter_slot_li(filter_slot_li);
      }
    }

    let agg_exec = AggregateExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Table(table_scan)))),
      group_col_li,
      Vec::new(),
      agg_spec_li,
      agg_out_ty.clone(),
    )
    .with_streamed(streamed);
    let layout = PartialAggLayout {
      out_ty: agg_out_ty,
      agg_state_li,
      group_col_li: (0..group_len).collect(),
      group_expr_li: Vec::new(),
      streamed,
    };
    Ok(Some((
      Box::new(PhysExec::Aggregate(Box::new(agg_exec))),
      layout,
    )))
  }
}
