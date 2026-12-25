//! `EXISTS` subquery partial-aggregation leaf builder and shared eligibility planner.
//!
//! Both query compilation (`Compiler::build_root`) and `EXPLAIN (SCAN)` call
//! [`plan_exists_partial_agg`] and [`build_pk_scan_part_opt`] so pushdown
//! eligibility, `ReadStrategy`, and `PkLookupJoin` precedence stay identical.

use anydb_base::DatabaseId;
use anydb_exec::{
  AggSpec, AggregateExec, ExistsPartialAggLeaf, PartialAggLayout, PartialStateCol, PhysExec,
  PkScanPart, Result as ExecResult,
};
use anydb_expr::ColumnHint;
use anydb_plan::{
  column_hint,
  opt::{ExistsPartialAggSpec, LocalExec, ReadStrategy, ScanPushdown},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;

use super::{
  super::splitter_ctx::table_scan_pushdown_ok,
  scan::{BaseTableScanReq, build_base_table_scan_exec},
  *,
};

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

/// Pure eligibility and aggregate layout produced for one `EXISTS` `PartialAgg` scan.
pub(in crate::sql::exec_bridge) struct PlannedExistsPartial {
  pub(in crate::sql::exec_bridge) meta: TableMeta,
  pub(in crate::sql::exec_bridge) projection: Vec<ColId>,
  pub(in crate::sql::exec_bridge) scan_out_ty: Vec<SqlType>,
  pub(in crate::sql::exec_bridge) pushdown: PushdownPlan,
  pub(in crate::sql::exec_bridge) group_col_li: Vec<usize>,
  pub(in crate::sql::exec_bridge) agg_spec_li: Vec<AggSpec>,
  pub(in crate::sql::exec_bridge) layout: PartialAggLayout,
}

/// Borrowed catalog/pushdown context shared between execution and `EXPLAIN (SCAN)`.
pub(in crate::sql::exec_bridge) struct ExistsPartialCtx<'a> {
  pub(in crate::sql::exec_bridge) param_owned: &'a [OwnedDatum],
  pub(in crate::sql::exec_bridge) table_map: &'a HashMap<TableId, TableMeta>,
  pub(in crate::sql::exec_bridge) transition_table_map: Option<&'a TransitionTableMap>,
  pub(in crate::sql::exec_bridge) part_child_map: &'a HashMap<TableId, Vec<TableMeta>>,
  pub(in crate::sql::exec_bridge) pushdown_map: &'a HashMap<PlanId, PushdownPlan>,
}

/// Partition child descriptors and directories keyed by logical parent table ID.
pub(in crate::sql::exec_bridge) type PartitionMaps = (
  HashMap<TableId, Vec<TableMeta>>,
  HashMap<TableId, PartitionDirectory>,
);

/// Collects leaf partition descriptors for every partitioned scan in `plan`.
pub(in crate::sql::exec_bridge) fn collect_part_child_map<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plan: &PlanRef<'_>,
  table_map: &HashMap<TableId, TableMeta>,
) -> PartitionMaps {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let dir = engine.catalog.dir.borrow();
  let mut part_child_map: HashMap<TableId, Vec<TableMeta>> = HashMap::default();
  let mut part_dir_map: HashMap<TableId, PartitionDirectory> = HashMap::default();
  for node in plan.node_li.iter() {
    if let PlanNode::Scan(scan) = node
      && let Some(meta) = table_map.get(&scan.table_id)
      && engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      let mut stack = engine
        .tier2
        .partition_child_li(meta.org_id, meta.db_id, meta.table_id);
      let mut child_li = Vec::new();
      while let Some(route) = stack.pop() {
        let child_id = TableId::new(route.table_id);
        if engine
          .tier2
          .is_partitioned(meta.org_id, meta.db_id, child_id)
        {
          stack.extend(
            engine
              .tier2
              .partition_child_li(meta.org_id, meta.db_id, child_id),
          );
          continue;
        }
        if let Some(child) = dir.table_by_id(org_id, db_id, child_id) {
          child_li.push(child.meta.clone());
        }
      }
      part_child_map.insert(meta.table_id, child_li);
      if let Some(part_dir) =
        engine
          .tier2
          .partition_directory(meta.org_id, meta.db_id, meta.table_id)
      {
        part_dir_map.insert(meta.table_id, part_dir);
      }
    }
  }
  (part_child_map, part_dir_map)
}

/// Inputs to check primary-key scan probe eligibility for one scan leaf.
pub(in crate::sql::exec_bridge) struct PkScanPartReq<'a, B: KvStore + Clone + 'static> {
  pub(in crate::sql::exec_bridge) plan: &'a PlanRef<'a>,
  pub(in crate::sql::exec_bridge) id: PlanId,
  pub(in crate::sql::exec_bridge) plan_owner: &'a Rc<PlanIr>,
  pub(in crate::sql::exec_bridge) txn: &'a Rc<Mutex<SqlTxn<B>>>,
  pub(in crate::sql::exec_bridge) param_owned: &'a [OwnedDatum],
  pub(in crate::sql::exec_bridge) table_map: &'a HashMap<TableId, TableMeta>,
  pub(in crate::sql::exec_bridge) transition_table_map: Option<&'a TransitionTableMap>,
  pub(in crate::sql::exec_bridge) part_child_map: &'a HashMap<TableId, Vec<TableMeta>>,
}

/// Shared primary-key scan probe eligibility check used by execution and `EXPLAIN`.
pub(in crate::sql::exec_bridge) fn build_pk_scan_part_opt<B: KvStore + Clone + 'static>(
  req: PkScanPartReq<'_, B>,
) -> ExecResult<Option<PkScanPart<B>>> {
  let PkScanPartReq {
    plan,
    id,
    plan_owner,
    txn,
    param_owned,
    table_map,
    transition_table_map,
    part_child_map,
  } = req;
  let Some(PlanNode::Scan(scan)) = plan.node(id) else {
    return Ok(None);
  };
  let in_transition = transition_table_map.is_some_and(|map| map.contains_key(&scan.table_id));
  let is_partitioned = part_child_map.contains_key(&scan.table_id);
  let has_lock = scan_lock_of(plan, id).is_some();
  if scan.table_id.get() <= SpiTableId::STATIC_MAX || in_transition || is_partitioned || has_lock {
    return Ok(None);
  }
  let Some(meta) = table_map.get(&scan.table_id).cloned() else {
    return Err(ExecError::Invalid("scanned relation is not in catalog"));
  };
  let handle = handle_col(&meta);
  let store = TableStore::new(meta, handle).map_err(ExecError::from)?;
  let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
  let residual = scan.filter.map(|expr| {
    Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_owner),
      expr,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })))
  });
  Ok(Some(PkScanPart {
    store,
    txn: Rc::clone(txn),
    projection,
    residual,
  }))
}

/// Validates and synthesizes one `EXISTS` `PartialAgg` plan and layout without side effects.
pub(in crate::sql::exec_bridge) fn plan_exists_partial_agg(
  ctx: &ExistsPartialCtx<'_>,
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  spec: &ExistsPartialAggSpec,
) -> Option<PlannedExistsPartial> {
  let PlanNode::Scan(scan) = plan.node(scan_id)? else {
    return None;
  };
  if plan.is_rls_scan(scan_id)
    || !scan.sys_col_li.is_empty()
    || scan_lock_of(plan, scan_id).is_some()
    || scan.table_id.get() <= SpiTableId::STATIC_MAX
    || ctx
      .transition_table_map
      .is_some_and(|map| map.contains_key(&scan.table_id))
    || ctx.part_child_map.contains_key(&scan.table_id)
  {
    return None;
  }
  let existing_pushdown = ctx.pushdown_map.get(&scan_id);
  if let Some(pushdown) = existing_pushdown
    && pushdown.local_li.contains(&LocalExec::KvScan)
  {
    return None;
  }
  let meta = ctx.table_map.get(&scan.table_id)?.clone();
  if !table_scan_pushdown_ok(plan, scan, &meta) {
    return None;
  }
  let projection = extract_col_ref_li(plan, scan.col_li.clone()).ok()?;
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
  let (_mini, mut pushdown) = spec.split_dag::<PgDialect>(
    plan,
    scan,
    (&col_hint_li, &pk_col_id_li, ctx.param_owned),
    read,
  )?;
  pushdown.scan_plan_id = Some(scan_id);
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
    return None;
  }
  let group_len = group_col_li.len();
  let mut agg_out_ty: Vec<SqlType> = group_col_li.iter().map(|&col| scan_out_ty[col]).collect();
  let mut agg_spec_li = Vec::new();
  let mut agg_state_li = Vec::new();
  for target in &spec.target_li {
    let val_col = target.val_slot as usize;
    if val_col >= scan_out_ty.len() {
      return None;
    }
    for &func in target.op.agg_func_li() {
      let sum_col = group_len.saturating_add(agg_spec_li.len());
      agg_spec_li.push(AggSpec::new(func, Some(ScalarExpr::Col(val_col))));
      agg_out_ty.push(target.val_ty);
      // `MIN`/`MAX` emits a single value lane without a separate `COUNT` lane,
      // so `count` points at `sum_col` rather than aliasing group column `0`.
      agg_state_li.push(PartialStateCol {
        count: sum_col,
        sum: sum_col,
        variance: None,
      });
    }
  }
  let layout = PartialAggLayout {
    out_ty: agg_out_ty,
    agg_state_li,
    group_col_li: (0..group_len).collect(),
    group_expr_li: Vec::new(),
    streamed,
  };
  Some(PlannedExistsPartial {
    meta,
    projection,
    scan_out_ty,
    pushdown,
    group_col_li,
    agg_spec_li,
    layout,
  })
}

/// Optional `EXISTS` partial-aggregation leaf returned for one subquery scan.
type ExistsAggOut<B> = ExecResult<Option<ExistsPartialAggLeaf<B>>>;

/// Returns the `EXISTS` partial-aggregation leaf builder backed by `TableScanExec`
/// + `AggregateExec` when [`plan_exists_partial_agg`] certifies pushdown safety.
pub(super) fn make_exists_partial_agg_fn<B: KvStore + Clone + 'static>(
  cfg: ExistsAggCfg<B>,
) -> impl FnMut(&PlanRef<'_>, PlanId, &ExistsPartialAggSpec) -> ExistsAggOut<B> + 'static {
  move |plan: &PlanRef<'_>, scan_id: PlanId, spec: &ExistsPartialAggSpec| -> ExistsAggOut<B> {
    let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
      return Ok(None);
    };
    let partial_ctx = ExistsPartialCtx {
      param_owned: &cfg.param_owned,
      table_map: &cfg.table_map,
      transition_table_map: cfg.transition_table_map.as_deref(),
      part_child_map: &cfg.part_child_map,
      pushdown_map: &cfg.pushdown_map,
    };
    let Some(planned) = plan_exists_partial_agg(&partial_ctx, plan, scan_id, spec) else {
      return Ok(None);
    };
    let handle = handle_col(&planned.meta);
    let Ok(store) = TableStore::new(planned.meta.clone(), handle) else {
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
      meta: &planned.meta,
      projection: &planned.projection,
      slot: &eval_slot,
      now_micro: Some(cfg.stmt_now_micro),
    });
    let hint_ctx = ScanHintCtx {
      plan,
      scan_id,
      pred_ctx: &pred_ctx,
      meta: &planned.meta,
      projection: &planned.projection,
      used_slot_li: None,
      slot: &eval_slot,
      now_micro: Some(cfg.stmt_now_micro),
    };
    let range_hint = extract_pk_range_and_limit_ctx(&hint_ctx);
    let table_scan = build_base_table_scan_exec(BaseTableScanReq {
      plan,
      plan_owner: &owner,
      scan_filter: scan.filter,
      sys_col_li: Vec::new(),
      store,
      txn: Rc::clone(&cfg.txn),
      projection: planned.projection,
      out_ty: planned.scan_out_ty,
      range_hint,
      apply_limit: false,
      used_slot_li: None,
      scan_lock: None,
      param_owned: &cfg.param_owned,
      effect: &cfg.effect,
    });
    let streamed = planned.layout.streamed;
    let out_ty = planned.layout.out_ty.clone();
    let agg_exec = AggregateExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Table(table_scan)))),
      planned.group_col_li,
      Vec::new(),
      planned.agg_spec_li,
      out_ty,
    )
    .with_streamed(streamed);
    Ok(Some((
      Box::new(PhysExec::Aggregate(Box::new(agg_exec))),
      planned.layout,
    )))
  }
}
