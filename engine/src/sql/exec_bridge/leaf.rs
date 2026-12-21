//! Leaf operator construction for scans, views and table functions.

use std::rc::Rc;

use anydb_exec::{Error as ExecError, PartialAggLayout, PkScanPart, Result as ExecResult};
use anydb_kv::{ExecNode, KvClient};
use anydb_partition::PartitionDirectory;
use anydb_plan::{StatsCatalogSpi, opt::index::is_index_usable};
use anydb_store::ReadShape;

use super::{
  LeafOuter,
  ctx::{PlanCompileCfg, compile_plan_rc_with_spi},
  prelude::*,
  range::prune_partition_phys_li,
  *,
};

mod exists_agg;
mod op;
mod scan;

use exists_agg::{ExistsAggCfg, make_exists_partial_agg_fn};
use op::LeafFn;
use scan::{
  PointGetSpec, TableFuncReq, ViewScanReq, build_point_get_exec, build_table_func_exec,
  build_view_scan_exec,
};

/// Whether a compiled DAG scans an index in descending order.
fn dag_scan_is_desc(node: &ExecNode) -> bool {
  match node {
    ExecNode::IndexScan { desc, .. } => *desc,
    ExecNode::TableScan { .. } => false,
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => dag_scan_is_desc(child),
  }
}

/// One half-open logical scan key range.
type KeySpan = (Vec<u8>, Vec<u8>);

/// Whether key spans are non-empty, strictly ascending and mutually disjoint.
fn dag_spans_strict_asc(spans: &[KeySpan]) -> bool {
  spans.iter().all(|(s, e)| e.is_empty() || s < e)
    && spans
      .windows(2)
      .all(|w| !w[0].1.is_empty() && w[0].1 <= w[1].0)
}

/// Sorts and merges overlapping or adjacent spans into strictly ascending order.
fn normalize_dag_spans(mut spans: Vec<KeySpan>) -> Vec<KeySpan> {
  spans.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
  let mut out: Vec<KeySpan> = Vec::with_capacity(spans.len());
  for (s, e) in spans {
    if !e.is_empty() && s >= e {
      continue;
    }
    if let Some(last) = out.last_mut()
      && (last.1.is_empty() || s <= last.1)
    {
      if e.is_empty() || (!last.1.is_empty() && e > last.1) {
        last.1 = e;
      }
      continue;
    }
    out.push((s, e));
  }
  out
}

/// Plan artifacts the leaf builder needs: the bound plan, the splitter output
/// and the DAG compiled once from it.
pub(super) struct LeafPlan<'a> {
  /// Bound plan the leaf builder resolves nodes against.
  pub(super) plan_rc: &'a Rc<PlanIr>,
  /// Splitter output of every join leaf, keyed by its plan node.
  pub(super) pushdown_map: HashMap<PlanId, PushdownPlan>,
  /// Precompiled DAG of every pushable leaf, keyed by its scan node.
  pub(super) scan_dag_map: HashMap<PlanId, CompiledDag>,
  /// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
  pub(super) sql_srf: sql_srf::SqlSrfMap,
  /// Preloaded `SYS_STATS` snapshot shared with secondary-index selection.
  pub(super) stats: Option<Rc<stats::LoadedStats>>,
}

/// Precompiled non-materialized view executors keyed by their `ViewScan` node.
type ViewExecMap<B> = Rc<RefCell<HashMap<PlanId, PhysExec<B>>>>;

/// Enables the client coprocessor cache on a pushed index-lookup executor.
fn set_lookup_cop_cache<B: KvClient>(exec: &mut PhysExec<B>, pushdown: Option<&PushdownPlan>) {
  if !pushdown.is_some_and(|pushdown| pushdown.read.is_cop_cache()) {
    return;
  }
  if let PhysExec::Scan(scan) = exec
    && let ScanExec::IndexLookUp(lookup) = scan.as_mut()
  {
    lookup.set_cop_cache(true);
  }
}

pub(super) fn make_leaf_fn<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  leaf_plan: LeafPlan<'_>,
  param_li: &[OwnedDatum],
  sys_host: Option<Rc<PgQueryHost<B>>>,
  gin_cand_map: HashMap<PlanId, Vec<Handle>>,
) -> Rc<RefCell<impl LeafBuilder<B> + 'static>> {
  let LeafPlan {
    plan_rc,
    pushdown_map,
    scan_dag_map,
    sql_srf,
    stats,
  } = leaf_plan;
  let dag_backend = Some(ctx.engine.kv_backend());
  let copr_client = ctx.engine.store.copr_client.clone();
  let overlay_empty = ctx.overlay_empty;
  let has_real_transport = ctx.engine.store.real_transport.is_some();
  let cop_cache = ctx.engine.backend.copr_cache_enabled();
  let txn_start_ts = ctx.txn_start_ts;
  let txn = Rc::clone(&ctx.txn);
  let effect = Rc::clone(&ctx.effect);
  let auth = ctx.auth.clone();
  let bypass_rls = ctx.bypass_rls;
  let search_li = util::effective_search_path(Some(ctx.guc));
  let param_owned = param_li.to_vec();
  let stmt_now_micro = ctx.stmt_now_micro;
  let plan_cell = Rc::new(RefCell::new(Rc::clone(plan_rc)));
  let dir = Rc::clone(&ctx.engine.catalog.dir);
  let engine_rc = Rc::clone(&ctx.engine_rc);
  let tier2_snapshot = &ctx.engine.tier2;
  let backend_pid = ctx.backend_pid;
  let transition_table_map = ctx.transition_table_map.clone();

  // Pre-collect only referenced tables and (when needed) views so OLTP queries
  // do not clone unrelated catalog descriptors on every execution.
  let plan_ref_scan = PlanIr::as_ref(plan_rc);
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  let mut has_view_or_sys_scan = false;
  for node in plan_ref_scan.node_li {
    match node {
      PlanNode::Scan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::IndexScan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::ViewScan(_) | PlanNode::SysViewScan(_) => {
        has_view_or_sys_scan = true;
      }
      _ => {}
    }
  }
  let catalog_opt = has_view_or_sys_scan
    .then_some(ctx.catalog.as_ref())
    .flatten()
    .cloned();
  let view_li: Vec<ViewEntry> = if has_view_or_sys_scan {
    let dir_borrow = dir.borrow();
    let collected: Vec<ViewEntry> = dir_borrow
      .view_li(auth.org_id, auth.db_id)
      .cloned()
      .collect();
    for view in &collected {
      if let Some(backing_id) = view.backing_table
        && !ref_table_id_li.contains(&backing_id)
      {
        ref_table_id_li.push(backing_id);
      }
    }
    collected
  } else {
    Vec::new()
  };
  let pushdown_map = Rc::new(pushdown_map);
  let table_map: Rc<HashMap<TableId, TableMeta>> = Rc::new({
    let dir_borrow = dir.borrow();
    dir_borrow
      .table_li(auth.org_id, auth.db_id)
      .filter(|(_, embed)| has_view_or_sys_scan || ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.clone()))
      .collect()
  });
  // Non-materialized views are bound and compiled once per ViewScan node up
  // front, so their subplans take the same constant folding and TiKV DAG
  // pushdown path as top-level queries. The leaf closure only moves the
  // compiled operator into the outer plan tree.
  let view_exec_map: ViewExecMap<B> = Rc::new(RefCell::new(HashMap::default()));
  if let Some(catalog) = catalog_opt.as_ref() {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    for (index, node) in plan_ref_scan.node_li.iter().enumerate() {
      let PlanNode::ViewScan(view) = node else {
        continue;
      };
      let Some(entry) = view_li
        .iter()
        .find(|item| item.meta.view_id == view.view_id)
      else {
        continue;
      };
      if entry.materialized || entry.query_sql.is_empty() {
        continue;
      }
      let bind_ctx = BindContext::new(
        auth.org_id,
        auth.db_id,
        auth.db_name.as_str(),
        auth.role_name.as_str(),
      )
      .with_search_path(&path_ref_li);
      let role_ctx = RoleContext {
        role_id: auth.role_id,
        is_superuser: auth.is_superuser,
        bypass_rls,
        scope: auth.scope,
      };
      let Ok(mut sub_plan) = bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &entry.query_sql)
      else {
        continue;
      };
      if check_billing_privilege(&sub_plan, &auth).is_err()
        || check_admin_privilege(&sub_plan, &auth).is_err()
      {
        continue;
      }
      if check_plan_table_priv_with_transition_in(
        &engine_rc,
        &auth,
        Some(catalog.as_ref()),
        &sub_plan,
        transition_table_map.as_deref(),
        backend_pid,
      )
      .is_err()
      {
        continue;
      }
      let _ = OptimizerPipeline::optimize_logical(&mut sub_plan, dialect_policy::<PgDialect>());
      let Ok(exec) = compile_plan_rc_with_spi(
        ctx,
        Rc::new(sub_plan),
        param_li,
        PlanCompileCfg {
          sys_host: sys_host.clone(),
          cte_state: HashMap::default(),
          gin: GinPushdown::default(),
          dag_stat: None,
          outer: None,
          sql_srf: HashMap::default(),
          reorder_report: None,
          stats: None,
        },
      ) else {
        continue;
      };
      view_exec_map
        .borrow_mut()
        .insert(PlanId(index as u32), exec);
    }
  }
  // Pre-collect partition child maps per scan node in this query.
  let mut part_child_map: HashMap<TableId, Vec<TableMeta>> = HashMap::default();
  let mut part_dir_map: HashMap<TableId, PartitionDirectory> = HashMap::default();
  for node in plan_ref_scan.node_li.iter() {
    if let PlanNode::Scan(scan) = node
      && let Some(meta) = table_map.get(&scan.table_id)
      && tier2_snapshot.is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      let dir_borrow = dir.borrow();
      let mut stack = tier2_snapshot.partition_child_li(meta.org_id, meta.db_id, meta.table_id);
      let mut child_li = Vec::new();
      while let Some(route) = stack.pop() {
        let child_id = TableId::new(route.table_id);
        if tier2_snapshot.is_partitioned(meta.org_id, meta.db_id, child_id) {
          stack.extend(tier2_snapshot.partition_child_li(meta.org_id, meta.db_id, child_id));
          continue;
        }
        if let Some(child) = dir_borrow.table_by_id(auth.org_id, auth.db_id, child_id) {
          child_li.push(child.meta.clone());
        }
      }
      part_child_map.insert(meta.table_id, child_li);
      if let Some(part_dir) =
        tier2_snapshot.partition_directory(meta.org_id, meta.db_id, meta.table_id)
      {
        part_dir_map.insert(meta.table_id, part_dir);
      }
    }
  }

  let partial_agg_map = scan_dag_map
    .iter()
    .filter_map(|(scan_id, compiled)| {
      let mut layout = compiled.partial_agg.clone()?;
      if layout.streamed {
        layout.streamed = !dag_scan_is_desc(&compiled.plan.root)
          && plan_ref_scan.node(*scan_id).is_some_and(|node| match node {
            PlanNode::Scan(scan) => {
              !part_child_map.contains_key(&scan.table_id)
                && scan_lock_of(&plan_ref_scan, *scan_id).is_none()
                && table_map.get(&scan.table_id).is_some_and(|meta| {
                  let Ok(store) = TableStore::new(meta.clone(), handle_col(meta)) else {
                    return false;
                  };
                  pushdown_map.get(scan_id).is_some_and(|pd| {
                    pd.range_li.is_empty()
                      || pushdown_row_span_li(&store, meta, &pd.range_li)
                        .is_some_and(|spans| !spans.is_empty() && dag_spans_strict_asc(&spans))
                  })
                })
            }
            _ => false,
          });
      }
      Some((*scan_id, layout))
    })
    .collect();
  let pk_plan_cell = Rc::clone(&plan_cell);
  let pk_table_map = Rc::clone(&table_map);
  let pk_txn = Rc::clone(&txn);
  let pk_param_owned = param_owned.clone();
  let pk_transition_table_map = transition_table_map.clone();
  let pk_part_child_map = part_child_map.clone();
  let pk_fn = move |plan: &PlanRef<'_>, id: PlanId| -> ExecResult<Option<PkScanPart<B>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let in_transition = pk_transition_table_map
      .as_ref()
      .is_some_and(|map| map.contains_key(&scan.table_id));
    let is_partitioned = pk_part_child_map.contains_key(&scan.table_id);
    let has_lock = scan_lock_of(plan, id).is_some();
    if in_transition || is_partitioned || has_lock {
      return Ok(None);
    }
    let Some(meta) = pk_table_map.get(&scan.table_id).cloned() else {
      return Err(ExecError::Invalid("scanned relation is not in catalog"));
    };
    let handle = handle_col(&meta);
    let store = TableStore::new(meta, handle).map_err(ExecError::from)?;
    let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
    let owner = {
      let guard = pk_plan_cell.borrow();
      Rc::clone(&guard)
    };
    let residual = scan.filter.map(|expr| {
      Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
        plan: owner,
        expr,
        slot: Rc::new(SlotValue {
          param_li: pk_param_owned.clone(),
          ..SlotValue::default()
        }),
      })))
    });
    Ok(Some(PkScanPart {
      store,
      txn: Rc::clone(&pk_txn),
      projection,
      residual,
    }))
  };
  let exists_agg_f = make_exists_partial_agg_fn(ExistsAggCfg {
    overlay_empty,
    has_real_transport,
    cop_cache,
    dag_backend: dag_backend.clone(),
    copr_client: copr_client.clone(),
    txn_start_ts,
    txn: Rc::clone(&txn),
    effect: Rc::clone(&effect),
    stmt_now_micro,
    param_owned: param_owned.clone(),
    table_map: Rc::clone(&table_map),
    transition_table_map: transition_table_map.clone(),
    part_child_map: part_child_map.clone(),
    pushdown_map: Rc::clone(&pushdown_map),
  });
  let leaf_fn =
    move |plan: &PlanRef<'_>, id: PlanId, outer: LeafOuter<'_>, plan_for_leaf: &Rc<PlanIr>| {
      let Some(node) = plan.node(id) else {
        return Ok(None);
      };
      match node {
        PlanNode::Scan(scan) => {
          if let Some(map) = &transition_table_map
            && let Some(exec) =
              ctx::transition_scan_exec(map, plan_for_leaf, &param_owned, plan, scan)?
          {
            return Ok(Some(exec));
          }
          let Some(meta) = table_map.get(&scan.table_id).cloned() else {
            return Err(ExecError::Invalid("scanned relation is not in catalog"));
          };
          let handle = handle_col(&meta);
          let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
          let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
          let mut out_ty: Vec<SqlType> = projection
            .iter()
            .map(|cid| {
              meta
                .column(*cid)
                .map_or(SqlType::Unknown, |col| col.pg_type)
            })
            .collect();
          for sys in &scan.sys_col_li {
            out_ty.push(sys.sql_type());
          }
          let residual = scan.filter.map(|expr| {
            Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
              plan: Rc::clone(plan_for_leaf),
              expr,
              slot: Rc::new(SlotValue {
                param_li: param_owned.clone(),
                ..SlotValue::default()
              }),
            })))
          });
          let child_meta_li = part_child_map.get(&scan.table_id);
          let is_partitioned = child_meta_li.is_some();
          let scan_lock = scan_lock_of(plan, id);
          let pushed_partial = scan_dag_map
            .get(&id)
            .is_some_and(|compiled| compiled.partial_agg.is_some());
          let dag_out_ty = scan_dag_map
            .get(&id)
            .and_then(|compiled| compiled.partial_agg.as_ref())
            .map_or_else(|| out_ty.clone(), |layout| layout.out_ty.clone());

          // 1. GIN candidate pushdown when a `to_tsvector(col) @@ query` or stored `tsvector @@ query` predicate matched.
          if !pushed_partial
            && !is_partitioned
            && let Some(cand_li) = gin_cand_map.get(&id)
          {
            // A full-text candidate list is a predicate read: rows may appear or
            // disappear between the candidate scan and this lookup, so the table
            // epoch must stay tracked even though the lookup itself is by handle.
            return Ok(Some(build_point_get_exec(PointGetSpec {
              store,
              txn: Rc::clone(&txn),
              handle_li: cand_li.clone(),
              projection,
              out_ty,
              sys_col_li: scan.sys_col_li.clone(),
              residual,
              lock: scan_lock,
              shape: ReadShape::Predicate,
            })));
          }

          // 2. Collect local + equivalence-propagated predicates across enclosing filters and inner joins.
          let pred_slot = SlotValue {
            param_li: param_owned.clone(),
            effect: Some(Rc::clone(&effect)),
            ..SlotValue::default()
          };
          let pred_ctx = collect_scan_context_pred(&ScanPredReq {
            plan,
            scan_id: id,
            scan_filter: scan.filter,
            meta: &meta,
            projection: &projection,
            slot: &pred_slot,
            now_micro: Some(stmt_now_micro),
          });
          let eval_slot = SlotValue {
            param_li: param_owned.clone(),
            effect: Some(Rc::clone(&effect)),
            ..SlotValue::default()
          };
          if !pushed_partial
            && !is_partitioned
            && let Some(pk_handle_li) = extract_pk_point_handle_li_with_prefix(
              plan,
              &pred_ctx.direct_pred_li,
              &PkPointCtx {
                meta: &meta,
                projection: Some(&projection),
                now_micro: Some(stmt_now_micro),
              },
              &eval_slot,
              &pred_ctx.eq_li,
            )
          {
            return Ok(Some(build_point_get_exec(PointGetSpec {
              store,
              txn: Rc::clone(&txn),
              handle_li: pk_handle_li,
              projection,
              out_ty,
              sys_col_li: scan.sys_col_li.clone(),
              residual,
              lock: scan_lock,
              shape: ReadShape::Point,
            })));
          }

          let used_slot_li = compute_scan_used_slot_li(
            plan,
            id,
            projection.len().saturating_add(scan.sys_col_li.len()),
          );
          let hint_ctx = ScanHintCtx {
            plan,
            scan_id: id,
            pred_ctx: &pred_ctx,
            meta: &meta,
            projection: &projection,
            used_slot_li: used_slot_li.as_deref(),
            slot: &eval_slot,
            now_micro: Some(stmt_now_micro),
          };
          let range_hint = if !is_partitioned {
            extract_pk_range_and_limit_ctx(&hint_ctx)
          } else {
            RangeLimitHint::default()
          };
          if !is_partitioned && range_hint.limit == Some(0) {
            return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
              dag_out_ty,
              Vec::new(),
            )))));
          }

          // 3. Transactional secondary index scan (covering or two-stage lookup).
          if !pushed_partial
            && !is_partitioned
            && scan.sys_col_li.is_empty()
            && scan_lock.is_none()
            && let Some(idx_pick) = select_best_secondary_index_with_stats(
              &hint_ctx,
              &range_hint,
              stats.as_deref().map(|s| s as &dyn StatsCatalogSpi),
            )
          {
            // `pushdown.range_li` holds primary-key bound derived from the scan
            // key slot, not bound of this locally chosen secondary index.
            let mut exec = build_secondary_index_exec(SecondaryIndexExecCfg {
              store,
              txn: Rc::clone(&txn),
              copr_client: copr_client.as_ref(),
              meta: &meta,
              index: idx_pick.index.clone(),
              projection,
              used_slot_li: used_slot_li.as_deref(),
              out_ty,
              sys_col_li: &scan.sys_col_li,
              has_lock: false,
              allow_covering: true,
              pushdown_range: None,
              hint: Some(idx_pick),
              residual,
            })?;
            set_lookup_cop_cache(&mut exec, pushdown_map.get(&id));
            return Ok(Some(exec));
          }

          // 4. Real TiKV coprocessor DAG compiled once from the splitter output.
          if let (Some(compiled), Some(pushdown)) = (scan_dag_map.get(&id), pushdown_map.get(&id))
            && !is_partitioned
            && scan_lock.is_none()
          {
            // Consume the splitter's pruned ranges wherever the storage handle
            // form is known; the locally derived bound cover the remaining
            // shapes (for example a key bound that cannot be proven).
            let mut dag_range_li = match pushdown_row_span_li(&store, &meta, &pushdown.range_li) {
              Some(range_li) if !range_li.is_empty() => range_li,
              _ => {
                if !range_hint.range_li.is_empty() {
                  range_hint
                    .range_li
                    .iter()
                    .map(|(s, e)| store.row_span(s.as_deref(), e.as_deref()))
                    .filter(|(s, e)| e.is_empty() || s < e)
                    .collect()
                } else {
                  let (s, e) =
                    store.row_span(range_hint.start.as_deref(), range_hint.stop.as_deref());
                  if e.is_empty() || s < e {
                    vec![(s, e)]
                  } else {
                    Vec::new()
                  }
                }
              }
            };
            if dag_range_li.is_empty() {
              return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
                dag_out_ty,
                Vec::new(),
              )))));
            }
            if pushed_partial
              && compiled.partial_agg.as_ref().is_some_and(|l| l.streamed)
              && !dag_spans_strict_asc(&dag_range_li)
            {
              dag_range_li = normalize_dag_spans(dag_range_li);
            }
            // Multi-range `KeyRanges::split` paging (mirroring TiDB `calculateRemain`)
            // safely resumes half-open pruned ranges without skipping boundary rows;
            // `TiKvDagExec::paging_size()` still disables paging above TopN/Limit/Agg.
            let paging_size = compiled.paging_size();
            let read_mode = dag_read_mode(pushdown.read);
            let busy_ms = u32::try_from(pushdown.read.busy_threshold_ms).unwrap_or(u32::MAX);
            let numeric_scale_li: Vec<Option<u16>> = if pushed_partial {
              // Partial aggregate decimals carry their own TiKV-computed scale.
              vec![None; dag_out_ty.len()]
            } else {
              projection
                .iter()
                .map(|col_id| meta.column(*col_id).and_then(|col| col.numeric_scale()))
                .collect()
            };
            let mut dag = TiKvDagExec::new(
              dag_backend.clone().ok_or(ExecError::Unsupported(
                "no TiKV client is attached to this engine",
              ))?,
              compiled.plan.clone(),
              dag_range_li[0].0.clone(),
              dag_range_li[0].1.clone(),
              txn_start_ts,
              dag_out_ty,
            )
            .with_range_li(dag_range_li)
            .with_read_mode(read_mode)
            .with_busy_threshold_ms(busy_ms)
            .with_paging_size(paging_size)
            .with_cop_cache(pushdown.read.is_cop_cache())
            .with_numeric_scale_li(numeric_scale_li)
            .with_epoch(Rc::clone(&txn), meta.phys_table_id);
            if let Some(shared_copr) = &copr_client {
              dag = dag.with_client(Rc::clone(shared_copr));
            }
            let exec: Box<PhysExec<B>> = Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(dag))));
            let needs_local_filter = pushdown
              .local_li
              .iter()
              .any(|local| matches!(local, LocalExec::LocalFilter { .. }));
            if !pushed_partial
              && needs_local_filter
              && let Some(pred) = residual
            {
              return Ok(Some(Box::new(PhysExec::Filter(FilterExec::new(
                exec, pred, out_ty,
              )))));
            }
            return Ok(Some(exec));
          }
          let mut table_scan =
            TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
              .with_sys_col_li(scan.sys_col_li.clone());
          if let Some((strength, policy)) = scan_lock {
            table_scan = table_scan.with_lock(strength, policy);
          }
          if let Some(used_slot_li) = used_slot_li
            && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
          {
            table_scan = table_scan.with_decode_slot_li(used_slot_li);
          }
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
          if range_hint.reverse {
            table_scan = table_scan.with_reverse(true);
          }
          if let Some(limit) = range_hint.limit {
            table_scan = table_scan.with_limit(limit);
          }
          if let Some(child_meta_li) = child_meta_li {
            let pruned_phys_li = part_dir_map.get(&scan.table_id).and_then(|part_dir| {
              prune_partition_phys_li(
                plan,
                &pred_ctx,
                &projection,
                &pred_slot,
                Some(stmt_now_micro),
                part_dir,
              )
            });
            let mut store_li = Vec::with_capacity(child_meta_li.len());
            for child in child_meta_li {
              if let Some(phys_li) = &pruned_phys_li
                && !phys_li.contains(&child.phys_table_id)
              {
                continue;
              }
              let child_store =
                TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::from)?;
              store_li.push(child_store);
            }
            table_scan = table_scan
              .with_parent_meta(meta.clone())
              .with_store_li(store_li);
          }
          if let Some(pred) = residual {
            table_scan = table_scan.with_residual(pred);
            if let Some(filter_expr) = scan.filter {
              let mut filter_slot_li = Vec::new();
              collect_expr_col(plan, filter_expr, projection.len(), &mut filter_slot_li);
              filter_slot_li.sort_unstable();
              filter_slot_li.dedup();
              if !filter_slot_li.is_empty() {
                table_scan = table_scan.with_filter_slot_li(filter_slot_li);
              }
            }
          }
          Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
            table_scan,
          ))))))
        }
        PlanNode::IndexScan(scan) => {
          let Some(meta) = table_map.get(&scan.table_id).cloned() else {
            return Err(ExecError::Invalid("indexed relation is not in catalog"));
          };
          let handle = handle_col(&meta);
          let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
          let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
          let mut out_ty: Vec<SqlType> = projection
            .iter()
            .map(|cid| {
              meta
                .column(*cid)
                .map_or(SqlType::Unknown, |col| col.pg_type)
            })
            .collect();
          for sys in &scan.sys_col_li {
            out_ty.push(sys.sql_type());
          }
          let residual = scan.filter.map(|expr| {
            Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
              plan: Rc::clone(plan_for_leaf),
              expr,
              slot: Rc::new(SlotValue {
                param_li: param_owned.clone(),
                ..SlotValue::default()
              }),
            })))
          });
          let scan_lock = scan_lock_of(plan, id);
          if scan.sys_col_li.is_empty()
            && scan_lock.is_none()
            && let Some(index) = meta
              .index_li
              .iter()
              .find(|item| item.index_id == scan.index_id)
              .cloned()
          {
            let eval_slot = SlotValue {
              param_li: param_owned.clone(),
              effect: Some(Rc::clone(&effect)),
              ..SlotValue::default()
            };
            let pred_ctx = collect_scan_context_pred(&ScanPredReq {
              plan,
              scan_id: id,
              scan_filter: scan.filter,
              meta: &meta,
              projection: &projection,
              slot: &eval_slot,
              now_micro: Some(stmt_now_micro),
            });
            let pushdown_range = pushdown_index_range(
              &meta,
              &index,
              pushdown_map
                .get(&id)
                .map_or(&[][..], |pushdown| pushdown.range_li.as_slice()),
            );
            let used_slot_li = compute_scan_used_slot_li(plan, id, projection.len());
            let hint_ctx = ScanHintCtx {
              plan,
              scan_id: id,
              pred_ctx: &pred_ctx,
              meta: &meta,
              projection: &projection,
              used_slot_li: used_slot_li.as_deref(),
              slot: &eval_slot,
              now_micro: Some(stmt_now_micro),
            };
            let hint = is_index_usable(&index)
              .then(|| build_index_lookup_hint(&hint_ctx, &index))
              .flatten();
            let mut exec = build_secondary_index_exec(SecondaryIndexExecCfg {
              store,
              txn: Rc::clone(&txn),
              copr_client: copr_client.as_ref(),
              meta: &meta,
              index,
              projection,
              used_slot_li: used_slot_li.as_deref(),
              out_ty,
              sys_col_li: &scan.sys_col_li,
              has_lock: false,
              allow_covering: scan.index_only,
              pushdown_range,
              hint,
              residual,
            })?;
            set_lookup_cop_cache(&mut exec, pushdown_map.get(&id));
            return Ok(Some(exec));
          }
          let proj_len = projection.len();
          let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection, out_ty)
            .with_sys_col_li(scan.sys_col_li.clone());
          if let Some((strength, policy)) = scan_lock {
            table_scan = table_scan.with_lock(strength, policy);
          }
          if let Some(pred) = residual {
            table_scan = table_scan.with_residual(pred);
            if let Some(filter_expr) = scan.filter {
              let mut filter_slot_li = Vec::new();
              collect_expr_col(plan, filter_expr, proj_len, &mut filter_slot_li);
              filter_slot_li.sort_unstable();
              filter_slot_li.dedup();
              if !filter_slot_li.is_empty() {
                table_scan = table_scan.with_filter_slot_li(filter_slot_li);
              }
            }
          }
          Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
            table_scan,
          ))))))
        }
        PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
          scan_id: id,
          scan,
          effect: Some(effect.as_ref()),
          plan_rc: plan_for_leaf,
          param_owned: &param_owned,
          sys_host: sys_host.clone(),
          now_micro: stmt_now_micro,
        })
        .map(|exec| Some(Box::new(exec))),
        PlanNode::TableFunc(func) => build_table_func_exec(TableFuncReq {
          plan,
          plan_for_leaf,
          id,
          func: func.as_ref(),
          param_owned: &param_owned,
          outer,
          sql_srf: &sql_srf,
        }),
        PlanNode::ViewScan(view) => build_view_scan_exec(ViewScanReq {
          plan_for_leaf,
          id,
          view,
          view_exec_map: &view_exec_map,
          view_li: &view_li,
          table_map: &table_map,
          txn: Rc::clone(&txn),
          effect: Rc::clone(&effect),
          engine_rc: Rc::clone(&engine_rc),
          auth: &auth,
          catalog_opt: &catalog_opt,
          search_li: &search_li,
          bypass_rls,
          transition_table_map: &transition_table_map,
          backend_pid,
          sys_host: sys_host.clone(),
          param_owned: &param_owned,
        }),
        _ => Ok(None),
      }
    };
  Rc::new(RefCell::new(LeafFn {
    f: leaf_fn,
    pk_f: pk_fn,
    exists_agg_f,
    plan: plan_cell,
    partial_agg_map,
  }))
}
