//! Leaf builders for table functions and view scans.

use anydb_base::DatabaseId;

use super::*;
use crate::static_rel::StaticScanMap;

/// Inputs to build one table-function leaf operator.
pub(super) struct TableFuncReq<'a, 'p, 'o> {
  pub(super) plan: &'a PlanRef<'p>,
  pub(super) plan_for_leaf: &'a Rc<PlanIr>,
  pub(super) id: PlanId,
  pub(super) func: &'a anydb_plan::TableFuncNode,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) outer: LeafOuter<'o>,
  pub(super) sql_srf: &'a sql_srf::SqlSrfMap,
}

pub(super) fn build_table_func_exec<B: KvStore + Clone + 'static>(
  req: TableFuncReq<'_, '_, '_>,
) -> ExecResult<Option<Box<PhysExec<B>>>> {
  let TableFuncReq {
    plan,
    plan_for_leaf,
    id,
    func,
    param_owned,
    outer,
    sql_srf,
  } = req;
  let expr_li = extract_expr_ref_li(plan, func.arg_li.clone())?;
  let slot = SlotValue {
    param_li: param_owned.to_vec(),
    outer_shared: outer.cloned(),
    ..SlotValue::default()
  };
  let arg_li = expr_li
    .iter()
    .map(|expr| {
      ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
        plan: Rc::clone(plan_for_leaf),
        expr: *expr,
        slot: Rc::new(slot.clone()),
      }))
    })
    .collect();
  let outcome = sql_srf.get(&id);
  let out_ty = match outcome {
    Some(outcome) => ext_srf_out_ty(
      func.col_len as usize,
      func.ordinality,
      &outcome.out_col_ty_li,
      outcome.ret_ty,
    ),
    None => table_func_out_ty(plan, func),
  };
  let sql_srf_row_li = outcome.map(|outcome| outcome.row_li.clone());
  let col_def_li = func
    .col_def_li
    .iter()
    .map(|(name, ty)| (name.as_str().to_owned(), *ty))
    .collect();
  let ext_name = func
    .ext_func_name
    .as_ref()
    .map(|name| name.as_str().to_owned());
  Ok(Some(Box::new(PhysExec::TableFunc(Box::new(
    TableFuncExec::new(TableFuncSpec {
      func: func.func,
      arg_li,
      col_def_li,
      ordinality: func.ordinality,
      col_len: func.col_len as usize,
      out_ty,
      ext_name,
      sql_srf_row_li,
    }),
  )))))
}

/// Inputs to build one non-materialized or materialized view scan.
pub(super) struct ViewScanReq<'a, B: KvStore + Clone + 'static> {
  pub(super) plan_for_leaf: &'a Rc<PlanIr>,
  pub(super) id: PlanId,
  pub(super) view: &'a anydb_plan::ViewScanNode,
  pub(super) view_exec_map: &'a ViewExecMap<B>,
  pub(super) view_li: &'a [ViewEntry],
  pub(super) table_map: &'a HashMap<TableId, TableMeta>,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) effect: Rc<RefCell<EvalEffect>>,
  pub(super) engine_rc: Rc<EngineCtx<B>>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) catalog_opt: &'a Option<Rc<EmbedCatalog>>,
  pub(super) search_li: &'a [String],
  pub(super) bypass_rls: bool,
  pub(super) transition_table_map: &'a Option<Rc<TransitionTableMap>>,
  pub(super) backend_pid: i32,
  pub(super) sys_host: Option<Rc<PgQueryHost<B>>>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) static_scans: Option<Rc<StaticScanMap>>,
}

pub(super) fn build_view_scan_exec<B: KvStore + Clone + 'static>(
  req: ViewScanReq<'_, B>,
) -> ExecResult<Option<Box<PhysExec<B>>>> {
  let ViewScanReq {
    plan_for_leaf,
    id,
    view,
    view_exec_map,
    view_li,
    table_map,
    txn,
    effect,
    engine_rc,
    auth,
    catalog_opt,
    search_li,
    bypass_rls,
    transition_table_map,
    backend_pid,
    sys_host,
    param_owned,
    static_scans,
  } = req;
  if let Some(exec) = view_exec_map.borrow_mut().remove(&id) {
    let mut base_exec = exec;
    if let Some(filter) = view.filter {
      let schema = base_exec.schema().to_vec();
      let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
        plan: Rc::clone(plan_for_leaf),
        expr: filter,
        slot: Rc::new(SlotValue {
          param_li: param_owned.to_vec(),
          ..SlotValue::default()
        }),
      })));
      base_exec = PhysExec::Filter(FilterExec::new(Box::new(base_exec), pred, schema));
    }
    return Ok(Some(Box::new(base_exec)));
  }
  let Some(entry) = view_li
    .iter()
    .find(|item| item.meta.view_id == view.view_id)
  else {
    return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      Vec::new(),
      Vec::new(),
    )))));
  };
  let out_ty: Vec<SqlType> = entry.meta.col_li.iter().map(|col| col.sql_type).collect();
  if entry.materialized && !entry.populated {
    return Err(ExecError::Diag(Box::new(SqlDiag::new(
      "55000",
      format!(
        "materialized view \"{}\" has not been populated",
        entry.meta.name.as_str()
      ),
    ))));
  }
  let mut base_exec = if entry.materialized
    && let Some(backing_id) = entry.backing_table
    && let Some(backing_meta) = table_map.get(&backing_id).cloned()
  {
    check_view_select_priv_in(
      &engine_rc,
      auth,
      catalog_opt.as_deref(),
      entry.meta.view_id,
      backend_pid,
    )
    .map_err(ExecError::Diag)?;
    let store =
      TableStore::new(backing_meta.clone(), handle_col(&backing_meta)).map_err(ExecError::from)?;
    let projection = store.full_projection();
    let col_ty: Vec<SqlType> = projection
      .iter()
      .map(|cid| {
        backing_meta
          .column(*cid)
          .map_or(SqlType::Unknown, |c| c.pg_type)
      })
      .collect();
    PhysExec::Scan(Box::new(ScanExec::Table(TableScanExec::new(
      store,
      Rc::clone(&txn),
      projection,
      col_ty,
    ))))
  } else if !entry.query_sql.is_empty()
    && let Some(catalog) = catalog_opt.as_ref()
  {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let org_id = OrgId::new(auth.tenant_id.get());
    let role_id = RoleId::new(auth.principal_id.get());
    let cap_mask = if auth.is_superuser || auth.is_system {
      CapMask::from_raw(CAP_TENANT_ADMIN)
    } else {
      CapMask::from_raw(0)
    };
    let bind_ctx = BindContext::new(
      org_id,
      DatabaseId::new(auth.db_id.get()),
      auth.db_name.as_ref(),
      auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask,
    };
    let mut sub_plan = bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &entry.query_sql)
      .map_err(|_err| ExecError::Unsupported("view definition could not bind"))?;
    check_billing_privilege(&sub_plan, auth).map_err(ExecError::Diag)?;
    // The view definition may read tables the statement never named, so
    // its freshly bound subplan is checked before it compiles or runs.
    check_plan_table_priv_with_transition_in(
      &engine_rc,
      auth,
      catalog_opt.as_deref(),
      &sub_plan,
      transition_table_map.as_deref(),
      backend_pid,
    )
    .map_err(ExecError::Diag)?;
    let _ = prune_columns(&mut sub_plan);
    let _ =
      OptimizerPipeline::fold_constants_with_policy(&mut sub_plan, dialect_policy::<PgDialect>());
    let sub_rc = Rc::new(sub_plan);
    let sub_leaf = build_sub_leaf(SubLeafCfg {
      plan_rc: &sub_rc,
      table_map,
      txn: Rc::clone(&txn),
      param_owned,
      sys_host: sys_host.clone(),
      engine_rc: Rc::clone(&engine_rc),
      static_scans,
    });
    let mut compiler = Compiler::<PgDialect, PgQueryProvider<B>, _, B>::new_rc(sub_rc, sub_leaf)
      .with_param_li(param_owned.to_vec())
      .with_effect(Rc::clone(&effect));
    if let Some(host) = sys_host.as_ref() {
      compiler = compiler.with_sys_host(Rc::clone(host));
    }
    compiler.build_root()?
  } else {
    PhysExec::Values(ValuesExec::new(out_ty.clone(), Vec::new()))
  };
  if let Some(filter) = view.filter {
    let schema = base_exec.schema().to_vec();
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_for_leaf),
      expr: filter,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })));
    base_exec = PhysExec::Filter(FilterExec::new(Box::new(base_exec), pred, schema));
  }
  Ok(Some(Box::new(base_exec)))
}

/// Inputs used to assemble a [`PointGetExec`] scan node.
pub(super) struct PointGetSpec<B: KvStore + Clone + 'static> {
  pub(super) store: TableStore,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) handle_li: Vec<Handle>,
  pub(super) projection: Vec<ColId>,
  pub(super) out_ty: Vec<SqlType>,
  pub(super) sys_col_li: Vec<SystemColumn>,
  pub(super) residual: Option<Predicate>,
  pub(super) lock: Option<(StoreLockStrength, LockWait)>,
  pub(super) shape: ReadShape,
}

/// Builds a [`PointGetExec`] boxed operator with optional residual filter and row locks.
pub(super) fn build_point_get_exec<B: KvStore + Clone + 'static>(
  spec: PointGetSpec<B>,
) -> Box<PhysExec<B>> {
  let mut point = PointGetExec::new(
    spec.store,
    spec.txn,
    spec.handle_li,
    spec.projection,
    spec.out_ty,
  )
  .with_sys_col_li(spec.sys_col_li)
  .with_read_shape(spec.shape);
  if let Some(pred) = spec.residual {
    point = point.with_residual(pred);
  }
  if let Some((strength, policy)) = spec.lock {
    point = point.with_lock(strength, policy);
  }
  Box::new(PhysExec::Scan(Box::new(ScanExec::Point(point))))
}

/// Inputs used to assemble one base [`TableScanExec`] with bounds, locks, and residual filter.
pub(super) struct BaseTableScanReq<'a, B: KvStore + Clone + 'static> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) plan_owner: &'a Rc<PlanIr>,
  pub(super) scan_filter: Option<ExprId>,
  pub(super) sys_col_li: Vec<SystemColumn>,
  pub(super) store: TableStore,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) projection: Vec<ColId>,
  pub(super) out_ty: Vec<SqlType>,
  pub(super) range_hint: RangeLimitHint,
  pub(super) apply_limit: bool,
  pub(super) used_slot_li: Option<Vec<usize>>,
  pub(super) scan_lock: Option<(StoreLockStrength, LockWait)>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) effect: &'a Rc<RefCell<EvalEffect>>,
}

/// Builds a [`TableScanExec`] preserving bounds, locks, decode projection, and `EvalEffect`.
pub(super) fn build_base_table_scan_exec<B: KvStore + Clone + 'static>(
  req: BaseTableScanReq<'_, B>,
) -> TableScanExec<B> {
  let BaseTableScanReq {
    plan,
    plan_owner,
    scan_filter,
    sys_col_li,
    store,
    txn,
    projection,
    out_ty,
    range_hint,
    apply_limit,
    used_slot_li,
    scan_lock,
    param_owned,
    effect,
  } = req;
  let proj_len = projection.len();
  let out_len = out_ty.len();
  let mut table_scan =
    TableScanExec::new(store, txn, projection, out_ty).with_sys_col_li(sys_col_li);
  if let Some((strength, policy)) = scan_lock {
    table_scan = table_scan.with_lock(strength, policy);
  }
  if let Some(used) = used_slot_li
    && used.len() < out_len
  {
    table_scan = table_scan.with_decode_slot_li(used);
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
  if apply_limit && let Some(limit) = range_hint.limit {
    table_scan = table_scan.with_limit(limit);
  }
  if let Some(filter_expr) = scan_filter {
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_owner),
      expr: filter_expr,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        effect: Some(Rc::clone(effect)),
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
  table_scan
}
