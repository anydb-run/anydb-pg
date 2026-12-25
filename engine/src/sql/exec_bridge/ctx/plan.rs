//! Query plan compilation and execution.

use anydb_pg_proto::{FormatCode, TimeZoneSpec};

use super::*;
use crate::{
  sql::{FLAT_NULL_START, prelude::encode_row_cell_into, usage_snapshot::preload_usage_snapshot},
  static_rel::{StaticScanMap, preload_static_scans},
};

/// Compiles and pulls one query plan through `PushdownSplitter` + `anydb_exec`.
pub(crate) async fn execute_query_plan<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root_override: Option<PlanId>,
  scan_stat: Option<Rc<RefCell<ScanRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  let effective_plan = match root_override {
    Some(root) => {
      let mut sub_plan = plan.clone().with_root(root);
      sub_plan.dml_cte_li.clear();
      Rc::new(sub_plan)
    }
    None => Rc::new(plan.clone()),
  };
  pinned(|| execute_query_plan_rc_outer(ctx, effective_plan, param_li, scan_stat, None, None)).await
}

/// Compiles and pulls one subplan or query plan with optional enclosing row and CTE state.
pub(crate) async fn execute_query_plan_with_cte<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root_override: Option<PlanId>,
  outer_row: Option<Vec<OwnedDatum>>,
  cte_state: Option<&CteStateMap>,
) -> PgResult<Vec<DataRow>> {
  let effective_plan = match root_override {
    Some(root) => {
      // A subplan pulled out of a statement must not re-run enclosing data-
      // modifying CTEs, yet still resolves `CteRef` nodes whose rows are
      // already materialized in `cte_state`.
      let mut sub_plan = plan.clone().with_root(root);
      match cte_state {
        Some(state) => sub_plan.dml_cte_li.retain(|(id, _)| state.contains_key(id)),
        None => sub_plan.dml_cte_li.clear(),
      }
      Rc::new(sub_plan)
    }
    None => Rc::new(plan.clone()),
  };
  pinned(|| {
    execute_query_plan_rc_outer(
      ctx,
      effective_plan,
      param_li,
      None,
      outer_row.map(|row| Rc::new(RefCell::new(vec![row]))),
      cte_state.cloned(),
    )
  })
  .await
}

/// Builds an optional system-view host when `plan` uses extensions or system
/// views/functions.
///
/// The C-ABI `SPI_execute` callback is armed only for plans that invoke an
/// extension function; `LANGUAGE sql` routines evaluate through their bound
/// expression plans and never need it.
pub(crate) async fn prepare_exec_host<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<(
  Option<Rc<PgQueryHost<B>>>,
  Option<Rc<RefCell<SpiCache<B>>>>,
  Option<Rc<StaticScanMap>>,
)> {
  let spi_cache = if plan_uses_ext(plan) {
    // An extension call must resolve against the real snapshot; a fabricated
    // empty catalog would silently hide the table it needs.
    let catalog = ctx
      .catalog
      .clone()
      .ok_or_else(|| internal("extension execution requires a catalog snapshot"))?;
    Some(Rc::new(RefCell::new(SpiCache::new(
      Rc::clone(&ctx.engine_rc),
      ctx.auth.clone(),
      ctx.bypass_rls,
      catalog,
      ctx.guc.clone(),
      ctx.stmt_now_micro,
      ctx.backend_pid,
    ))))
  } else {
    None
  };
  pinned(|| preload_usage_snapshot(ctx, plan)).await?;
  let static_scans = pinned(|| preload_static_scans(ctx, plan, param_li))
    .await?
    .map(Rc::new);
  let sys_host = build_sys_host_if_needed_with_pl(ctx, plan, spi_cache.clone());
  Ok((sys_host, spi_cache, static_scans))
}
/// Compiles and pulls a shared query plan without cloning [`PlanIr`].
pub(crate) async fn execute_query_plan_rc<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  scan_stat: Option<Rc<RefCell<ScanRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  pinned(|| execute_query_plan_rc_outer(ctx, plan_rc, param_li, scan_stat, None, None)).await
}

/// Runs `plan` into flat wire buffers when eligible, otherwise returns owned rows.
pub(crate) async fn execute_select_into_flat_or_rows<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  plan: &Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  stmt_kind: StmtKind,
  out: &mut FlatStreamOut<'_>,
) -> PgResult<(Vec<DataRow>, usize, bool)> {
  if !out.col_ty_li.is_empty()
    && stmt_kind != StmtKind::Copy
    && !plan_uses_ext(&PlanIr::as_ref(plan))
  {
    out.buf.clear();
    out.span_li.clear();
    out.row_cnt = 0;
    pinned(|| execute_query_plan_flat_rc(bridge, Rc::clone(plan), param_li, out)).await?;
    return Ok((Vec::new(), out.row_cnt, true));
  }
  let row_li = pinned(|| execute_query_plan_rc(bridge, Rc::clone(plan), param_li, None)).await?;
  let cnt = row_li.len();
  Ok((row_li, cnt, false))
}

/// Target buffers for chunk-by-chunk flat wire encoding without `Vec<DataRow>`.
pub(crate) struct FlatStreamOut<'a> {
  pub(crate) buf: &'a mut Vec<u8>,
  pub(crate) span_li: &'a mut Vec<(u32, u32)>,
  pub(crate) row_cnt: usize,
  pub(crate) col_ty_li: &'a [SqlType],
  pub(crate) col_fmt_li: &'a [FormatCode],
  pub(crate) time_zone: TimeZoneSpec,
}

/// Flat-encodes one [`DataChunk`] directly into `out`, returning the added heap bytes.
pub(crate) fn encode_chunk_into_flat(
  chunk: &DataChunk,
  out: &mut FlatStreamOut<'_>,
) -> PgResult<usize> {
  let out_col_cnt = out.col_ty_li.len();
  let before_buf = out.buf.len();
  let before_span = out.span_li.len();
  out
    .span_li
    .reserve(chunk.row_len().saturating_mul(out_col_cnt));
  for row in 0..chunk.row_len() {
    for i in 0..out_col_cnt {
      let Some(val) = chunk.datum(row, i).filter(|value| !value.is_null()) else {
        out.span_li.push((FLAT_NULL_START, 0));
        continue;
      };
      let ty = out.col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
      let fmt = out.col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
      let start = out.buf.len();
      encode_row_cell_into(out.buf, val, ty, fmt, Some(&out.time_zone))?;
      let len = out.buf.len() - start;
      let start = u32::try_from(start)
        .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
      let len = u32::try_from(len)
        .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
      out.span_li.push((start, len));
    }
    out.row_cnt = out.row_cnt.saturating_add(1);
  }
  Ok(
    out.buf.len().saturating_sub(before_buf).saturating_add(
      out
        .span_li
        .len()
        .saturating_sub(before_span)
        .saturating_mul(size_of::<(u32, u32)>()),
    ),
  )
}

/// Compiles and pulls a query plan, flat-encoding each `DataChunk` directly
/// into `out` and dropping the chunk before pulling the next one.
///
/// Falls back to the caller if the plan uses extensions (which may trigger
/// `SPI_execute` replay).
pub(crate) async fn execute_query_plan_flat_rc<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  out: &mut FlatStreamOut<'_>,
) -> PgResult<()> {
  Box::pin(async move {
    check_billing_privilege(&plan_rc, ctx.auth)?;
    check_plan_table_priv_with_transition(
      ctx.engine,
      ctx.auth,
      ctx.catalog.as_deref(),
      &plan_rc,
      ctx.transition_table_map.as_deref(),
      ctx.backend_pid,
    )?;
    let mut cte_state = CteStateMap::default();
    for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
      if cte_state.contains_key(&cte_plan) {
        continue;
      }
      let dml_out = pinned(|| run_dml_cte(ctx, &plan_rc, cte_plan, &param_li, &cte_state)).await?;
      cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(dml_out.row_li))));
    }
    let (plan_rc, reorder_report, loaded_stats) =
      pinned(|| stats::optimize_query_plan(ctx, plan_rc, &param_li)).await?;
    let reorder_report = Rc::new(reorder_report);
    let (sys_host, _spi_cache, static_scans) = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      pinned(|| prepare_exec_host(ctx, &plan_ref, &param_li)).await?
    };
    let sql_srf = pinned(|| eval_sql_srf_map(ctx, &plan_rc, &param_li, sys_host.as_ref())).await?;
    let _seq_scope = SequenceEvalGuard::new(Rc::clone(&ctx.sequence));
    let gin = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      if plan_has_tsvector_match(&plan_ref) {
        pinned(|| build_gin_pushdown(ctx, &plan_ref, &param_li)).await?
      } else {
        GinPushdown::default()
      }
    };
    let compile_cfg = PlanCompileCfg {
      sys_host: sys_host.clone(),
      cte_state,
      gin,
      scan_stat: None,
      outer: None,
      sql_srf,
      reorder_report: Some(reorder_report),
      stats: loaded_stats,
      static_scans,
    };
    let mut exec = compile_plan_rc_with_spi(ctx, Rc::clone(&plan_rc), &param_li, compile_cfg)?;
    let work_mem = ctx.engine.runtime.work_mem.max(MIN_WORK_MEM);
    let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(ctx.budget)
      .with_abort(ctx.abort.clone())
      .with_effect(Rc::clone(&ctx.effect))
      .with_work_mem(work_mem)
      .with_spill_work_mem(work_mem)
      .with_spill_dir(exec_spill_dir())
      .with_query_tracker(exec_query_tracker(work_mem));
    if let Some(client) = ctx.engine_rc.parallel_client() {
      exec_ctx = exec_ctx.with_parallel(client);
    }
    exec_ctx.now_micro = ctx.stmt_now_micro;
    if let Some(host) = sys_host {
      exec_ctx = exec_ctx.with_sys_host(host);
    }
    let mut mem_guard = exec_ctx.reserve_mem(0).map_err(exec_diag)?;
    while let Some(chunk) = next_chunk_fut(&mut exec, &mut exec_ctx)
      .await
      .map_err(exec_diag)?
    {
      let added = encode_chunk_into_flat(&chunk, out)?;
      mem_guard
        .grow(added)
        .map_err(|_| exec_diag(ExecError::WorkMemExceeded))?;
    }
    drop(mem_guard);
    drop(exec);
    drop(exec_ctx);
    Ok(())
  })
  .await
}

async fn execute_query_plan_rc_outer<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  scan_stat: Option<Rc<RefCell<ScanRuntimeStat>>>,
  outer: Option<OuterRowCell>,
  cte_state: Option<CteStateMap>,
) -> PgResult<Vec<DataRow>> {
  Box::pin(async move {
    // Privileges are enforced before any data-modifying CTE can touch storage,
    // so no execution path can write a row and only then report a denial.
    check_billing_privilege(&plan_rc, ctx.auth)?;
    check_plan_table_priv_with_transition(
      ctx.engine,
      ctx.auth,
      ctx.catalog.as_deref(),
      &plan_rc,
      ctx.transition_table_map.as_deref(),
      ctx.backend_pid,
    )?;
    // Data-modifying CTEs must run once in order, seeding each step into
    // `cte_state` so later CTEs and subqueries can read earlier `RETURNING` rows.
    let mut cte_state = cte_state.unwrap_or_default();
    for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
      if cte_state.contains_key(&cte_plan) {
        continue;
      }
      let out = pinned(|| run_dml_cte(ctx, &plan_rc, cte_plan, &param_li, &cte_state)).await?;
      cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
    }
    let (plan_rc, reorder_report, loaded_stats) =
      pinned(|| stats::optimize_query_plan(ctx, plan_rc, &param_li)).await?;
    let reorder_report = Rc::new(reorder_report);
    let (sys_host, spi_cache, static_scans) = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      pinned(|| prepare_exec_host(ctx, &plan_ref, &param_li)).await?
    };
    let sql_srf = pinned(|| eval_sql_srf_map(ctx, &plan_rc, &param_li, sys_host.as_ref())).await?;
    // A native extension may call `SPI_execute` with a relation the statement
    // did not name: the first attempt records those relations and returns
    // empty rows, the single replay below loads exactly them and re-pulls the
    // plan. The replay is an idempotent re-read, not a second execution:
    // sequence cursors rewind so `nextval` and `setval` replay the reserved
    // values, and staged effects are discarded so notifications and sleeps
    // apply exactly once.
    let mut replayed = false;
    let _seq_scope = SequenceEvalGuard::new(Rc::clone(&ctx.sequence));
    loop {
      let gin = {
        let plan_ref = PlanIr::as_ref(&plan_rc);
        if plan_has_tsvector_match(&plan_ref) {
          pinned(|| build_gin_pushdown(ctx, &plan_ref, &param_li)).await?
        } else {
          GinPushdown::default()
        }
      };
      let compile_cfg = PlanCompileCfg {
        sys_host: sys_host.clone(),
        cte_state: cte_state.clone(),
        gin,
        scan_stat: scan_stat.clone(),
        outer: outer.clone(),
        sql_srf: sql_srf.clone(),
        reorder_report: Some(Rc::clone(&reorder_report)),
        stats: loaded_stats.clone(),
        static_scans: static_scans.clone(),
      };
      let mut exec = compile_plan_rc_with_spi(ctx, Rc::clone(&plan_rc), &param_li, compile_cfg)?;
      let work_mem = ctx.engine.runtime.work_mem.max(MIN_WORK_MEM);
      let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(ctx.budget)
        .with_abort(ctx.abort.clone())
        .with_effect(Rc::clone(&ctx.effect))
        .with_work_mem(work_mem)
        .with_spill_work_mem(work_mem)
        .with_spill_dir(exec_spill_dir())
        .with_query_tracker(exec_query_tracker(work_mem));
      if let Some(client) = ctx.engine_rc.parallel_client() {
        exec_ctx = exec_ctx.with_parallel(client);
      }
      // Every operator of the statement observes the same `now()`.
      exec_ctx.now_micro = ctx.stmt_now_micro;
      if let Some(host) = sys_host.clone() {
        exec_ctx = exec_ctx.with_sys_host(host);
      }
      if let Some(stat) = scan_stat.clone() {
        exec_ctx = exec_ctx.with_scan_stat(stat);
      }
      let mut row_li = Vec::new();
      while let Some(chunk) = next_chunk_fut(&mut exec, &mut exec_ctx)
        .await
        .map_err(exec_diag)?
      {
        for row in 0..chunk.row_len() {
          let mut value_li = Vec::with_capacity(chunk.col_len());
          for col in 0..chunk.col_len() {
            value_li.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
          }
          row_li.push(value_li);
        }
      }
      drop(exec);
      drop(exec_ctx);
      if let Some(cache) = &spi_cache
        && cache.borrow().needs_reload()
      {
        if replayed {
          // The replay still reports unloaded relations, so the cache cannot
          // serve them: fail instead of spinning or returning silently empty
          // rows.
          return Err(internal("SPI relation could not be loaded for replay"));
        }
        let (missing, catalog) = {
          let guard_cache = cache.borrow();
          (guard_cache.missing_table_li(), guard_cache.catalog())
        };
        let mut guard = ctx.txn.lock().await;
        for table_id in missing {
          if !cache.borrow().has_table(table_id) {
            let (meta, row_li) = SpiCache::fetch_table(&catalog, &mut guard, table_id).await?;
            cache.borrow_mut().insert_table(table_id, meta, row_li);
          }
        }
        drop(guard);
        cache.borrow_mut().clear_missing();
        replayed = true;
        ctx.sequence.borrow_mut().reset_eval_cursor();
        let mut effect = ctx.effect.borrow_mut();
        effect.notify_li.clear();
        effect.sleep_sec = 0.0;
        continue;
      }
      return Ok(row_li);
    }
  })
  .await
}

/// Splits `plan` across its main root and all reachable subqueries, CTE bodies
/// and DML-CTE roots in a single post-order pass.
///
/// Shared by execution and `EXPLAIN (TIKV)` so both observe the exact same
/// pushdown plan.
pub(crate) fn split_plan_leaves<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_ref: &PlanRef<'_>,
  root: PlanId,
  param_li: &[OwnedDatum],
) -> PgResult<Vec<LeafPushdown>> {
  PushdownSplitter::<PgDialect>::new(*plan_ref, SplitterCtx::default())
    .split_all_leaves_with(root, |leaf| {
      build_splitter_ctx_for_leaf(ctx, plan_ref, leaf, param_li)
    })
    .map_err(plan_diag_err)
}

/// Compiles `plan_rc` into a [`PhysExec<B>`] tree backed by live `EngineCtx` leaves.
pub(crate) fn compile_plan_rc_with_spi<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: &[OwnedDatum],
  cfg: PlanCompileCfg<B>,
) -> PgResult<PhysExec<B>> {
  let PlanCompileCfg {
    sys_host,
    cte_state,
    gin,
    scan_stat,
    outer,
    sql_srf,
    reorder_report,
    stats,
    static_scans,
  } = cfg;
  // A covering GIN index answers its expression predicate exactly, so drop
  // that conjunct from the residual filter before compilation.
  let plan_rc = if gin.cover_li.is_empty() {
    plan_rc
  } else {
    let mut rewritten = (*plan_rc).clone();
    for (node_id, covered) in &gin.cover_li {
      elide_conjunct(&mut rewritten, *node_id, &[*covered]).map_err(plan_diag_err)?;
    }
    Rc::new(rewritten)
  };
  let plan_ref = PlanIr::as_ref(&plan_rc);
  let leaf_li = split_plan_leaves(ctx, &plan_ref, plan_rc.root(), param_li)?;
  let mut pushdown_map = HashMap::with_capacity(leaf_li.len());
  for leaf in &leaf_li {
    if let Some(scan_id) = leaf.plan.scan_plan_id {
      pushdown_map.insert(scan_id, leaf.plan.clone());
    }
  }
  let leaf = make_leaf_fn(
    ctx,
    LeafPlan {
      plan_rc: &plan_rc,
      pushdown_map,
      sql_srf,
      stats,
      static_scans,
    },
    param_li,
    sys_host.clone(),
    gin.cand_map,
  );
  let mut compiler =
    Compiler::<PgDialect, PgQueryProvider<B>, _, B>::new_rc(Rc::clone(&plan_rc), leaf)
      .with_param_li(param_li.to_vec())
      .with_cte_state(cte_state)
      .with_effect(Rc::clone(&ctx.effect))
      .with_spill_work_mem(ctx.engine.runtime.work_mem.max(MIN_WORK_MEM));
  if let Some(outer) = outer {
    compiler = compiler.with_outer_shared(outer);
  }
  if let Some(host) = sys_host {
    compiler = compiler.with_sys_host(host);
  }
  if let Some(stat) = scan_stat {
    compiler = compiler.with_scan_stat(stat);
  }
  if let Some(report) = reorder_report {
    compiler = compiler.with_reorder_report(report);
  }
  compiler.build_root().map_err(exec_diag)
}
