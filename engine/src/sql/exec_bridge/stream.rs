//! Incremental portal execution backed by [`PhysExec::pull_portal`].

use anydb_catalog::SchemaFence;
use anydb_spi_kv::KvStore;
use hio_sync::AbortToken;

use super::{
  ctx::{PlanCompileCfg, compile_plan_rc_with_spi, prepare_exec_host},
  prelude::*,
  sql_srf::eval_sql_srf_map,
  *,
};
use crate::sql::{
  GucWrite,
  dml_host::{MIN_WORK_MEM, run_dml_cte},
};

/// Ownable incremental query state held inside an extended-protocol portal.
pub(crate) struct PortalStream<B: KvStore + Clone + 'static> {
  pub(crate) exec: PhysExec<B>,
  pub(crate) exec_ctx: ExecContext<PgDialect, PgQueryProvider<B>, B>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) eval_effect: Rc<RefCell<EvalEffect>>,
  pub(crate) explicit: bool,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: AbortToken,
  pub(crate) schema_fence: Option<SchemaFence>,
  pub(crate) fence_armed: bool,
  pub(crate) col_name_li: Rc<Vec<String>>,
  pub(crate) col_ty_li: Rc<Vec<SqlType>>,
  pub(crate) col_tymod_li: Rc<Vec<i32>>,
  pub(crate) row_cnt: usize,
}

/// Result of one incremental portal pull.
pub(crate) type PortalPullOut = Result<Option<DataChunk>, ExecError>;

#[inline(never)]
pub(crate) fn pull_portal_fut<'a, B: KvStore + Clone + 'static>(
  exec: &'a mut PhysExec<B>,
  ctx: &'a mut ExecContext<PgDialect, PgQueryProvider<B>, B>,
) -> Pin<Box<impl Future<Output = PortalPullOut> + 'a>> {
  Box::pin(exec.pull_portal(ctx))
}

/// Metadata passed into [`prepare_query_stream_rc`] to construct a [`PortalStream<B>`].
pub(crate) struct StreamInit {
  pub(crate) explicit: bool,
  pub(crate) max_row: Option<usize>,
  pub(crate) schema_fence: Option<SchemaFence>,
  pub(crate) fence_armed: bool,
  pub(crate) col_name_li: Rc<Vec<String>>,
  pub(crate) col_ty_li: Rc<Vec<SqlType>>,
  pub(crate) col_tymod_li: Rc<Vec<i32>>,
}

/// Compiles a query plan into an incremental [`PortalStream<B>`] without pulling rows yet.
pub(crate) async fn prepare_query_stream_rc<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  init: StreamInit,
) -> PgResult<PortalStream<B>> {
  // The stream pre-runs data-modifying CTEs before compiling, so the guards
  // must run first or a denied statement could already have written rows.
  check_billing_privilege(&plan_rc, ctx.auth)?;
  check_admin_privilege(&plan_rc, ctx.auth)?;
  check_plan_table_priv_with_transition_in(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    &plan_rc,
    ctx.transition_table_map.as_deref(),
    ctx.backend_pid,
  )?;
  let mut cte_state: CteStateMap = HashMap::default();
  for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
    let out = Box::pin(run_dml_cte(ctx, &plan_rc, cte_plan, &param_li, &cte_state)).await?;
    cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
  }
  let (plan_rc, reorder_report, loaded_stats) =
    pinned(|| stats::optimize_query_plan(ctx, plan_rc, &param_li)).await?;
  let reorder_report = Rc::new(reorder_report);
  let (sys_host, _spi_cache) = {
    let plan_ref = PlanIr::as_ref(&plan_rc);
    pinned(|| prepare_exec_host(ctx, &plan_ref)).await?
  };
  let sql_srf = eval_sql_srf_map(ctx, &plan_rc, &param_li, sys_host.as_ref()).await?;
  let gin = {
    let plan_ref = PlanIr::as_ref(&plan_rc);
    if plan_has_tsvector_match(&plan_ref) {
      Box::pin(build_gin_pushdown(ctx, &plan_ref, &param_li)).await?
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
  };
  let exec = compile_plan_rc_with_spi(ctx, plan_rc, &param_li, compile_cfg)?;
  let work_mem = ctx.engine.runtime.work_mem.max(MIN_WORK_MEM);
  let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(ctx.budget)
    .with_abort(ctx.abort.clone())
    .with_effect(Rc::clone(&ctx.effect))
    .with_max_row(init.max_row)
    .with_work_mem(work_mem)
    .with_spill_work_mem(work_mem)
    .with_spill_dir(ctx::exec_spill_dir())
    .with_query_tracker(ctx::exec_query_tracker(work_mem));
  exec_ctx.now_micro = ctx.stmt_now_micro;
  if let Some(host) = sys_host {
    exec_ctx = exec_ctx.with_sys_host(host);
  }
  Ok(PortalStream {
    exec,
    exec_ctx,
    guc_update_li: Rc::clone(&ctx.guc_update_li),
    eval_effect: Rc::clone(&ctx.effect),
    explicit: init.explicit,
    budget: ctx.budget,
    abort: ctx.abort.clone(),
    schema_fence: init.schema_fence,
    fence_armed: init.fence_armed,
    col_name_li: init.col_name_li,
    col_ty_li: init.col_ty_li,
    col_tymod_li: init.col_tymod_li,
    row_cnt: 0,
  })
}
