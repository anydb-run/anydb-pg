//! Per-row correlated subquery plans for embedded DML statements.

use anydb_exec::DmlCorrelatedSubquery;
use anydb_spi_kv::KvStore;

use super::{
  ctx::{PlanCompileCfg, compile_plan_rc_with_spi},
  prelude::*,
  sql_srf::eval_sql_srf_map,
  *,
};

/// Builds the per-row correlated subquery set of one DML plan node.
///
/// The shared subquery cell is seeded by the caller with the pre-evaluated
/// uncorrelated subqueries, so every DML clause reads one consistent slot
/// space. Correlated plans are rebuilt per locked row by the executor.
pub(crate) async fn build_dml_correlated<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  root: PlanId,
  param_li: &[OwnedDatum],
  cte_state: &CteStateMap,
  prebuilt_host: Option<Rc<PgQueryHost<B>>>,
) -> PgResult<Option<DmlCorrelatedSubquery<B>>> {
  let plan_rc = Rc::new(plan.clone());
  let plan_ref = PlanIr::as_ref(&plan_rc);
  let (sys_host, static_scans) = match prebuilt_host {
    Some(host) => (Some(host), None),
    None => {
      let (host, _, scans) = pinned(|| prepare_exec_host(ctx, &plan_ref, param_li)).await?;
      (host, scans)
    }
  };
  let sql_srf = eval_sql_srf_map(ctx, &plan_rc, param_li, sys_host.as_ref()).await?;
  let leaf = make_leaf_fn(
    ctx,
    LeafPlan {
      plan_rc: &plan_rc,
      pushdown_map: HashMap::default(),
      sql_srf,
      stats: None,
      static_scans,
    },
    param_li,
    sys_host.clone(),
    HashMap::default(),
  );
  let mut compiler =
    Compiler::<PgDialect, PgQueryProvider<B>, _, B>::new_rc(Rc::clone(&plan_rc), leaf)
      .with_param_li(param_li.to_vec())
      .with_cte_state(cte_state.clone())
      .with_effect(Rc::clone(&ctx.effect));
  if let Some(host) = sys_host {
    compiler = compiler.with_sys_host(host);
  }
  compiler.build_dml_correlated(root).map_err(exec_diag)
}

/// Compiles one DML input subplan into a streaming operator.
///
/// `INSERT ... SELECT` feeds the source pipeline straight into the insert
/// executor, so the host never materializes a second copy of the source rows.
pub(crate) async fn compile_dml_input<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  root: PlanId,
  param_li: &[OwnedDatum],
  cte_state: &CteStateMap,
  prebuilt_host: Option<Rc<PgQueryHost<B>>>,
) -> PgResult<Box<PhysExec<B>>> {
  let mut sub_plan = plan.clone().with_root(root);
  sub_plan
    .dml_cte_li
    .retain(|(cte_id, _)| cte_state.contains_key(cte_id));
  let plan_rc = Rc::new(sub_plan);
  let plan_ref = PlanIr::as_ref(&plan_rc);
  let (sys_host, static_scans) = match prebuilt_host {
    Some(host) => (Some(host), None),
    None => {
      let (host, _, scans) = pinned(|| prepare_exec_host(ctx, &plan_ref, param_li)).await?;
      (host, scans)
    }
  };
  let sql_srf = eval_sql_srf_map(ctx, &plan_rc, param_li, sys_host.as_ref()).await?;
  let gin = if plan_has_tsvector_match(&plan_ref) {
    Box::pin(build_gin_pushdown(ctx, &plan_ref, param_li)).await?
  } else {
    GinPushdown::default()
  };
  let cfg = PlanCompileCfg {
    sys_host,
    cte_state: cte_state.clone(),
    gin,
    scan_stat: None,
    outer: None,
    sql_srf,
    reorder_report: None,
    stats: None,
    static_scans,
  };
  let exec = compile_plan_rc_with_spi(ctx, plan_rc, param_li, cfg)?;
  Ok(Box::new(exec))
}
