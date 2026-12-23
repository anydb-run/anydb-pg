//! Asynchronous `LANGUAGE sql` set-returning function evaluation and row shaping.

use core::{future::Future, pin::Pin};

use anydb_base::DatabaseId;
use anydb_pg_plpgsql::Error as PlError;
use anydb_pg_sysview::SequenceState;
use anydb_spi_kv::KvStore;

use super::{prelude::*, *};
use crate::{
  engine::{OrgId, SequenceEvalGuard},
  pl_host::{EmbedRoutineHost, HostReq},
  sql::util,
  tier2::{Tier2Error, definer_identity},
};

/// Registry prefix tagging `LANGUAGE sql` routines in `TableFunc::ExtSrf`.
const SQL_UDF_PREFIX: &str = "__sql_udf:";

/// Maximum async nesting depth for table-reading `LANGUAGE sql` SRFs.
const SQL_SRF_DEPTH: u8 = 32;

/// Internal session setting carrying the async SQL SRF nesting depth.
///
/// The leading control byte keeps the name from colliding with any session
/// setting, and the value only lives in host-local copies. Every routine host
/// clones the caller's GUC map, which makes this value follow the
/// `exec_sql_srf_body -> execute_sql -> nested plan` chain across await points
/// without a shared counter or a thread-local.
const SQL_SRF_DEPTH_GUC: &str = "\u{1}anydb.sql_srf_depth";

/// Materialized schema and rows from one asynchronous `LANGUAGE sql` SRF call.
#[derive(Clone)]
pub(super) struct SqlSrfOutcome {
  pub(super) ret_ty: SqlType,
  pub(super) out_col_ty_li: Vec<SqlType>,
  pub(super) row_li: Vec<Vec<OwnedDatum>>,
}

/// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
pub(super) type SqlSrfMap = HashMap<PlanId, SqlSrfOutcome>;

/// One standalone `TableFunc::ExtSrf` SQL call awaiting async evaluation.
struct PendingSqlSrf {
  plan_id: PlanId,
  routine: SqlRoutine,
  eval_arg_li: Vec<OwnedDatum>,
}

/// Evaluates all non-correlated `__sql_udf:*` `TableFunc::ExtSrf` nodes in `plan_rc`.
///
/// Correlated `LATERAL` invocations whose arguments fail standalone evaluation
/// are left out of the returned map so `leaf` can evaluate them per outer row.
///
/// The depth is request-scoped state owned by the caller, never a shared
/// counter: concurrent statements on the same core each start at depth zero
/// and cannot poison each other's recursion limit. Nested routine bodies
/// inherit it through the host GUC copy chain.
pub(super) fn eval_sql_srf_map<'a, B: KvStore + Clone + 'static>(
  ctx: &'a BridgeCtx<'a, B>,
  plan_rc: &'a Rc<PlanIr>,
  param_li: &'a [OwnedDatum],
  sys_host: Option<&'a Rc<PgQueryHost<B>>>,
) -> Pin<Box<impl Future<Output = PgResult<SqlSrfMap>> + 'a>> {
  Box::pin(eval_sql_srf_map_at(
    ctx,
    plan_rc,
    param_li,
    sys_host,
    sql_srf_depth(ctx),
  ))
}

/// Reads the async SQL SRF nesting depth inherited from the caller host.
fn sql_srf_depth<B: KvStore + Clone + 'static>(ctx: &BridgeCtx<'_, B>) -> u8 {
  ctx
    .guc
    .get(SQL_SRF_DEPTH_GUC)
    .and_then(|raw| raw.parse::<u8>().ok())
    .unwrap_or(0)
}

/// Depth-aware body of [`eval_sql_srf_map`].
async fn eval_sql_srf_map_at<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  sys_host: Option<&Rc<PgQueryHost<B>>>,
  depth: u8,
) -> PgResult<SqlSrfMap> {
  let has_sql_srf = plan_rc.node_li.iter().any(|node| {
    matches!(
      node,
      PlanNode::TableFunc(tf)
        if tf.func == TableFunc::ExtSrf
          && tf
            .ext_func_name
            .as_ref()
            .is_some_and(|name| name.as_str().starts_with(SQL_UDF_PREFIX))
    )
  });
  if !has_sql_srf {
    return Ok(HashMap::default());
  }

  let routine_li = ctx.engine.tier2.sql_function_li(
    OrgId::new(ctx.auth.tenant_id.get()),
    DatabaseId::new(ctx.auth.db_id.get()),
  );
  let mut routine_map = HashMap::with_capacity(routine_li.len());
  for routine in routine_li {
    routine_map.insert(routine.runtime_key(), routine);
  }
  if routine_map.is_empty() {
    return Ok(HashMap::default());
  }

  let mut pending_li: Vec<PendingSqlSrf> = Vec::new();
  {
    let plan_ref = PlanIr::as_ref(plan_rc);
    let slot = SlotValue {
      param_li: param_li.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: sys_host.map(Rc::as_ref),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(ctx.stmt_now_micro),
      effect: Some(ctx.effect.as_ref()),
    };
    for (idx, node) in plan_rc.node_li.iter().enumerate() {
      let PlanNode::TableFunc(func) = node else {
        continue;
      };
      if func.func != TableFunc::ExtSrf {
        continue;
      }
      let Some(fname) = func.ext_func_name.as_ref().map(LocalHipStr::as_str) else {
        continue;
      };
      if !fname.starts_with(SQL_UDF_PREFIX) {
        continue;
      }
      let Some(routine) = routine_map.get(fname) else {
        continue;
      };
      let arg_li = extract_expr_ref_li(&plan_ref, func.arg_li.clone()).map_err(exec_diag)?;
      let mut eval_arg_li = Vec::with_capacity(arg_li.len());
      let mut needs_outer = false;
      for expr in arg_li {
        match eval_expr_env(&plan_ref, expr, &[], &slot, env) {
          Ok(val) => eval_arg_li.push(val),
          Err(_) => {
            needs_outer = true;
            break;
          }
        }
      }
      if needs_outer {
        continue;
      }
      let Ok(id_u32) = u32::try_from(idx) else {
        continue;
      };
      pending_li.push(PendingSqlSrf {
        plan_id: PlanId(id_u32),
        routine: routine.clone(),
        eval_arg_li,
      });
    }
  }

  if pending_li.is_empty() {
    return Ok(HashMap::default());
  }
  if depth >= SQL_SRF_DEPTH {
    return Err(pg_error(
      "54001",
      "LANGUAGE sql recursion exceeds the maximum depth",
    ));
  }
  if ctx.catalog.is_none() {
    return Ok(HashMap::default());
  }
  let mut out_map = SqlSrfMap::with_capacity(pending_li.len());
  for PendingSqlSrf {
    plan_id,
    routine,
    eval_arg_li,
  } in pending_li
  {
    let row_li = if routine.strict && eval_arg_li.iter().any(OwnedDatum::is_null) {
      Vec::new()
    } else {
      // A definer body must execute under its recorded owner, so each such
      // routine gets its own host instead of reusing the caller identity.
      let mut req = HostReq::<B>::from_bridge(ctx)
        .ok_or_else(|| internal("SQL routine execution requires a catalog snapshot"))?;
      // The body may evaluate another table-reading SQL SRF, so the next host
      // must observe this nesting level across every await point.
      req.guc.insert(
        SQL_SRF_DEPTH_GUC.to_owned(),
        depth.saturating_add(1).to_string(),
      );
      if routine.security_definer {
        let (auth, bypass) = definer_identity(
          &ctx.engine_rc,
          ctx.auth,
          &routine.sig_key().sig_text(),
          ctx.stmt_now_micro,
          ctx.budget,
        )
        .await?;
        req.auth = auth;
        req.bypass_rls = bypass;
      }
      let mut host = EmbedRoutineHost::<B>::new(req);
      exec_sql_srf_body(&mut host, &ctx.sequence, &routine.exec_body, &eval_arg_li).await?
    };
    out_map.insert(
      plan_id,
      SqlSrfOutcome {
        ret_ty: routine.ret_ty,
        out_col_ty_li: routine.out_col_li.iter().map(|(_, ty)| *ty).collect(),
        row_li,
      },
    );
  }
  Ok(out_map)
}

async fn exec_sql_srf_body<B: KvStore + Clone + 'static>(
  host: &mut EmbedRoutineHost<B>,
  sequence: &Rc<RefCell<SequenceState>>,
  exec_body: &str,
  eval_arg_li: &[OwnedDatum],
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  let _eval_guard = SequenceEvalGuard::new(Rc::clone(sequence));
  let mut last_row_li = Vec::new();
  for stmt in util::split_sql_stmt_li(exec_body) {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    loop {
      match Box::pin(host.execute_sql(trimmed, eval_arg_li)).await {
        Ok(outcome) => {
          last_row_li = outcome.row_li;
          break;
        }
        Err(PlError::SequenceRefill) => {
          host
            .refill_sequence_pending()
            .await
            .map_err(|err| Box::new(Tier2Error::from_pl(err).to_diag()))?;
        }
        Err(err) => return Err(Box::new(Tier2Error::from_pl(err).to_diag())),
      }
    }
  }
  Ok(last_row_li)
}
