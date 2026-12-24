//! Shared synchronous plan evaluation for SPI and `LANGUAGE sql` routines.
//!
//! Both hosts evaluate the same pure-expression plan nodes inside one
//! synchronous callback, so the bounded loops and diagnostics live here once
//! instead of drifting between the SPI cache and the SQL routine evaluator.

use anydb_base::OwnedDatum;
use anydb_exec::{
  Error as ExecError, EvalEnv, SlotValue, SyncCheckpoint, SysViewHostSpi, eval_expr_env,
  predicate_holds_env,
};
use anydb_expr::ExprId;
use anydb_plan::{PlanRef, ProjectItem};
use anydb_plugin_core::plugin_err;
use anydb_spi_plugin::{PluginErr, PluginResult};

use super::util::tick;

/// Shared inputs for one synchronous plan evaluation.
pub(super) struct PlanEval<'a, P: SysViewHostSpi> {
  pub(super) slot: &'a SlotValue,
  pub(super) env: EvalEnv<'a, P>,
  pub(super) checkpoint: &'a SyncCheckpoint,
}

/// Maps one executor failure while preserving its SQLSTATE diagnostic.
pub(super) fn exec_plugin_err(err: ExecError) -> PluginErr {
  plugin_err(err.sqlstate(), err.to_string())
}

/// Evaluates every row of a `VALUES` node.
pub(super) fn values_rows<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  expr_li: &[ExprId],
  width: usize,
  eval: &PlanEval<'_, P>,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  let mut out = Vec::new();
  let mut step = 0usize;
  for chunk in expr_li.chunks(width) {
    tick(eval.checkpoint, step)?;
    step = step.saturating_add(1);
    let mut row = Vec::with_capacity(chunk.len());
    for &expr in chunk {
      tick(eval.checkpoint, step)?;
      step = step.saturating_add(1);
      row.push(eval_expr_env(plan, expr, &[], eval.slot, eval.env).map_err(exec_plugin_err)?);
    }
    out.push(row);
  }
  Ok(out)
}

/// Filters rows with the plan predicate under the shared boolean semantics.
pub(super) fn filter_rows<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  row_li: Vec<Vec<OwnedDatum>>,
  pred: ExprId,
  eval: &PlanEval<'_, P>,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  let mut out = Vec::with_capacity(row_li.len());
  let mut step = 0usize;
  for row in row_li {
    tick(eval.checkpoint, step)?;
    step = step.saturating_add(1);
    if predicate_holds_env(plan, pred, &row, eval.slot, eval.env).map_err(exec_plugin_err)? {
      out.push(row);
    }
  }
  Ok(out)
}

/// Evaluates every item of a `Project` node, optionally publishing aggregate lanes.
pub(super) fn project_rows<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  row_li: Vec<Vec<OwnedDatum>>,
  item_li: &[ProjectItem],
  agg_lane: Option<&[u32]>,
  eval: &PlanEval<'_, P>,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  let mut out = Vec::with_capacity(row_li.len());
  let mut step = 0usize;
  for row in row_li {
    tick(eval.checkpoint, step)?;
    step = step.saturating_add(1);
    let row_slot_opt = agg_lane.map(|ref_li| {
      let agg_base = row.len().saturating_sub(ref_li.len());
      let mut row_slot = eval.slot.clone();
      for (offset, &agg_idx) in ref_li.iter().enumerate() {
        let idx = agg_idx as usize;
        if row_slot.agg_li.len() <= idx {
          row_slot.agg_li.resize(idx + 1, OwnedDatum::Null);
        }
        row_slot.agg_li[idx] = match row.get(agg_base.saturating_add(offset)) {
          Some(value) => value.clone(),
          None => OwnedDatum::Null,
        };
      }
      row_slot
    });
    let eval_slot = match row_slot_opt.as_ref() {
      Some(row_slot) => row_slot,
      None => eval.slot,
    };
    let mut projected = Vec::with_capacity(item_li.len());
    for item in item_li {
      tick(eval.checkpoint, step)?;
      step = step.saturating_add(1);
      projected
        .push(eval_expr_env(plan, item.expr, &row, eval_slot, eval.env).map_err(exec_plugin_err)?);
    }
    out.push(projected);
  }
  Ok(out)
}

/// Reads one `LIMIT` or `OFFSET` expression into a non-negative row count.
pub(super) fn limit_of<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  expr: Option<ExprId>,
  eval: &PlanEval<'_, P>,
) -> PluginResult<Option<usize>> {
  let Some(expr) = expr else {
    return Ok(None);
  };
  match eval_expr_env(plan, expr, &[], eval.slot, eval.env).map_err(exec_plugin_err)? {
    OwnedDatum::Int4(value) => Ok(Some(limit_count(i64::from(value))?)),
    OwnedDatum::Int8(value) => Ok(Some(limit_count(value)?)),
    _ => Ok(None),
  }
}

/// Converts a signed `LIMIT` or `OFFSET` value into a non-negative row count.
fn limit_count(value: i64) -> PluginResult<usize> {
  match usize::try_from(value.max(0)) {
    Ok(count) => Ok(count),
    Err(err) => Err(plugin_err(
      "22003",
      format!("LIMIT value is out of range: {err}"),
    )),
  }
}

/// Applies offset and limit with a bounded tick per visited input row.
pub(super) fn limit_rows<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  row_li: Vec<Vec<OwnedDatum>>,
  limit: Option<ExprId>,
  offset: Option<ExprId>,
  eval: &PlanEval<'_, P>,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  let off = limit_of(plan, offset, eval)?;
  let lim = limit_of(plan, limit, eval)?;
  let mut out = Vec::new();
  let mut step = 0usize;
  for (row_idx, row) in row_li.into_iter().enumerate() {
    tick(eval.checkpoint, step)?;
    step = step.saturating_add(1);
    if off.is_some_and(|off| row_idx < off) {
      continue;
    }
    if lim.is_some_and(|lim| out.len() >= lim) {
      break;
    }
    out.push(row);
  }
  Ok(out)
}

/// Counts all rows (`expr == None`) or non-null expression results.
pub(super) fn count_non_null<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  row_li: &[Vec<OwnedDatum>],
  expr: Option<ExprId>,
  eval: &PlanEval<'_, P>,
) -> PluginResult<i64> {
  let Some(expr) = expr else {
    return count_i64(row_li.len());
  };
  let mut cnt = 0usize;
  let mut step = 0usize;
  for row in row_li {
    tick(eval.checkpoint, step)?;
    step = step.saturating_add(1);
    let value = eval_expr_env(plan, expr, row, eval.slot, eval.env).map_err(exec_plugin_err)?;
    if !value.is_null() {
      cnt = cnt.saturating_add(1);
    }
  }
  count_i64(cnt)
}

/// Converts a row count into `bigint`, rejecting overflow explicitly.
fn count_i64(count: usize) -> PluginResult<i64> {
  match i64::try_from(count) {
    Ok(value) => Ok(value),
    Err(err) => Err(plugin_err(
      "22003",
      format!("row count exceeds bigint: {err}"),
    )),
  }
}
