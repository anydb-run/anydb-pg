//! Cached primary-key and unique-index point read fast path.
use core::mem::replace;

use anydb_exec::predicate_holds_env;
use anydb_index::decode_unique_value;
use anydb_plan::StmtKind;
use anydb_spi_kv::KvStore;
use anydb_sql_dialect::NoSysView;
use anydb_store::ReadShape;
use anydb_tuple::RowKeyAad;

use super::{prelude::*, *};
use crate::{engine::PRIV_SELECT, sql::diag::store_error_diag};

mod autocommit;
mod plan;

pub(crate) use autocommit::{AutocommitSelectCtx, FastFlatOut, execute_point_select_autocommit};
use plan::{PointProbe, resolve_fast_limit, resolve_point_probe};
pub(crate) use plan::{
  PointSelectFastPlan, expr_needs_effect, has_slot_param, plain_pred, slots_within,
};

/// Projects a decoded row into output order without cloning untouched columns.
///
/// An identity projection moves the row through; distinct slots move each value
/// out of the row; a repeated slot falls back to cloning because the earlier
/// occurrence already consumed its value. A non-column item list is evaluated
/// against the intact row.
fn project_row(
  fast: &PointSelectFastPlan,
  plan: &PlanRef<'_>,
  mut row: DataRow,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
) -> PgResult<DataRow> {
  if let Some(expr_li) = &fast.item_expr_li {
    let mut out = Vec::with_capacity(expr_li.len());
    for &expr in expr_li {
      out.push(eval_expr_env(plan, expr, &row, slot, env).map_err(exec_diag)?);
    }
    return Ok(out);
  }
  if fast.is_identity_project {
    return Ok(row);
  }
  let distinct = if row.len() <= 64 {
    let mut bits = 0_u64;
    fast.project_slot_li.iter().all(|&i| {
      let ok = i < row.len() && (bits & (1_u64 << i)) == 0;
      bits |= 1_u64 << (i & 63);
      ok
    })
  } else {
    let mut seen = vec![false; row.len()];
    fast
      .project_slot_li
      .iter()
      .all(|&i| seen.get_mut(i).is_some_and(|f| !replace(f, true)))
  };
  let mut out = Vec::with_capacity(fast.project_slot_li.len());
  for &i in &fast.project_slot_li {
    out.push(if distinct {
      row
        .get_mut(i)
        .map_or(OwnedDatum::Null, |c| replace(c, OwnedDatum::Null))
    } else {
      row.get(i).cloned().unwrap_or(OwnedDatum::Null)
    });
  }
  Ok(out)
}

/// Filter verdict of one decoded row.
enum RowVerdict {
  Keep(DataRow),
  Drop,
  Fallback,
}

fn filter_project_one(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row: DataRow,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
  fallback_on_miss: bool,
) -> PgResult<RowVerdict> {
  for pred in &fast.pred_li {
    if !predicate_holds_env(plan_ref, *pred, &row, slot, env).map_err(exec_diag)? {
      return Ok(if fallback_on_miss {
        RowVerdict::Fallback
      } else {
        RowVerdict::Drop
      });
    }
  }
  Ok(RowVerdict::Keep(project_row(
    fast, plan_ref, row, slot, env,
  )?))
}

fn filter_and_project_rows(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row_li: Vec<Option<DataRow>>,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
) -> PgResult<Option<Vec<DataRow>>> {
  let mut out_li = Vec::with_capacity(row_li.len());
  for row in row_li.into_iter().flatten() {
    if let RowVerdict::Keep(row) = filter_project_one(fast, plan_ref, row, slot, env, false)? {
      out_li.push(row);
    }
  }
  Ok(Some(out_li))
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to a primary-key or unique-index point set.
pub(crate) async fn execute_point_select_fast<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  super::analyze::check_one_table_priv_in(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else {
    return Ok(None);
  };
  let plan_ref = PlanIr::as_ref(plan);
  let param_vec = if fast.has_param && !param_li.is_empty() {
    param_li.to_vec()
  } else {
    Vec::new()
  };
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = SlotValue {
    param_li: param_vec,
    effect,
    ..SlotValue::default()
  };
  let Some(probe) = resolve_point_probe(&plan_ref, fast, &slot, ctx.stmt_now_micro) else {
    return Ok(None);
  };
  let meta = fast.store.meta();
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: fast.needs_effect.then_some(ctx.effect.as_ref()),
  };
  let row_li = match probe {
    PointProbe::Pk(handle_li) => {
      if handle_li.is_empty() {
        return Ok(Some(Vec::new()));
      }
      let mut txn = ctx.txn.lock().await;
      let keyspace_id = txn.keyspace_id();
      txn
        .track_read(ReadShape::Point, meta.phys_table_id)
        .await
        .map_err(store_error_diag)?;
      if let Some((strength, policy)) = fast.lock {
        let key_li: Vec<Vec<u8>> = handle_li
          .iter()
          .map(|handle| fast.store.row_key(handle))
          .collect();
        let raw_li = if let [key] = key_li.as_slice() {
          vec![
            txn
              .get_for_update_row(key, strength, policy)
              .await
              .map_err(store_error_diag)?,
          ]
        } else {
          txn
            .batch_get_for_update(&key_li, strength, policy)
            .await
            .map_err(store_error_diag)?
        };
        let mut out = Vec::with_capacity(raw_li.len());
        for (key, raw) in key_li.iter().zip(raw_li) {
          let Some(raw) = raw else {
            continue;
          };
          let aad = RowKeyAad::new(keyspace_id, key);
          out.push(Some(
            fast
              .store
              .decode_projected(&raw, &fast.projection, aad)
              .map_err(store_error_diag)?,
          ));
        }
        out
      } else {
        fast
          .store
          .batch_get_projected_row_li(&mut txn, &handle_li, &fast.projection)
          .await
          .map_err(store_error_diag)?
      }
    }
    PointProbe::UniqueIndex { key, .. } => {
      let mut txn = ctx.txn.lock().await;
      let keyspace_id = txn.keyspace_id();
      txn
        .track_read(ReadShape::Predicate, meta.phys_table_id)
        .await
        .map_err(store_error_diag)?;
      let Some(idx_val) = txn.get(&key).await.map_err(store_error_diag)? else {
        return Ok(Some(Vec::new()));
      };
      let handle = decode_unique_value(&idx_val, fast.store.handle_layout().handle_kind())
        .map_err(|err| store_error_diag(err.into()))?;
      let row_key = fast.store.row_key(&handle);
      let raw = if let Some((strength, policy)) = fast.lock {
        txn
          .get_for_update_row(&row_key, strength, policy)
          .await
          .map_err(store_error_diag)?
      } else {
        txn.get(&row_key).await.map_err(store_error_diag)?
      };
      drop(txn);
      let Some(raw) = raw else {
        return Ok(Some(Vec::new()));
      };
      let aad = RowKeyAad::new(keyspace_id, &row_key);
      let row = fast
        .store
        .decode_projected(&raw, &fast.projection, aad)
        .map_err(store_error_diag)?;
      // A concurrent update may have moved the unique key onto another row.
      let mut out_li =
        match filter_project_one(fast, &plan_ref, row, &slot, env, fast.lock.is_some())? {
          RowVerdict::Keep(row) => vec![row],
          RowVerdict::Drop => Vec::new(),
          RowVerdict::Fallback => return Ok(None),
        };
      if let Some(limit) = resolved_limit {
        out_li.truncate(limit);
      }
      return Ok(Some(out_li));
    }
  };
  let mut out = filter_and_project_rows(fast, &plan_ref, row_li, &slot, env)?;
  if let (Some(rows), Some(limit)) = (out.as_mut(), resolved_limit) {
    rows.truncate(limit);
  }
  Ok(out)
}

fn lock_label(strength: StoreLockStrength) -> &'static str {
  match strength {
    StoreLockStrength::Update => " (FOR UPDATE)",
    StoreLockStrength::NoKeyUpdate => " (FOR NO KEY UPDATE)",
    StoreLockStrength::Share => " (FOR SHARE)",
    StoreLockStrength::KeyShare => " (FOR KEY SHARE)",
  }
}

type ExplainOptPair = (Box<str>, Box<str>);

impl PointSelectFastPlan {
  /// Annotates plain-text `EXPLAIN` output with `PointGet` / `BatchPointGet`
  /// when the reachable plan qualifies for the point-access fast path.
  pub(crate) fn annotate_explain<B: KvStore + Clone + 'static>(
    ctx: &BridgeCtx<'_, B>,
    plan: &PlanIr,
    option_li: &[ExplainOptPair],
    inner_root: PlanId,
    param_li: &[OwnedDatum],
    rendered: String,
  ) -> String {
    annotate_explain_point_access(ctx, plan, option_li, inner_root, param_li, rendered)
  }
}

fn annotate_explain_point_access<B: KvStore + Clone + 'static>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  option_li: &[ExplainOptPair],
  inner_root: PlanId,
  param_li: &[OwnedDatum],
  rendered: String,
) -> String {
  let is_text = !option_li.iter().any(|(name, value)| {
    name.eq_ignore_ascii_case("format") && !value.eq_ignore_ascii_case("text")
  });
  let Some(catalog) = ctx.catalog.as_deref() else {
    return rendered;
  };
  if !is_text {
    return rendered;
  }
  let mut inner_plan = plan.clone().with_root(inner_root);
  inner_plan.stmt_kind = StmtKind::Select;
  let inner_rc = Rc::new(inner_plan);
  let Some(fast) = PointSelectFastPlan::build(&inner_rc, catalog, ctx.engine) else {
    return rendered;
  };
  let plan_ref = PlanIr::as_ref(&inner_rc);
  let param_vec = if fast.has_param && !param_li.is_empty() {
    param_li.to_vec()
  } else {
    Vec::new()
  };
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = SlotValue {
    param_li: param_vec,
    effect,
    ..SlotValue::default()
  };
  let Some(probe) = resolve_point_probe(&plan_ref, &fast, &slot, ctx.stmt_now_micro) else {
    return rendered;
  };
  let table = fast.store.meta().name.as_str();
  let suffix = fast.lock.map_or("", |(strength, _)| lock_label(strength));
  let replacement = match probe {
    PointProbe::Pk(handle_li) if handle_li.len() > 1 => {
      format!(
        "BatchPointGet on {table} (keys={}){suffix}",
        handle_li.len()
      )
    }
    PointProbe::Pk(_) => format!("PointGet on {table}{suffix}"),
    PointProbe::UniqueIndex { index_name, .. } => {
      format!("PointGet on {table} using {index_name}{suffix}")
    }
  };
  let seq_target = format!("Seq Scan on {table}");
  let idx_prefix = format!("Index Scan on {table} using ");
  let mut replaced = false;
  let out_li: Vec<String> = rendered
    .lines()
    .map(|line| {
      if !replaced && let Some(pos) = line.find(&seq_target) {
        replaced = true;
        return format!(
          "{}{replacement}{}",
          &line[..pos],
          &line[pos + seq_target.len()..]
        );
      }
      if !replaced && let Some(pos) = line.find(&idx_prefix) {
        replaced = true;
        return format!("{}{replacement}", &line[..pos]);
      }
      line.to_owned()
    })
    .collect();
  out_li.join("\n")
}
