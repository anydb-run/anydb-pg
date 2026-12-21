//! Autocommit unlocked point-select fast path with direct flat encoding.

use core::mem::take;

use anydb_base::{KeyspaceId, SqlType, cold_pin as pinned};
use anydb_exec::predicate_holds_env;
use anydb_index::decode_unique_value;
use anydb_kv::{GetReq, KeyspaceCodec, KvClient, KvError, TiKvClient};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{FormatCode, TimeZoneSpec, pg_error};
use anydb_sql_dialect::NoSysView;
use anydb_store::RowKeyAad;

use super::{PointProbe, PointSelectFastPlan, resolve_fast_limit, resolve_point_probe};
use crate::sql::{
  FLAT_NULL_START,
  diag::store_error_diag,
  exec_bridge::{prelude::*, *},
  prelude::encode_row_cell_into,
};

struct OneRowCtx<'a> {
  keyspace_id: KeyspaceId,
  slot: &'a SlotValue,
  now_micro: i64,
  effect: Option<&'a RefCell<EvalEffect>>,
}

/// Reusable output buffers for direct flat encoding of autocommit point reads.
pub(crate) struct FastFlatOut<'a> {
  pub buf: &'a mut Vec<u8>,
  pub span_li: &'a mut Vec<(u32, u32)>,
  pub col_ty_li: &'a [SqlType],
  pub col_fmt_li: &'a [FormatCode],
  pub time_zone: Option<&'a TimeZoneSpec>,
}

fn encode_flat_datum(out: &mut FastFlatOut<'_>, val: &OwnedDatum, col_idx: usize) -> PgResult<()> {
  if val.is_null() {
    out.span_li.push((FLAT_NULL_START, 0));
    return Ok(());
  }
  let ty = out
    .col_ty_li
    .get(col_idx)
    .copied()
    .unwrap_or(SqlType::Unknown);
  let fmt = out
    .col_fmt_li
    .get(col_idx)
    .copied()
    .unwrap_or(FormatCode::Text);
  let start = out.buf.len();
  encode_row_cell_into(out.buf, val.as_datum(), ty, fmt, out.time_zone)?;
  let len = out.buf.len() - start;
  let start = u32::try_from(start)
    .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
  let len =
    u32::try_from(len).map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
  out.span_li.push((start, len));
  Ok(())
}

fn encode_projected_into_flat(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row: &[OwnedDatum],
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<()> {
  let col_cnt = out.col_ty_li.len();
  out.span_li.reserve(col_cnt);
  if let Some(expr_li) = &fast.item_expr_li {
    for i in 0..col_cnt {
      let val = match expr_li.get(i) {
        Some(&expr) => eval_expr_env(plan_ref, expr, row, slot, env).map_err(exec_diag)?,
        None => OwnedDatum::Null,
      };
      encode_flat_datum(out, &val, i)?;
    }
  } else if fast.is_identity_project {
    for i in 0..col_cnt {
      encode_flat_datum(out, row.get(i).unwrap_or(&OwnedDatum::Null), i)?;
    }
  } else {
    for i in 0..col_cnt {
      let val = fast
        .project_slot_li
        .get(i)
        .and_then(|&si| row.get(si))
        .unwrap_or(&OwnedDatum::Null);
      encode_flat_datum(out, val, i)?;
    }
  }
  Ok(())
}

fn decode_filter_encode_one(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  key: &[u8],
  raw: &[u8],
  ctx: OneRowCtx<'_>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<usize> {
  let row = fast
    .store
    .decode_projected(raw, &fast.projection, RowKeyAad::new(ctx.keyspace_id, key))
    .map_err(store_error_diag)?;
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.now_micro),
    effect: ctx.effect,
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(plan_ref, *pred, &row, ctx.slot, env).map_err(exec_diag)? {
      return Ok(0);
    }
  }
  encode_projected_into_flat(fast, plan_ref, &row, ctx.slot, env, out)?;
  Ok(1)
}

/// Session facts the autocommit fast path needs before the bridge exists.
pub(crate) struct AutocommitSelectCtx<'a, B: KvClient = TiKvClient> {
  /// Engine owning the storage backend.
  pub engine: &'a EngineCtx<B>,
  /// Effective session `timezone`, used by calendar predicates.
  pub time_zone: &'a str,
}

/// Cold TSO fallback executed only when an autocommit read hits `KeyLocked`.
#[cold]
async fn autocommit_get_one_tso<B: KvClient>(
  backend: &B,
  key: Vec<u8>,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  let ts = backend
    .tso()
    .await
    .map_err(|err| store_error_diag(err.into()))?;
  let raw_li = backend
    .get(GetReq {
      key_li: vec![key],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(KeyspaceCodec::SOURCE_OLTP_HIGH.into()),
    })
    .await
    .map_err(|err| store_error_diag(err.into()))?;
  Ok(raw_li.into_iter().next().flatten())
}

/// Performs a single-key leader read at `u64::MAX`, falling back to a real TSO on `KeyLocked`.
async fn autocommit_get_one<B: KvClient>(
  backend: &B,
  key: &[u8],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  match backend
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts: u64::MAX,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(KeyspaceCodec::SOURCE_OLTP_HIGH.into()),
    })
    .await
  {
    Ok(raw_li) => Ok(raw_li.into_iter().next().flatten()),
    Err(KvError::KeyLocked(_)) => {
      pinned(|| autocommit_get_one_tso(backend, key.to_vec(), budget)).await
    }
    Err(err) => Err(store_error_diag(err.into())),
  }
}

/// Performs a single-region multi-key leader read at `u64::MAX`, falling back
/// to a real TSO on `KeyLocked` or when the keys are not known to share one region.
async fn autocommit_get_many<B: KvClient>(
  backend: &B,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> PgResult<Vec<Option<Vec<u8>>>> {
  let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  if backend.region_cnt(&key_ref_li) == Some(1) {
    match backend
      .get(GetReq {
        key_li: key_li.to_vec(),
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(KeyspaceCodec::SOURCE_OLTP_HIGH.into()),
      })
      .await
    {
      Ok(raw_li) => return Ok(raw_li),
      Err(KvError::KeyLocked(_)) => {}
      Err(err) => return Err(store_error_diag(err.into())),
    }
  }
  let ts = backend
    .tso()
    .await
    .map_err(|err| store_error_diag(err.into()))?;
  backend
    .get(GetReq {
      key_li: key_li.to_vec(),
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(KeyspaceCodec::SOURCE_OLTP_HIGH.into()),
    })
    .await
    .map_err(|err| store_error_diag(err.into()))
}

struct AutocommitManyReq<'a, B: KvClient> {
  backend: &'a B,
  fast: &'a PointSelectFastPlan,
  plan: &'a Rc<PlanIr>,
  slot: &'a SlotValue,
  keyspace_id: KeyspaceId,
  stmt_now_micro: i64,
  effect: Option<&'a RefCell<EvalEffect>>,
  budget: TimeoutBudget,
  limit: Option<usize>,
}

async fn execute_autocommit_many<B: KvClient>(
  req: AutocommitManyReq<'_, B>,
  handle_li: Vec<Handle>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let key_li: Vec<Vec<u8>> = handle_li
    .iter()
    .map(|h| req.fast.store.row_key(h))
    .collect();
  let raw_li = autocommit_get_many(req.backend, &key_li, req.budget).await?;
  let plan_ref = PlanIr::as_ref(req.plan);
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(req.stmt_now_micro),
    effect: req.effect,
  };
  let mut emitted = 0usize;
  for (key, raw) in key_li.iter().zip(raw_li) {
    if req.limit.is_some_and(|lim| emitted >= lim) {
      break;
    }
    let Some(raw) = raw else { continue };
    let aad = RowKeyAad::new(req.keyspace_id, key);
    let row = req
      .fast
      .store
      .decode_projected(&raw, &req.fast.projection, aad)
      .map_err(store_error_diag)?;
    let mut held = true;
    for pred in &req.fast.pred_li {
      if !predicate_holds_env(&plan_ref, *pred, &row, req.slot, env).map_err(exec_diag)? {
        held = false;
        break;
      }
    }
    if held {
      encode_projected_into_flat(req.fast, &plan_ref, &row, req.slot, env, out)?;
      emitted += 1;
    }
  }
  Ok(Some(emitted))
}

async fn execute_autocommit_unique<B: KvClient>(
  req: AutocommitManyReq<'_, B>,
  key: Vec<u8>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let Some(idx_val) = autocommit_get_one(req.backend, &key, req.budget).await? else {
    return Ok(Some(0));
  };
  let handle = decode_unique_value(&idx_val, req.fast.store.handle_layout().handle_kind())
    .map_err(|err| store_error_diag(err.into()))?;
  let row_key = req.fast.store.row_key(&handle);
  let Some(raw) = autocommit_get_one(req.backend, &row_key, req.budget).await? else {
    return Ok(Some(0));
  };
  let one = OneRowCtx {
    keyspace_id: req.keyspace_id,
    slot: req.slot,
    now_micro: req.stmt_now_micro,
    effect: req.effect,
  };
  Ok(Some(decode_filter_encode_one(
    req.fast,
    &PlanIr::as_ref(req.plan),
    &row_key,
    &raw,
    one,
    out,
  )?))
}

/// Executes a cached unlocked point select without opening a transaction,
/// flat-encoding rows straight into `out` to avoid intermediate `Vec<DataRow>`.
pub(crate) async fn execute_point_select_autocommit<B: KvClient>(
  ctx: AutocommitSelectCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &mut Vec<OwnedDatum>,
  timing: (i64, TimeoutBudget),
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let (stmt_now_micro, budget) = timing;
  if fast.lock.is_some() {
    return Ok(None);
  }
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else {
    return Ok(None);
  };
  if resolved_limit == Some(0) {
    return Ok(Some(0));
  }
  let AutocommitSelectCtx { engine, time_zone } = ctx;
  let effect_cell = fast.needs_effect.then(|| {
    let mut effect = EvalEffect::default();
    effect.set_time_zone_name(time_zone);
    Rc::new(RefCell::new(effect))
  });
  let param_vec = if fast.has_param && !param_li.is_empty() {
    take(param_li)
  } else {
    Vec::new()
  };
  let slot = SlotValue {
    param_li: param_vec,
    effect: effect_cell.clone(),
    ..SlotValue::default()
  };
  let probe = resolve_point_probe(&PlanIr::as_ref(plan), fast, &slot, stmt_now_micro);
  let Some(probe) = probe else {
    if fast.has_param && !slot.param_li.is_empty() {
      *param_li = slot.param_li;
    }
    return Ok(None);
  };
  let backend = engine.kv_backend();
  let keyspace_id = backend.keyspace().id();
  match probe {
    PointProbe::Pk(handle_li) => {
      if handle_li.is_empty() {
        return Ok(Some(0));
      }
      if let [handle] = handle_li.as_slice() {
        let key = fast.store.row_key(handle);
        let Some(raw) = autocommit_get_one(&backend, &key, budget).await? else {
          return Ok(Some(0));
        };
        let one = OneRowCtx {
          keyspace_id,
          slot: &slot,
          now_micro: stmt_now_micro,
          effect: effect_cell.as_deref(),
        };
        return Ok(Some(decode_filter_encode_one(
          fast,
          &PlanIr::as_ref(plan),
          &key,
          &raw,
          one,
          out,
        )?));
      }
      let req = AutocommitManyReq {
        backend: &backend,
        fast,
        plan,
        slot: &slot,
        keyspace_id,
        stmt_now_micro,
        effect: effect_cell.as_deref(),
        budget,
        limit: resolved_limit,
      };
      Box::pin(execute_autocommit_many(req, handle_li, out)).await
    }
    PointProbe::UniqueIndex { key, .. } => {
      let req = AutocommitManyReq {
        backend: &backend,
        fast,
        plan,
        slot: &slot,
        keyspace_id,
        stmt_now_micro,
        effect: effect_cell.as_deref(),
        budget,
        limit: resolved_limit,
      };
      Box::pin(execute_autocommit_unique(req, key, out)).await
    }
  }
}
