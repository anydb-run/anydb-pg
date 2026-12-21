//! Autocommit unlocked point-select fast path with direct flat encoding.

use core::mem::take;

use anydb_base::{Datum, KeyspaceId, SqlType, apply_numeric_scale, cold_pin as pinned};
use anydb_exec::predicate_holds_env;
use anydb_index::decode_unique_value;
use anydb_kv::{GetReq, KeyspaceCodec, KvClient, KvError, TiKvClient};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{FormatCode, TimeZoneSpec, pg_error};
use anydb_sql_dialect::NoSysView;
use anydb_store::{DecodedCell, RowKeyAad, decode_v2_col_borrowed, default_value};
use anydb_tuple::{Error as TupleError, RowCell, RowV2};

use super::{
  PointProbe, PointSelectFastPlan, is_point_unique_key_type, resolve_fast_limit,
  resolve_point_probe,
};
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
  from_pk: bool,
}

/// Reusable output buffers for direct flat encoding of autocommit point reads.
pub(crate) struct FastFlatOut<'a> {
  pub buf: &'a mut Vec<u8>,
  pub span_li: &'a mut Vec<(u32, u32)>,
  pub col_ty_li: &'a [SqlType],
  pub col_fmt_li: &'a [FormatCode],
  pub time_zone: Option<&'a TimeZoneSpec>,
}

/// Precomputed column mapping for streaming a `RowV2` frame straight into `FastFlatOut`.
pub(super) struct DirectFlatPlan {
  sorted_col_id_li: Vec<i64>,
  out_slot_li: Vec<(usize, usize)>,
}

impl DirectFlatPlan {
  pub(super) fn build(
    meta: &TableMeta,
    projection: &[ColId],
    project_slot_li: &[usize],
  ) -> Option<Self> {
    if project_slot_li.is_empty() {
      return None;
    }
    let mut raw_out_li: Vec<(i64, usize)> = Vec::with_capacity(project_slot_li.len());
    let mut sorted_col_id_li: Vec<i64> = Vec::with_capacity(project_slot_li.len());
    for &proj_slot in project_slot_li {
      let col_id = *projection.get(proj_slot)?;
      let meta_idx = meta
        .column_li
        .binary_search_by_key(&col_id.get(), |col| col.col_id.get())
        .ok()?;
      let id = i64::from(col_id.get());
      raw_out_li.push((id, meta_idx));
      sorted_col_id_li.push(id);
    }
    sorted_col_id_li.sort_unstable();
    sorted_col_id_li.dedup();
    let mut out_slot_li: Vec<(usize, usize)> = Vec::with_capacity(raw_out_li.len());
    for (id, meta_idx) in raw_out_li {
      let cell_idx = sorted_col_id_li.binary_search(&id).ok()?;
      out_slot_li.push((cell_idx, meta_idx));
    }
    Some(Self {
      sorted_col_id_li,
      out_slot_li,
    })
  }
}

/// Whether `pred_li` consists solely of one equality predicate per PK column
/// on bit-exact point-key types, so a successful PK lookup already proves it.
pub(super) fn is_pred_covered_by_pk(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  meta: &TableMeta,
  projection: &[ColId],
) -> bool {
  let Some(pk_li) = pk_col_li(meta) else {
    return false;
  };
  if pk_li.is_empty()
    || pk_li.len() > 64
    || !pk_li.iter().all(|cid| {
      meta
        .column(*cid)
        .is_some_and(|col| !col.dropped && is_point_unique_key_type(col.pg_type))
    })
  {
    return false;
  }
  let conjunct_li = collect_conjunct_li(&plan.expr, pred_li);
  if conjunct_li.len() != pk_li.len() {
    return false;
  }
  let mut matched = 0_u64;
  for expr in conjunct_li {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr)
    else {
      return false;
    };
    let (cid, val_expr) =
      if let Some(cid) = unwrap_same_family_col(plan, *left, meta, Some(projection)) {
        (cid, *right)
      } else if let Some(cid) = unwrap_same_family_col(plan, *right, meta, Some(projection)) {
        (cid, *left)
      } else {
        return false;
      };
    if !expr_is_const(plan, val_expr) {
      return false;
    }
    let Some(pos) = pk_li.iter().position(|&pk_cid| pk_cid == cid) else {
      return false;
    };
    let bit = 1_u64 << pos;
    if matched & bit != 0 {
      return false;
    }
    matched |= bit;
  }
  matched.count_ones() as usize == pk_li.len()
}

fn push_span(span_li: &mut Vec<(u32, u32)>, start: usize, len: usize) -> PgResult<()> {
  let start = u32::try_from(start)
    .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
  let len =
    u32::try_from(len).map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
  span_li.push((start, len));
  Ok(())
}

fn encode_flat_borrowed(
  out: &mut FastFlatOut<'_>,
  val: Datum<'_>,
  col_idx: usize,
) -> PgResult<()> {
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
  encode_row_cell_into(out.buf, val, ty, fmt, out.time_zone)?;
  let len = out.buf.len() - start;
  push_span(out.span_li, start, len)
}

fn encode_flat_datum(out: &mut FastFlatOut<'_>, val: &OwnedDatum, col_idx: usize) -> PgResult<()> {
  encode_flat_borrowed(out, val.as_datum(), col_idx)
}

/// Streams a single authenticated Row v2 frame directly into `FastFlatOut`
/// without allocating `Vec<OwnedDatum>` or per-column `LocalHipStr` values.
fn encode_row_v2_direct_into_flat(
  fast: &PointSelectFastPlan,
  direct: &DirectFlatPlan,
  key: &[u8],
  raw: &[u8],
  keyspace_id: KeyspaceId,
  out: &mut FastFlatOut<'_>,
) -> PgResult<usize> {
  const STACK_CELL_CAP: usize = 32;
  let parsed = RowV2::parse(raw, RowKeyAad::new(keyspace_id, key))
    .map_err(|err| store_error_diag(err.into()))?;
  let need = direct.sorted_col_id_li.len();
  let mut stack = [RowCell::Absent; STACK_CELL_CAP];
  let mut heap: Vec<RowCell<'_>> = Vec::new();
  let cell_li: &mut [RowCell<'_>] = if need <= STACK_CELL_CAP {
    &mut stack[..need]
  } else {
    heap.resize(need, RowCell::Absent);
    &mut heap[..need]
  };
  let mut pos = 0_usize;
  parsed
    .visit_col_li::<TupleError, _>(&direct.sorted_col_id_li, |_, cell| {
      if let Some(slot) = cell_li.get_mut(pos) {
        *slot = cell;
      }
      pos += 1;
      Ok(())
    })
    .map_err(|err| store_error_diag(err.into()))?;

  let meta = fast.store.meta();
  out.span_li.reserve(direct.out_slot_li.len());
  for (out_idx, &(cell_idx, meta_idx)) in direct.out_slot_li.iter().enumerate() {
    let cell = cell_li.get(cell_idx).copied().unwrap_or(RowCell::Absent);
    match cell {
      RowCell::Null => out.span_li.push((FLAT_NULL_START, 0)),
      RowCell::Absent => {
        let col_meta = meta
          .column_li
          .get(meta_idx)
          .ok_or_else(|| internal("projected column metadata missing"))?;
        let owned = apply_numeric_scale(
          default_value(col_meta).map_err(store_error_diag)?,
          col_meta.numeric_scale(),
        );
        encode_flat_datum(out, &owned, out_idx)?;
      }
      RowCell::Value(raw_val) => {
        let col_meta = meta
          .column_li
          .get(meta_idx)
          .ok_or_else(|| internal("projected column metadata missing"))?;
        let out_ty = out
          .col_ty_li
          .get(out_idx)
          .copied()
          .unwrap_or(SqlType::Unknown);
        match decode_v2_col_borrowed(raw_val, col_meta).map_err(store_error_diag)? {
          DecodedCell::Borrowed(Datum::Text(text))
            if matches!(
              out_ty,
              SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Name | SqlType::Unknown
            ) =>
          {
            let start = out.buf.len();
            out.buf.extend_from_slice(text.as_bytes());
            push_span(out.span_li, start, text.len())?;
          }
          DecodedCell::Borrowed(datum) => encode_flat_borrowed(out, datum, out_idx)?,
          DecodedCell::Owned(owned) => encode_flat_datum(out, &owned, out_idx)?,
        }
      }
    }
  }
  Ok(1)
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
  if ctx.from_pk
    && fast.pred_covered_by_pk
    && let Some(direct) = &fast.direct_flat
    && direct.out_slot_li.len() == out.col_ty_li.len()
  {
    return encode_row_v2_direct_into_flat(fast, direct, key, raw, ctx.keyspace_id, out);
  }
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
  if !ctx.from_pk || !fast.pred_covered_by_pk {
    for pred in &fast.pred_li {
      if !predicate_holds_env(plan_ref, *pred, &row, ctx.slot, env).map_err(exec_diag)? {
        return Ok(0);
      }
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
    from_pk: false,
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
          from_pk: true,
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
