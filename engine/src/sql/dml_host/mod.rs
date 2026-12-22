//! Embedded DML front end over the shared `anydb_exec` data-modifying
//! operators.
//!
//! The execution loops, conflict probes and `RETURNING` projection live in
//! `sql/exec`; this module only adapts the embedded engine's catalog,
//! transaction, trigger, partition, GIN and identity services through
//! [`EmbedDmlHost`]. `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `COPY` all route
//! through the shared operators instead of a second hand-written executor.

use core::{cell::RefCell, cmp::Ordering, fmt::Display, ops::Range, str::FromStr};
use std::rc::Rc;

use anydb_base::{
  ColId, LockStrength, LockWait, OwnedDatum, PgDiag, SqlArray, SqlArrayBuilder, SqlDecimal,
  SqlType, TableId, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, EnumTypeMeta, GeneratedKind, IndexKind, SchemaFence, TableMeta,
};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  CteStateMap, DataRow, DmlCorrelatedSubquery, DmlEvent, Error as AnyDbExecError, EvalEnv,
  EvalScratch, IndexHandle, SlotValue, cmp_datum, dialect_policy, dml_correlated_subquery_li,
  eval_expr_with_env, expr_subquery_li, plan_uses_outer,
};
use anydb_expr::{Error as AnyDbExprError, ExprId, ExprNode, FuncId};
use anydb_index::{Handle, IndexEntry, IndexKeyBuf, IndexSpec, encode_key_col_into};
use anydb_kv_spi::KvStore;
use anydb_partition::PartValue;
use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_CHECK_VIOLATION,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_NOT_NULL_VIOLATION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
  SQLSTATE_STRING_DATA_LENGTH_MISMATCH, SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, PgResult, datum_matches, decode_pg_array_text, pg_error,
};
use anydb_pg_sysview::SequenceState;
use anydb_plan::{
  ConflictAction, CopyNode, DeleteNode, ForeignKey, InsertNode, MergeNode, PlanId, PlanIr,
  PlanNode, PlanRef, ReturningOldNew, SubqueryKind, SystemColumn, UpdateNode,
};
use anydb_sql_dialect::PgDialect;
use anydb_store::{SqlTxn, TableStore};
use anydb_trigger::{Action, AfterQueue, Event, ReplRole, RowImage, Timing, TransitionCapture};
use ihash::{HashSet, HashSetExt};
use ordkey::prefix_end;
use zmij::Buffer as ZmijBuffer;

use super::{
  exec_bridge::{
    BridgeCtx, PgQueryHost, assignment_li, build_dml_correlated, col_ref_li, compile_dml_input,
    encode_pk_handle, exec_diag, execute_query_plan_with_cte, expr_ref_li, extract_dml_pk_range_li,
    extract_pk_point_handle_li, handle_col, internal, pk_col_li, prepare_exec_host,
    select_dml_secondary_index, target_pk_col_li,
  },
  pinned,
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, EngineCtx},
  pl_host::EmbedRoutineHost,
  sql::diag::store_error_diag,
  tier2::{
    AfterPhaseReq, AfterQueryFrame, AfterTriggerState, BeforeRowReq, HioSpill, StmtTriggerReq,
    Tier2Error, Tier2State, datum_to_part_value, recompute_generated_with_host,
  },
};

mod cascade;
pub(in crate::sql) mod constraint;
mod copy_io;
mod default;
mod encode;
mod fk_cache;
mod hnsw;
mod host;
mod image;
mod mutate;
mod partition;
mod repl_trigger;
mod run;
pub(crate) mod scan;
mod util_bridge;
mod view_dml;

/// Smallest effective per-operator memory budget, matching PostgreSQL's
/// 64 kB `work_mem` floor.
///
/// The configured value still drives transition-capture spilling, so a tiny
/// configured budget narrows only capture segments instead of making every
/// operator fail on its first chunk.
pub(crate) const MIN_WORK_MEM: usize = 64 * 1024;

/// Converts a non-storage failure into an internal diagnostic.
///
/// Index, auto-id and sequence errors carry no SQLSTATE of their own; storage
/// errors keep theirs through [`store_error_diag`].
fn error_diag(err: impl Display) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())
}

pub(crate) use constraint::validate_fast_update_row;
use copy_io::run_copy;
pub(crate) use copy_io::run_copy_from;
pub(crate) use default::{nextval_name_li, prefetch_default_nextval_li};
#[doc(hidden)]
pub use encode::is_persistable_type;
pub(crate) use encode::{
  coerce_for_column, col_pos_map, col_value, remap_row_if_needed, require_persistable_column_type,
  same_col_set,
};
pub(crate) use fk_cache::FkRefCache;
#[doc(hidden)]
pub use hnsw::HnswBufferForTest;
pub(crate) use hnsw::{
  HnswBuffer, HnswRowStage, HnswUsageCtx, clear_hnsw_intent_li, flush_hnsw, replay_hnsw_intent_li,
};
pub(crate) use repl_trigger::ReplTriggerRunner;
pub(crate) use run::{
  CopyInPayload, CopyOutPayload, CopyOutPlan, pl_diag_err, run_dml, run_dml_cte,
};
use run::{
  DmlExecCtx, DmlOut, bound_expr, bound_pred, exec_context, input_type_li, pull_exec,
  reserve_row_id_li, returning_out_ty, returning_spec, tier2_diag, values_exec,
};
pub(in crate::sql) use view_dml::ViewDmlReq;

/// Scans every expression of a DML clause and materializes its uncorrelated
/// subqueries into one statement slot.
///
/// References listed in `skip_li` read the freshly locked target row, so they
/// are excluded here and rebuilt per row by the DML executor.
async fn subquery_slot<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  expr_li: &[ExprId],
  skip_li: &[PlanId],
) -> PgResult<Vec<OwnedDatum>> {
  let mut out: Vec<OwnedDatum> = Vec::new();
  for &expr in expr_li {
    for reference in expr_subquery_li(ctx.plan_ref, expr) {
      if skip_li.contains(&reference.plan) || plan_uses_outer(ctx.plan_ref, reference.plan) {
        continue;
      }
      let row_li = execute_query_plan_with_cte(
        ctx.bridge,
        ctx.plan,
        ctx.param_li.to_vec(),
        Some(reference.plan),
        None,
        Some(ctx.cte_state),
      )
      .await?;
      let value = match reference.kind {
        SubqueryKind::Scalar => {
          if row_li.len() > 1 {
            return Err(pg_error(
              SQLSTATE_CARDINALITY_VIOLATION,
              "more than one row returned by a subquery used as an expression",
            ));
          }
          row_li
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(OwnedDatum::Null)
        }
        SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
        SubqueryKind::Array => {
          let item_li: Vec<OwnedDatum> = row_li
            .iter()
            .map(|row| row.first().cloned().unwrap_or(OwnedDatum::Null))
            .collect();
          OwnedDatum::Array(
            SqlArray::from_owned_slice(reference.elem_ty, &item_li)
              .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cannot build subquery array"))?,
          )
        }
        SubqueryKind::In => {
          // An uncorrelated `IN` left operand is evaluated once against the
          // statement slot, then matched against the materialized rows.
          let left_expr_li = expr_ref_li(ctx.plan_ref, reference.left_li.clone())?;
          match left_expr_li.first() {
            Some(left_expr) => {
              let mut scratch = EvalScratch::new(ctx.plan_ref);
              let env = EvalEnv {
                host: ctx.sys_host.as_deref(),
                policy: dialect_policy::<PgDialect>(),
                now_micro: Some(ctx.bridge.stmt_now_micro),
                effect: Some(ctx.bridge.effect.as_ref()),
              };
              let left =
                eval_expr_with_env(ctx.plan_ref, *left_expr, &[], ctx.slot, &mut scratch, env)
                  .map_err(exec_diag)?;
              in_datum(&left, &row_li)
            }
            None => OwnedDatum::Null,
          }
        }
        _ => {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "subquery form in a DML clause",
          ));
        }
      };
      let index = reference.plan.index();
      if out.len() <= index {
        out.resize(index.saturating_add(1), OwnedDatum::Null);
      }
      out[index] = value;
    }
  }
  Ok(out)
}

/// Evaluates `left IN (row_li)` with SQL three-valued logic.
fn in_datum(left: &OwnedDatum, row_li: &[DataRow]) -> OwnedDatum {
  if row_li.is_empty() {
    return OwnedDatum::Bool(false);
  }
  if left.is_null() {
    return OwnedDatum::Null;
  }
  let mut saw_null = false;
  for row in row_li {
    let Some(candidate) = row.first() else {
      continue;
    };
    if candidate.is_null() {
      saw_null = true;
      continue;
    }
    if cmp_datum(left, candidate) == Ordering::Equal {
      return OwnedDatum::Bool(true);
    }
  }
  if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  }
}

/// Builds the evaluation slot shared by every expression of one DML statement.
async fn statement_slot<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  expr_li: &[ExprId],
  skip_li: &[PlanId],
) -> PgResult<SlotValue> {
  let mut out = ctx.slot.clone();
  let subquery_li = subquery_slot(ctx, expr_li, skip_li).await?;
  if !subquery_li.is_empty() {
    out.subquery_li = subquery_li;
  }
  Ok(out)
}

/// Builds the statement slot and the per-row correlated plan set of one DML
/// statement.
///
/// Uncorrelated subqueries are evaluated once into the shared cell; the DML
/// executor re-evaluates the correlated plans after every row lock (EPQ), so
/// `WHERE`, `SET`, `RETURNING`, `WITH CHECK` and `MERGE` clauses all observe
/// the committed row.
async fn dml_statement_slot<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  expr_li: &[ExprId],
) -> PgResult<(SlotValue, Option<DmlCorrelatedSubquery<B>>)> {
  let corr_li = dml_correlated_subquery_li(ctx.plan_ref, ctx.root);
  if corr_li.is_empty() {
    return Ok((statement_slot(ctx, expr_li, &[]).await?, None));
  }
  let corr = build_dml_correlated(
    ctx.bridge,
    ctx.plan,
    ctx.root,
    ctx.param_li,
    ctx.cte_state,
    ctx.sys_host.clone(),
  )
  .await?;
  let skip_li: Vec<PlanId> = corr_li.iter().map(|reference| reference.plan).collect();
  let mut slot = statement_slot(ctx, expr_li, &skip_li).await?;
  if let Some(corr) = &corr {
    let shared = Rc::clone(corr.subquery_shared());
    let mut value_li = shared.borrow_mut();
    if value_li.len() < slot.subquery_li.len() {
      value_li.resize(slot.subquery_li.len(), OwnedDatum::Null);
    }
    for (index, value) in slot.subquery_li.iter().enumerate() {
      if let Some(dst) = value_li.get_mut(index) {
        *dst = value.clone();
      }
    }
    drop(value_li);
    slot.subquery_shared = Some(shared);
  }
  Ok((slot, corr))
}
