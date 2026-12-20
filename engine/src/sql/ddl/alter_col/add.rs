//! Online `ADD COLUMN` planning, backfill execution, and pre-publish `NOT NULL` validation.

use anydb_ddl::{BackfillDiag, Error as DdlError};
use anydb_kv::KvClient;
use anydb_pg_plpgsql::Error as PlError;
use anydb_trigger::RowImage;

use super::{
  RewriteCheck, VALIDATE_SCAN_PAGE, flush_alter_table_ext, is_volatile_default, not_null_diag,
  validate_rewrite_rows,
};
use crate::{
  pl_host::EmbedRoutineHost,
  sql::{
    ddl::prelude::*,
    dml_host::{coerce_for_column, nextval_name_li, pl_diag_err},
  },
};

/// Execution strategy chosen for one online `ADD COLUMN`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AddColumnPlan {
  /// Proven constant missing value (or nullable without rewrite): publishes
  /// directly through the descriptor missing-value slot with zero row writes.
  MetadataOnly,
  /// Volatile default expression evaluated on demand per missing row.
  VolatileBackfill,
  /// Stored generated column recomputed per missing row from existing columns.
  GeneratedBackfill,
  /// `NOT NULL` column without a proven non-null missing constant: stops at
  /// `WriteReorg`, validates existing and pre-barrier rows, and rolls back on
  /// `23502`.
  ValidateNotNull,
}

/// Converts a DDL executor error back into a wire diagnostic without losing
/// fields carried by [`DdlError::Backfill`].
fn ddl_err_diag(err: DdlError) -> Box<PgDiag> {
  match err {
    DdlError::Backfill(diag) => Box::new(diag.to_diag()),
    other => pg_error(other.sqlstate(), other.to_string()),
  }
}

/// Wraps a wire diagnostic into the `Send + Sync` backfill error variant.
fn backfill_err(diag: Box<PgDiag>) -> DdlError {
  DdlError::Backfill(Box::new(BackfillDiag::from_diag(&diag)))
}

/// Clears unconsumed sequence allocations queued for `default_sql` without
/// rolling back sequence watermarks.
fn clear_backfill_pending<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: &BridgeCtx<'_, B>,
  default_sql: &str,
) {
  let name_li = nextval_name_li(default_sql);
  if name_li.is_empty() {
    bridge.sequence.borrow_mut().clear_pending();
    return;
  }
  let resolved_li: Vec<(SchemaId, String)> = {
    let dir = engine.catalog.dir.borrow();
    name_li
      .iter()
      .filter_map(|raw| {
        let part_li = anydb_pg_parser::parse_qualified_name(raw).ok()?;
        match part_li.as_slice() {
          [schema_name, seq_name] => dir
            .schema(auth.org_id, auth.db_id, schema_name)
            .and_then(|schema| {
              dir
                .sequence_in(auth.org_id, auth.db_id, schema.schema_id, seq_name)
                .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
            }),
          [seq_name] => dir
            .sequence_in(auth.org_id, auth.db_id, DEFAULT_SCHEMA_ID, seq_name)
            .or_else(|| {
              dir
                .sequence_li(auth.org_id, auth.db_id)
                .find(|entry| entry.meta.name.as_str().eq_ignore_ascii_case(seq_name))
            })
            .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string())),
          _ => None,
        }
      })
      .collect()
  };
  let mut seq = bridge.sequence.borrow_mut();
  for (schema_id, seq_name) in resolved_li {
    seq.clear_pending_seq(auth.org_id, auth.db_id, schema_id, &seq_name);
  }
}

/// Builds a descriptor-ordered [`RowImage`] from one decoded backfill row.
fn build_row_image(table: &TableMeta, row_li: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut val_li = Vec::with_capacity(table.column_li.len());
  for col in &table.column_li {
    let val = row_li
      .iter()
      .find(|(cid, _)| *cid == col.col_id)
      .map(|(_, datum)| datum.clone())
      .or_else(|| (!col.dropped).then(|| col.missing_val.clone()).flatten())
      .unwrap_or(OwnedDatum::Null);
    val_li.push(val);
  }
  RowImage::new(val_li)
}

/// Restores the pre-`ADD COLUMN` descriptor after a `NOT NULL` validation
/// failure and updates the local directory version so follow-up DDL does not
/// collide with the rolled-back descriptor revision.
async fn restore_table_after_failed_add<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  mut prev_embed: EmbedTable,
  current_version: u64,
  budget: TimeoutBudget,
) {
  prev_embed.meta.table_version = current_version;
  if flush_alter_table_ext(engine, auth, &mut prev_embed, budget)
    .await
    .is_ok()
  {
    let name = prev_embed.meta.name.to_string();
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_table(auth.org_id, auth.db_id, name, prev_embed);
  }
}

/// Evaluates one volatile default expression for a single missing row,
/// allocating distributed sequence values strictly on demand.
async fn eval_volatile_row_default<B: KvClient>(
  bridge_ctx: &BridgeCtx<'_, B>,
  pl_host: &EmbedRoutineHost<B>,
  table: &TableMeta,
  expr_sql: &str,
) -> Result<OwnedDatum, DdlError> {
  bridge_ctx.sequence.borrow_mut().begin_eval();
  let outcome = loop {
    match pl_host.eval_row_expr(table, expr_sql, None, None) {
      Ok(raw) => break Ok(raw),
      Err(PlError::SequenceRefill) => {
        if let Err(err) = pl_host.refill_sequence_pending().await {
          break Err(backfill_err(pl_diag_err(err)));
        }
      }
      Err(err) => break Err(backfill_err(pl_diag_err(err))),
    }
  };
  bridge_ctx.sequence.borrow_mut().finish_eval();
  outcome
}

/// Adds one column through `DdlExecutor`, running an online row backfill for
/// volatile defaults and stored generated columns, or a pre-publish `NOT NULL`
/// barrier scan when no non-null missing constant is proven.
pub(in crate::sql::ddl) async fn exec_add_column_online<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B>>,
  embed: &mut EmbedTable,
  mut col_meta: ColumnMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let plan = if col_meta.attgenerated == GeneratedKind::Stored {
    col_meta.missing_val = None;
    AddColumnPlan::GeneratedBackfill
  } else if col_meta.attgenerated == GeneratedKind::None {
    if let Some(OwnedDatum::Text(expr)) = &col_meta.default_val {
      if is_volatile_default(engine, auth, expr.as_str()) {
        col_meta.missing_val = None;
        AddColumnPlan::VolatileBackfill
      } else {
        let bridge_ctx = bridge.ok_or_else(|| {
          internal("non-volatile ADD COLUMN DEFAULT requires a live execution context")
        })?;
        let pl_host = bridge_ctx
          .routine_host()
          .ok_or_else(|| internal("routine host unavailable for ADD COLUMN DEFAULT"))?;
        let raw = pl_host
          .eval_row_expr(&embed.meta, expr.as_str(), None, None)
          .map_err(pl_diag_err)?;
        let coerced = coerce_for_column(&col_meta, raw)?;
        if matches!(&coerced, OwnedDatum::Numeric(dec) if !dec.is_finite()) {
          col_meta.has_non_finite_numeric = true;
        }
        col_meta.missing_val = (!coerced.is_null()).then_some(coerced);
        if col_meta.not_null && col_meta.missing_val.is_none() {
          AddColumnPlan::ValidateNotNull
        } else {
          AddColumnPlan::MetadataOnly
        }
      }
    } else if col_meta.not_null && col_meta.missing_val.is_none() {
      AddColumnPlan::ValidateNotNull
    } else {
      AddColumnPlan::MetadataOnly
    }
  } else if col_meta.not_null && col_meta.missing_val.is_none() {
    AddColumnPlan::ValidateNotNull
  } else {
    AddColumnPlan::MetadataOnly
  };

  let default_sql = match &col_meta.default_val {
    Some(OwnedDatum::Text(expr)) => expr.to_string(),
    _ => String::new(),
  };
  let orig_col = col_meta.clone();
  let needs_barrier = !matches!(plan, AddColumnPlan::MetadataOnly);
  let prev_embed = matches!(plan, AddColumnPlan::ValidateNotNull).then(|| embed.clone());

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let report = executor
    .add_column(
      &embed.meta,
      col_meta,
      needs_barrier,
      handle_col(&embed.meta),
      call,
    )
    .await
    .map_err(ddl_err_diag)?;

  if let Some(job) = report.backfill {
    match plan {
      AddColumnPlan::ValidateNotNull => {
        // Use a fresh snapshot taken after the `WriteReorg` convergence barrier
        // so both pre-existing rows and any concurrent pre-barrier insert are checked.
        let store =
          TableStore::new(job.table.clone(), handle_col(&job.table)).map_err(store_diag)?;
        let check = RewriteCheck {
          old_col: &orig_col,
          target: &orig_col,
          table_name: job.table.name.as_str(),
          check_not_null: true,
          check_type: false,
          rewrite_required: false,
          dependent_storage: false,
        };
        let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
        let validate_res = validate_rewrite_rows(&mut txn, &store, &check).await;
        let _ = txn.rollback().await;
        if let Err(diag) = validate_res {
          if let Some(prev) = prev_embed {
            restore_table_after_failed_add(
              engine,
              auth,
              prev,
              report.meta.table_version,
              budget,
            )
            .await;
          }
          return Err(diag);
        }
      }
      AddColumnPlan::VolatileBackfill | AddColumnPlan::GeneratedBackfill => {
        let bridge_ctx = bridge.ok_or_else(|| {
          internal("online ADD COLUMN backfill requires a live execution context")
        })?;
        let pl_host = bridge_ctx
          .routine_host()
          .ok_or_else(|| internal("routine host unavailable for online ADD COLUMN backfill"))?;
        let is_generated = plan == AddColumnPlan::GeneratedBackfill;
        let backfill_res = executor
          .run_backfill_async(&job, VALIDATE_SCAN_PAGE, call, |_idx, row_li| {
            let job_table = &job.table;
            let orig_col = &orig_col;
            let default_sql = default_sql.as_str();
            let pl_host = &pl_host;
            let sync_eval = is_generated.then(|| {
              let row_img = build_row_image(job_table, row_li);
              pl_host
                .eval_row_expr(job_table, default_sql, None, Some(&row_img))
                .map_err(|err| backfill_err(pl_diag_err(err)))
            });
            async move {
              let raw = match sync_eval {
                Some(res) => res?,
                None => {
                  eval_volatile_row_default(bridge_ctx, pl_host, job_table, default_sql).await?
                }
              };
              let coerced = coerce_for_column(orig_col, raw).map_err(backfill_err)?;
              if orig_col.not_null && coerced.is_null() {
                return Err(backfill_err(not_null_diag(
                  job_table.name.as_str(),
                  orig_col.name.as_str(),
                )));
              }
              Ok(coerced)
            }
          })
          .await;
        if let Err(err) = backfill_res {
          if !is_generated {
            // Drop any unconsumed reservations queued for this task without
            // rolling back sequence watermarks.
            clear_backfill_pending(engine, auth, bridge_ctx, &default_sql);
          }
          return Err(ddl_err_diag(err));
        }
      }
      AddColumnPlan::MetadataOnly => {}
    }
    // `add_column` keeps the declared default/generated expression in
    // `default_val`, so publishing finishes directly without rewriting it.
    embed.meta = executor
      .finish_add_column(&report.meta, orig_col.col_id, call)
      .await
      .map_err(ddl_err_diag)?;
  } else {
    embed.meta = report.meta;
  }

  engine.catalog.kv.cache().remove(TableKey::new(
    auth.org_id,
    auth.db_id,
    embed.meta.schema_id,
    embed.meta.table_id,
  ));
  engine
    .catalog
    .table_store
    .borrow_mut()
    .remove(&embed.meta.table_id);
  Ok(())
}
