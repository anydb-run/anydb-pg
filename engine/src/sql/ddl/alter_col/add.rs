//! Online `ADD COLUMN` planning, durable job execution, constraint validation,
//! and pre-publish `NOT NULL` checks.

use anydb_catalog::SchemaState;
use anydb_ddl::{AddColumnJobReq, AddColumnMode, BackfillDiag, Error as DdlError};
use anydb_kv_spi::KvStore;
use anydb_pg_plpgsql::Error as PlError;
use anydb_trigger::RowImage;

use super::{
  RewriteCheck, VALIDATE_SCAN_PAGE,
  constraints::{
    ValidatedColConstraint, materialize_col_constraints, precheck_metadata_col_constraints,
    prevalidate_col_constraints,
  },
  not_null_diag, validate_rewrite_rows,
  volatility::classify_default_expr,
};
use crate::{
  pl_host::EmbedRoutineHost,
  sql::{
    ddl::{
      alter_constraint::AlterRollbackState, alter_table_util::PendingColConstraint, prelude::*,
    },
    dml_host::{coerce_for_column, nextval_name_li, pl_diag_err},
  },
};

/// SQLSTATE returned when an unfinished `ADD COLUMN` task conflicts with a new
/// or heterogeneous `ADD COLUMN` request (`object_in_use`).
const SQLSTATE_DDL_TASK_CONFLICT: &str = "55006";

/// Immutable engine/session environment passed through `ADD COLUMN` helpers.
pub(in crate::sql::ddl) struct AddColEnv<'a, 'b, B: KvStore + Clone + 'static> {
  pub(in crate::sql::ddl) engine: &'a EngineCtx<B>,
  pub(in crate::sql::ddl) auth: &'a SessionIdentity,
  pub(in crate::sql::ddl) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(in crate::sql::ddl) budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> Clone for AddColEnv<'_, '_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore + Clone + 'static> Copy for AddColEnv<'_, '_, B> {}

/// Mutable statement state threaded through one `ADD COLUMN` step.
pub(in crate::sql::ddl) struct AddColCtx<'a> {
  pub(in crate::sql::ddl) embed: &'a mut EmbedTable,
  pub(in crate::sql::ddl) rollback: &'a mut AlterRollbackState,
  pub(in crate::sql::ddl) dirty: &'a mut bool,
}

/// Fully validated, pre-evaluated `ADD COLUMN` ready for staging or publish.
#[derive(Clone)]
pub(in crate::sql::ddl) struct PreparedAddCol {
  pub(in crate::sql::ddl) col_meta: ColumnMeta,
  pub(in crate::sql::ddl) mode: AddColumnMode,
  pub(in crate::sql::ddl) default_sql: String,
  pub(in crate::sql::ddl) constraint_li: Vec<ValidatedColConstraint>,
}

/// Options controlling one `ADD COLUMN` execution.
struct RunTaskOpt {
  task_id: Option<u64>,
  defer_publish: bool,
}

/// Converts a DDL executor error back into a wire diagnostic without losing
/// fields carried by [`DdlError::Backfill`].
fn ddl_err_diag(err: DdlError) -> Box<PgDiag> {
  match err {
    DdlError::Backfill(diag) => Box::new(diag.to_diag()),
    DdlError::InvalidJob(msg) => pg_error(SQLSTATE_DDL_TASK_CONFLICT, msg),
    other => pg_error(other.sqlstate(), other.to_string()),
  }
}

/// Wraps a wire diagnostic into the `Send + Sync` backfill error variant.
fn backfill_err(diag: Box<PgDiag>) -> DdlError {
  DdlError::Backfill(Box::new(BackfillDiag::from_diag(&diag)))
}

/// Whether a backfill error is a deterministic row-validation violation that
/// cannot succeed on retry and must roll back its unpublished column.
fn is_validation_failure(err: &DdlError) -> bool {
  matches!(
    err,
    DdlError::Backfill(diag)
      if diag.sqlstate.starts_with("22") || diag.sqlstate.starts_with("23")
  )
}

/// Clears unconsumed sequence allocations queued for `default_sql` without
/// rolling back sequence watermarks.
fn clear_backfill_pending<B: KvStore + Clone + 'static>(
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
          [schema_name, seq_name] => {
            dir
              .schema(auth.org_id, auth.db_id, schema_name)
              .and_then(|schema| {
                dir
                  .sequence_in(auth.org_id, auth.db_id, schema.schema_id, seq_name)
                  .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
              })
          }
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

/// Evaluates one volatile default expression for a single missing row,
/// allocating distributed sequence values strictly on demand.
async fn eval_volatile_row_default<B: KvStore + Clone + 'static>(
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

/// Performs pure pre-validation of one `ADD COLUMN` definition before any
/// catalog write occurs: binds defaults and checks volatility from the bound
/// `PlanIr`, evaluates immutable/stable defaults once at statement time, and
/// validates inline column constraints.
pub(in crate::sql::ddl) async fn prepare_add_column<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  table_meta: &TableMeta,
  mut col_meta: ColumnMeta,
  pending_constraint_li: &[PendingColConstraint],
  search_li: &[String],
) -> PgResult<PreparedAddCol> {
  let mode = if col_meta.attgenerated == GeneratedKind::Stored {
    col_meta.missing_val = None;
    AddColumnMode::GeneratedBackfill
  } else if col_meta.attgenerated == GeneratedKind::None {
    if let Some(OwnedDatum::Text(expr)) = &col_meta.default_val {
      let bridge_ctx = env.bridge.ok_or_else(|| {
        internal("ADD COLUMN DEFAULT evaluation requires a live execution context")
      })?;
      let info = classify_default_expr(env.engine, env.auth, bridge_ctx, expr.as_str())?;
      if info.volatile {
        col_meta.missing_val = None;
        AddColumnMode::VolatileBackfill
      } else {
        let pl_host = bridge_ctx
          .routine_host()
          .ok_or_else(|| internal("routine host unavailable for ADD COLUMN DEFAULT"))?;
        let raw = pl_host
          .eval_row_expr(table_meta, expr.as_str(), None, None)
          .map_err(pl_diag_err)?;
        let coerced = coerce_for_column(&col_meta, raw)?;
        if matches!(&coerced, OwnedDatum::Numeric(dec) if !dec.is_finite()) {
          col_meta.has_non_finite_numeric = true;
        }
        col_meta.missing_val = (!coerced.is_null()).then_some(coerced);
        if col_meta.not_null && col_meta.missing_val.is_none() {
          AddColumnMode::ValidateNotNull
        } else {
          AddColumnMode::MetadataOnly
        }
      }
    } else if col_meta.not_null && col_meta.missing_val.is_none() {
      AddColumnMode::ValidateNotNull
    } else {
      AddColumnMode::MetadataOnly
    }
  } else if col_meta.not_null && col_meta.missing_val.is_none() {
    AddColumnMode::ValidateNotNull
  } else {
    AddColumnMode::MetadataOnly
  };

  let constraint_li = prevalidate_col_constraints(
    env.engine,
    env.auth,
    table_meta,
    &col_meta,
    pending_constraint_li,
    search_li,
  )?;
  precheck_metadata_col_constraints(env, table_meta, &col_meta, mode, &constraint_li).await?;
  let default_sql = match &col_meta.default_val {
    Some(OwnedDatum::Text(expr)) => expr.to_string(),
    _ => String::new(),
  };
  Ok(PreparedAddCol {
    col_meta,
    mode,
    default_sql,
    constraint_li,
  })
}

/// Runs a single-action `ADD COLUMN` through durable `DdlExecutor` jobs.
pub(in crate::sql::ddl) async fn exec_add_column_online<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  ctx: AddColCtx<'_>,
  prepared: PreparedAddCol,
) -> PgResult<()> {
  let executor = env
    .engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  if let Some(active) = executor
    .active_add_column_job(&ctx.embed.meta, env.budget)
    .await
    .map_err(ddl_err_diag)?
  {
    let spec = active.add_column_spec().map_err(ddl_err_diag)?;
    if !spec.matches_definition(&prepared.col_meta, prepared.mode) {
      return Err(pg_error(
        SQLSTATE_DDL_TASK_CONFLICT,
        format!(
          "cannot add column \"{}\": relation \"{}\" has an unfinished add-column task for \"{}\" ({})",
          prepared.col_meta.name.as_str(),
          ctx.embed.meta.name.as_str(),
          spec.column.name.as_str(),
          spec.column.pg_type.name()
        ),
      ));
    }
    return run_add_column_with_task(
      env,
      ctx,
      prepared,
      RunTaskOpt {
        task_id: Some(spec.job_id),
        defer_publish: false,
      },
    )
    .await;
  }

  if !prepared.mode.needs_barrier() && !prepared.constraint_li.is_empty() {
    let mut col = prepared.col_meta.clone();
    col.state = SchemaState::Public;
    ctx.embed.meta.column_li.push(col.clone());
    ctx
      .embed
      .meta
      .column_li
      .sort_by_key(|item| item.col_id.get());
    materialize_col_constraints(env, ctx.embed, &col, &prepared.constraint_li, ctx.rollback)
      .await?;
    *ctx.dirty = true;
    return Ok(());
  }

  run_add_column_with_task(
    env,
    ctx,
    prepared,
    RunTaskOpt {
      task_id: None,
      defer_publish: false,
    },
  )
  .await
}

/// Stages one `ADD COLUMN` inside a multi-action `ALTER TABLE` statement
/// without publishing it early; all staged jobs and metadata changes become
/// visible together in the statement's single final `publish_alter_table_batch`.
pub(in crate::sql::ddl) async fn stage_and_apply_add_column<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  ctx: AddColCtx<'_>,
  prepared: PreparedAddCol,
) -> PgResult<()> {
  let executor = env
    .engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  if let Some(active) = executor
    .active_add_column_job(&ctx.embed.meta, env.budget)
    .await
    .map_err(ddl_err_diag)?
  {
    let spec = active.add_column_spec().map_err(ddl_err_diag)?;
    return Err(pg_error(
      SQLSTATE_DDL_TASK_CONFLICT,
      format!(
        "cannot add column \"{}\": relation \"{}\" has an unfinished add-column task for \"{}\" ({})",
        prepared.col_meta.name.as_str(),
        ctx.embed.meta.name.as_str(),
        spec.column.name.as_str(),
        spec.column.pg_type.name()
      ),
    ));
  }

  if !prepared.mode.needs_barrier() {
    let mut col = prepared.col_meta.clone();
    col.state = SchemaState::Public;
    ctx.embed.meta.column_li.push(col.clone());
    ctx
      .embed
      .meta
      .column_li
      .sort_by_key(|item| item.col_id.get());
    materialize_col_constraints(env, ctx.embed, &col, &prepared.constraint_li, ctx.rollback)
      .await?;
    *ctx.dirty = true;
    return Ok(());
  }

  run_add_column_with_task(
    env,
    ctx,
    prepared,
    RunTaskOpt {
      task_id: None,
      defer_publish: true,
    },
  )
  .await
}

async fn run_add_column_with_task<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  ctx: AddColCtx<'_>,
  prepared: PreparedAddCol,
  opt: RunTaskOpt,
) -> PgResult<()> {
  let PreparedAddCol {
    col_meta,
    mode,
    default_sql,
    constraint_li,
  } = prepared;
  let RunTaskOpt {
    task_id,
    defer_publish,
  } = opt;
  let executor = env
    .engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = env
    .bridge
    .map_or_else(|| abort_source.token(), |b| b.abort.clone());
  let call = DdlCall {
    budget: env.budget,
    abort: &abort,
  };
  let report = executor
    .add_column_job(
      &ctx.embed.meta,
      AddColumnJobReq {
        task_id,
        column: col_meta,
        mode,
        handle_col: handle_col(&ctx.embed.meta),
      },
      call,
    )
    .await
    .map_err(ddl_err_diag)?;

  let job_id = report.job_id;
  if let Some(job) = report.backfill {
    // Strictly follow the persisted job's column definition and identifier.
    let job_col = job.column.clone();
    if defer_publish && let Some(jid) = job_id {
      ctx.rollback.staged_add_job_li.push(jid);
    }
    match job.mode {
      AddColumnMode::ValidateNotNull => {
        let store =
          TableStore::new(job.table.clone(), handle_col(&job.table)).map_err(store_diag)?;
        let check = RewriteCheck {
          old_col: &job_col,
          target: &job_col,
          table_name: job.table.name.as_str(),
          check_not_null: true,
          check_type: false,
          rewrite_required: false,
          dependent_storage: false,
        };
        let mut txn = env
          .engine
          .begin_aux_txn(env.budget)
          .await
          .map_err(engine_diag)?;
        let validate_res = validate_rewrite_rows(&mut txn, &store, &check).await;
        let _ = txn.rollback().await;
        if let Err(diag) = validate_res {
          if let Some(jid) = job_id {
            let cleanup_abort = AbortSource::new();
            let cleanup_call = DdlCall {
              budget: env.budget,
              abort: &cleanup_abort.token(),
            };
            if let Ok(reverted) = executor
              .abort_add_column_job(&report.meta, jid, cleanup_call)
              .await
            {
              merge_version_after_abort(ctx.embed, &reverted, job_col.col_id);
              ctx.rollback.staged_add_job_li.retain(|id| *id != jid);
              env.engine.catalog.dir.borrow_mut().insert_table(
                env.auth.org_id,
                env.auth.db_id,
                ctx.embed.meta.name.to_string(),
                ctx.embed.clone(),
              );
              env.engine.evict_table_store(&ctx.embed.meta);
            }
          }
          return Err(diag);
        }
      }
      AddColumnMode::VolatileBackfill | AddColumnMode::GeneratedBackfill => {
        let bridge_ctx = env.bridge.ok_or_else(|| {
          internal("online ADD COLUMN backfill requires a live execution context")
        })?;
        let pl_host = bridge_ctx
          .routine_host()
          .ok_or_else(|| internal("routine host unavailable for online ADD COLUMN backfill"))?;
        let is_generated = job.mode == AddColumnMode::GeneratedBackfill;
        let job_default_sql = match &job_col.default_val {
          Some(OwnedDatum::Text(expr)) => expr.to_string(),
          _ => default_sql.clone(),
        };
        let backfill_res = executor
          .run_backfill_async(&job, VALIDATE_SCAN_PAGE, call, |_idx, row_li| {
            let job_table = &job.table;
            let job_col = &job_col;
            let expr_sql = job_default_sql.as_str();
            let pl_host = &pl_host;
            let sync_eval = is_generated.then(|| {
              let row_img = build_row_image(job_table, row_li);
              pl_host
                .eval_row_expr(job_table, expr_sql, None, Some(&row_img))
                .map_err(|err| backfill_err(pl_diag_err(err)))
            });
            async move {
              let raw = match sync_eval {
                Some(res) => res?,
                None => eval_volatile_row_default(bridge_ctx, pl_host, job_table, expr_sql).await?,
              };
              let coerced = coerce_for_column(job_col, raw).map_err(backfill_err)?;
              if job_col.not_null && coerced.is_null() {
                return Err(backfill_err(not_null_diag(
                  job_table.name.as_str(),
                  job_col.name.as_str(),
                )));
              }
              Ok(coerced)
            }
          })
          .await;
        if let Err(err) = backfill_res {
          if !is_generated {
            clear_backfill_pending(env.engine, env.auth, bridge_ctx, &job_default_sql);
          }
          // A single-action validation failure can never succeed on retry, so
          // remove its unpublished column and archive the job immediately;
          // multi-action statements abort through `rollback.staged_add_job_li`.
          if !defer_publish
            && is_validation_failure(&err)
            && let Some(jid) = job_id
          {
            let cleanup_abort = AbortSource::new();
            let cleanup_call = DdlCall {
              budget: env.budget,
              abort: &cleanup_abort.token(),
            };
            if let Ok(reverted) = executor
              .abort_add_column_job(&report.meta, jid, cleanup_call)
              .await
            {
              merge_version_after_abort(ctx.embed, &reverted, job_col.col_id);
              ctx.rollback.staged_add_job_li.retain(|id| *id != jid);
              env.engine.catalog.dir.borrow_mut().insert_table(
                env.auth.org_id,
                env.auth.db_id,
                ctx.embed.meta.name.to_string(),
                ctx.embed.clone(),
              );
              env.engine.evict_table_store(&ctx.embed.meta);
            }
          }
          return Err(ddl_err_diag(err));
        }
      }
      AddColumnMode::MetadataOnly => {}
    }

    if !constraint_li.is_empty() {
      let mut staged_embed = ctx.embed.clone();
      staged_embed.meta = report.meta.clone();
      if let Err(diag) = materialize_col_constraints(
        env,
        &mut staged_embed,
        &job_col,
        &constraint_li,
        ctx.rollback,
      )
      .await
      {
        if let Some(jid) = job_id {
          let cleanup_abort = AbortSource::new();
          let cleanup_call = DdlCall {
            budget: env.budget,
            abort: &cleanup_abort.token(),
          };
          if let Ok(reverted) = executor
            .abort_add_column_job(&report.meta, jid, cleanup_call)
            .await
          {
            merge_version_after_abort(ctx.embed, &reverted, job_col.col_id);
            ctx.rollback.staged_add_job_li.retain(|id| *id != jid);
            env.engine.catalog.dir.borrow_mut().insert_table(
              env.auth.org_id,
              env.auth.db_id,
              ctx.embed.meta.name.to_string(),
              ctx.embed.clone(),
            );
            env.engine.evict_table_store(&ctx.embed.meta);
          }
        }
        return Err(diag);
      }
      if defer_publish {
        merge_staged_column_meta(ctx.embed, &staged_embed.meta, job_col.col_id);
        ctx.embed.meta.constraint_li = staged_embed.meta.constraint_li;
        ctx.embed.meta.index_li = staged_embed.meta.index_li;
        ctx.embed.meta.foreign_key_li = staged_embed.meta.foreign_key_li;
        ctx.embed.fk_li = staged_embed.fk_li;
      } else {
        ctx.embed.meta = staged_embed.meta;
        ctx.embed.fk_li = staged_embed.fk_li;
      }
    } else if defer_publish {
      merge_staged_column_meta(ctx.embed, &report.meta, job_col.col_id);
    } else {
      ctx.embed.meta = report.meta;
    }

    if defer_publish {
      if let Some(col) = ctx
        .embed
        .meta
        .column_li
        .iter_mut()
        .find(|item| item.col_id == job_col.col_id)
      {
        col.state = SchemaState::Public;
      }
      *ctx.dirty = true;
      return Ok(());
    }

    if !constraint_li.is_empty() {
      if let Some(col) = ctx
        .embed
        .meta
        .column_li
        .iter_mut()
        .find(|item| item.col_id == job_col.col_id)
      {
        col.state = SchemaState::Public;
      }
      if let Some(jid) = job_id {
        ctx.rollback.staged_add_job_li.push(jid);
      }
      *ctx.dirty = true;
      return Ok(());
    }

    ctx.embed.meta = match job_id {
      Some(jid) => executor
        .finish_add_column_job(&ctx.embed.meta, jid, job_col.col_id, call)
        .await
        .map_err(ddl_err_diag)?,
      None => executor
        .finish_add_column(&ctx.embed.meta, job_col.col_id, call)
        .await
        .map_err(ddl_err_diag)?,
    };
  } else {
    ctx.embed.meta = report.meta;
  }

  env.engine.catalog.kv.cache().remove(TableKey::new(
    env.auth.org_id,
    env.auth.db_id,
    ctx.embed.meta.schema_id,
    ctx.embed.meta.table_id,
  ));
  env
    .engine
    .catalog
    .table_store
    .borrow_mut()
    .remove(&ctx.embed.meta.table_id);
  Ok(())
}

/// Merges one persisted staged column into the local multi-action descriptor
/// without dropping earlier deferred columns or constraints.
fn merge_staged_column_meta(embed: &mut EmbedTable, persisted: &TableMeta, staged_col_id: ColId) {
  embed.meta.table_version = persisted.table_version;
  if let Some(staged) = persisted.column(staged_col_id).cloned() {
    if let Some(slot) = embed
      .meta
      .column_li
      .iter_mut()
      .find(|item| item.col_id == staged_col_id)
    {
      *slot = staged;
    } else {
      embed.meta.column_li.push(staged);
      embed.meta.column_li.sort_by_key(|item| item.col_id.get());
    }
  }
}

/// Updates the local descriptor version and drops a reverted column slot.
fn merge_version_after_abort(embed: &mut EmbedTable, reverted: &TableMeta, col_id: ColId) {
  embed.meta.table_version = reverted.table_version;
  embed.meta.column_li.retain(|item| item.col_id != col_id);
}
