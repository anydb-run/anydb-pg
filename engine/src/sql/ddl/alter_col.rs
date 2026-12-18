//! Online `ADD COLUMN` volatile-default backfill and descriptor CAS helpers.

use anydb_kv::{KvClient, ReadMode, ScanReq};

use super::prelude::*;
use crate::sql::dml_host::{
  any_expr_callable, coerce_for_column, nextval_name_li, pl_diag_err, prefetch_default_nextval_li,
  scan::scan_table_all,
};

const VOLATILE_DEFAULT_TOKEN_LI: [&str; 17] = [
  "nextval",
  "setval",
  "random",
  "gen_random_uuid",
  "uuid_generate_v1",
  "uuid_generate_v1mc",
  "uuid_generate_v4",
  "clock_timestamp",
  "timeofday",
  "txid_current",
  "pg_current_xact_id",
  "now",
  "current_timestamp",
  "current_date",
  "current_time",
  "statement_timestamp",
  "transaction_timestamp",
];

/// Whether `default_sql` must be backfilled per existing row instead of being
/// materialized lazily from the column descriptor.
pub(super) fn is_volatile_default<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  default_sql: &str,
) -> bool {
  if any_expr_callable(default_sql, |ident| {
    VOLATILE_DEFAULT_TOKEN_LI
      .iter()
      .any(|tok| ident.eq_ignore_ascii_case(tok))
  }) {
    return true;
  }
  engine
    .tier2
    .has_volatile_routine_in(auth.org_id, auth.db_id, |name| {
      any_expr_callable(default_sql, |ident| ident.eq_ignore_ascii_case(name))
    })
}

/// Counts existing rows in `meta` with paginated key-only scans.
async fn count_table_rows<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<usize> {
  let backend = engine.kv_backend();
  let store = TableStore::new(meta.clone(), handle_col(meta)).map_err(store_diag)?;
  let row_range = store.row_range();
  let mut begin = match row_range.begin {
    KeyBound::Included(key) => key,
    KeyBound::Excluded(mut key) => {
      key.push(0);
      key
    }
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match row_range.end {
    KeyBound::Excluded(key) => key,
    KeyBound::Included(mut key) => {
      key.push(0);
      key
    }
    KeyBound::Unbounded => Vec::new(),
  };
  let mut total = 0_usize;
  loop {
    let ts = backend.tso().await.map_err(store_diag)?;
    let pair_li = backend
      .scan(ScanReq {
        begin: begin.clone(),
        end: end.clone(),
        limit: 1_024,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::borrowed("internal_ddl"),
        budget,
        now: Instant::now(),
      })
      .await
      .map_err(store_diag)?;
    total = total.saturating_add(pair_li.len());
    if pair_li.len() < 1_024 {
      break;
    }
    let Some((last, _)) = pair_li.last() else {
      break;
    };
    begin.clear();
    begin.extend_from_slice(last);
    begin.push(0);
    if !end.is_empty() && begin >= end {
      break;
    }
  }
  Ok(total)
}

/// Adds one column through `DdlExecutor`, running an online row backfill when
/// the column carries a volatile default expression.
pub(super) async fn exec_add_column_online<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B>>,
  embed: &mut EmbedTable,
  col_meta: ColumnMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let volatile = col_meta.attgenerated == GeneratedKind::None
    && matches!(
      &col_meta.default_val,
      Some(OwnedDatum::Text(expr)) if is_volatile_default(engine, auth, expr.as_str())
    );
  let orig_default = col_meta.default_val.clone();
  let orig_col = col_meta.clone();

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
      volatile,
      handle_col(&embed.meta),
      call,
    )
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;

  if let Some(job) = report.backfill {
    let default_sql = match &orig_default {
      Some(OwnedDatum::Text(expr)) => expr.as_str(),
      _ => "",
    };
    let bridge_ctx = bridge
      .ok_or_else(|| internal("volatile ADD COLUMN backfill requires a live execution context"))?;
    let pl_host = bridge_ctx
      .routine_host()
      .ok_or_else(|| internal("routine host unavailable for volatile ADD COLUMN backfill"))?;
    if !nextval_name_li(default_sql).is_empty() {
      let row_cnt = count_table_rows(engine, &job.table, budget).await?;
      for _ in 0..row_cnt {
        prefetch_default_nextval_li(bridge_ctx, default_sql).await?;
      }
    }
    let mut eval_err: Option<Box<PgDiag>> = None;
    executor
      .run_backfill(&job, 1_024, call, |_idx| {
        if eval_err.is_some() {
          return OwnedDatum::Null;
        }
        match pl_host.eval_row_expr(&job.table, default_sql, None, None) {
          Ok(raw) => match coerce_for_column(&orig_col, raw) {
            Ok(coerced) => coerced,
            Err(diag) => {
              eval_err = Some(diag);
              OwnedDatum::Null
            }
          },
          Err(err) => {
            eval_err = Some(pl_diag_err(err));
            OwnedDatum::Null
          }
        }
      })
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    if let Some(err) = eval_err {
      return Err(err);
    }
    let mut pub_meta = executor
      .finish_add_column(&report.meta, orig_col.col_id, call)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    if let Some(col) = pub_meta
      .column_li
      .iter_mut()
      .find(|col| col.col_id == orig_col.col_id)
    {
      col.default_val = orig_default;
    }
    embed.meta = pub_meta;
    // Restore the declared volatile default in the catalog so future inserts
    // keep evaluating it while existing rows retain their backfilled values.
    flush_alter_table_ext(engine, auth, embed, budget).await?;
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

/// Persists `embed.meta` plus its dialect extensions through `DdlExecutor` CAS.
pub(super) async fn flush_alter_table_ext<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  embed: &mut EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  let part_entry = engine
    .tier2
    .part_snapshot_for_table(auth.org_id, auth.db_id, tid);
  let ext_li = catalog_store::encode_table_ext(
    embed.identity_col,
    &embed.fk_li,
    embed.temp_owner,
    part_entry.as_ref(),
  );
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let outcome = executor
    .alter_table_with_ext(&embed.meta, &ext_li, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  embed.meta.table_version = outcome.table_version;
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

/// Inputs of one pre-rewrite column validation.
pub(super) struct ColumnRewriteReq<'a, 'b, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) bridge: Option<&'a BridgeCtx<'b, B>>,
  /// Table descriptor as it existed before the `ALTER COLUMN` mutated it.
  pub(super) scan_meta: &'a TableMeta,
  pub(super) target: &'a ColumnMeta,
  pub(super) check_not_null: bool,
  pub(super) check_type: bool,
  pub(super) budget: TimeoutBudget,
}

/// Validates every stored row before a `SET NOT NULL` or type rewrite.
///
/// The scan reads the table through its pre-`ALTER` descriptor, so a value is
/// decoded with the type it was written under. A null value rejects
/// `SET NOT NULL` with `23502`; a value the new type cannot accept aborts the
/// statement before the descriptor is published.
pub(super) async fn exec_validate_column_rewrite<B: KvClient>(
  req: ColumnRewriteReq<'_, '_, B>,
) -> PgResult<()> {
  let ColumnRewriteReq {
    engine,
    bridge,
    scan_meta,
    target,
    check_not_null,
    check_type,
    budget,
  } = req;
  if !check_not_null && !check_type {
    return Ok(());
  }
  let store = TableStore::new(scan_meta.clone(), handle_col(scan_meta)).map_err(store_diag)?;
  let projection = [target.col_id];
  let row_li = if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lock().await;
    scan_table_all(&mut txn, &store, &projection).await?
  } else {
    let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
    scan_table_all(&mut txn, &store, &projection).await?
  };
  for (_, value_li) in row_li {
    let value = value_li
      .iter()
      .find(|(col, _)| *col == target.col_id)
      .map_or(OwnedDatum::Null, |(_, value)| value.clone());
    if value.is_null() {
      if check_not_null {
        return Err(Box::new(
          PgDiag::new(
            "23502",
            format!(
              "column \"{}\" of relation \"{}\" contains null values",
              target.name.as_str(),
              scan_meta.name.as_str()
            ),
          )
          .with_table(scan_meta.name.as_str())
          .with_column(target.name.as_str()),
        ));
      }
      continue;
    }
    if check_type {
      coerce_for_column(target, value)?;
    }
  }
  Ok(())
}
