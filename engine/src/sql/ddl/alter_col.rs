//! Online `ADD COLUMN` volatile-default backfill and descriptor CAS helpers.

use anydb_base::SqlDecimal;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_NOT_NULL_VIOLATION,
  SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
  SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
};
use anydb_plan::numeric_bounds;

use super::prelude::*;
use crate::sql::dml_host::{
  any_expr_callable, coerce_for_column, nextval_name_li, pl_diag_err, prefetch_default_nextval_li,
};

/// Rows fetched per page while validating a column rewrite.
const VALIDATE_SCAN_PAGE: u32 = 1_024;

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
  mut col_meta: ColumnMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let mut volatile = false;
  if col_meta.attgenerated == GeneratedKind::None
    && let Some(OwnedDatum::Text(expr)) = &col_meta.default_val
  {
    if is_volatile_default(engine, auth, expr.as_str()) {
      volatile = true;
      col_meta.missing_val = None;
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
    }
  }
  let default_sql = match &col_meta.default_val {
    Some(OwnedDatum::Text(expr)) => expr.to_string(),
    _ => String::new(),
  };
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
    let bridge_ctx = bridge
      .ok_or_else(|| internal("volatile ADD COLUMN backfill requires a live execution context"))?;
    let pl_host = bridge_ctx
      .routine_host()
      .ok_or_else(|| internal("routine host unavailable for volatile ADD COLUMN backfill"))?;
    if !nextval_name_li(&default_sql).is_empty() {
      let row_cnt = count_table_rows(engine, &job.table, budget).await?;
      for _ in 0..row_cnt {
        prefetch_default_nextval_li(bridge_ctx, &default_sql).await?;
      }
    }
    let mut eval_err: Option<Box<PgDiag>> = None;
    executor
      .run_backfill(&job, 1_024, call, |_idx| {
        if eval_err.is_some() {
          return OwnedDatum::Null;
        }
        match pl_host.eval_row_expr(&job.table, &default_sql, None, None) {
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
    // `add_column` keeps the declared volatile default in `default_val`, so
    // publishing finishes directly without rewriting the descriptor.
    embed.meta = executor
      .finish_add_column(&report.meta, orig_col.col_id, call)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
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
  /// Column descriptor before the change, used to decode stored payloads.
  pub(super) old_col: &'a ColumnMeta,
  /// Column descriptor after the change.
  pub(super) target: &'a ColumnMeta,
  pub(super) check_not_null: bool,
  /// Whether the type or type modifier changed and needs stored-row checks.
  pub(super) check_type: bool,
  pub(super) budget: TimeoutBudget,
}

/// Physical Row v2 payload and index-key equivalence class.
///
/// Mirrors `encode_v2_col` / `decode_v2_col` in `anydb_store::datum` and
/// `key_datum` in `anydb_index::key`: types in one class encode the same
/// value into identical row payload bytes and identical index key bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageEncoding {
  SignedInt,
  UnsignedInt,
  Float,
  Text,
}

/// Classifies one scalar type by its physical storage encoding.
fn storage_encoding(ty: SqlType) -> Option<StorageEncoding> {
  match ty {
    SqlType::Bool | SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Year => {
      Some(StorageEncoding::SignedInt)
    }
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => {
      Some(StorageEncoding::UnsignedInt)
    }
    SqlType::Float4 | SqlType::Float8 => Some(StorageEncoding::Float),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Clob
    | SqlType::Unknown => Some(StorageEncoding::Text),
    _ => None,
  }
}

/// Order-preserving width rank inside one storage encoding class.
fn encoding_width(ty: SqlType) -> u8 {
  match ty {
    SqlType::Bool => 0,
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Year | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 => 4,
    SqlType::Int8 | SqlType::Uint8 => 8,
    SqlType::Float4 => 4,
    SqlType::Float8 => 8,
    _ => 0,
  }
}

/// Whether changing `old` to `new` requires rewriting stored rows and
/// rebuilding dependent indexes.
///
/// Only same-class, non-narrowing changes keep Row v2 payloads and index keys
/// byte-identical. A typmod change keeps the same pg_type and is validated
/// separately against every stored value.
fn type_change_needs_rewrite(old: &ColumnMeta, new: &ColumnMeta) -> bool {
  if old.pg_type == new.pg_type {
    if old.pg_type.is_array() || old.pg_type == SqlType::AnyArray {
      return old.elem_type != new.elem_type;
    }
    // `enum_type_oid` only tags a text-backed enum; payload bytes are identical.
    return false;
  }
  if old.elem_type != new.elem_type {
    return true;
  }
  let (Some(old_encoding), Some(new_encoding)) = (
    storage_encoding(old.pg_type),
    storage_encoding(new.pg_type),
  ) else {
    return true;
  };
  if old_encoding != new_encoding {
    return true;
  }
  match old_encoding {
    StorageEncoding::Text => false,
    StorageEncoding::SignedInt | StorageEncoding::UnsignedInt | StorageEncoding::Float => {
      encoding_width(new.pg_type) < encoding_width(old.pg_type)
    }
  }
}

/// Whether any index or non-null constraint depends on `col_id`'s stored key.
fn column_has_dependent_storage(meta: &TableMeta, col_id: ColId) -> bool {
  let index_depends = meta.index_li.iter().any(|index| {
    index.key_col_li.contains(&col_id)
      || index.include_col_li.contains(&col_id)
      || index.expr_raw.is_some()
      || index.pred_raw.is_some()
  });
  let constraint_depends = meta.constraint_li.iter().any(|constraint| {
    constraint.kind != ConstraintKind::NotNull && constraint.col_li.contains(&col_id)
  });
  index_depends || constraint_depends
}

/// Declared character width from a PostgreSQL `varchar`/`bpchar` typmod.
fn character_width(typmod: i32) -> Option<usize> {
  usize::try_from(typmod - 4).ok().filter(|width| *width > 0)
}

/// Declared bit width from `bit`/`varbit` typmod.
fn bit_width(col: &ColumnMeta) -> Option<usize> {
  match col.typmod {
    width if width > 0 => Some(width as usize),
    _ if col.pg_type == SqlType::Bit => Some(1),
    _ => None,
  }
}

/// Counts significant integer digits of one finite decimal value.
fn integer_digit_count(value: &SqlDecimal) -> usize {
  let mut raw = Vec::new();
  value.write_text_bytes(&mut raw);
  let raw = raw.strip_prefix(b"-").unwrap_or(&raw);
  let integer = raw.split(|byte| *byte == b'.').next().unwrap_or(raw);
  let first_significant = integer
    .iter()
    .position(|byte| *byte != b'0')
    .unwrap_or(integer.len());
  integer.len() - first_significant
}

/// Validates one stored value against a narrowed type modifier.
fn validate_typmod_narrowing(
  old: &ColumnMeta,
  target: &ColumnMeta,
  value: &OwnedDatum,
) -> PgResult<()> {
  match target.pg_type {
    SqlType::Varchar | SqlType::Bpchar => {
      let Some(width) = character_width(target.typmod) else {
        return Ok(());
      };
      if character_width(old.typmod).is_some_and(|old_width| old_width <= width) {
        return Ok(());
      }
      let OwnedDatum::Text(text) = value else {
        return Ok(());
      };
      if text.as_str().chars().count() > width {
        return Err(pg_error(
          SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
          format!(
            "value too long for type {} (maximum {} characters)",
            target.pg_type.name(),
            width
          ),
        ));
      }
    }
    SqlType::Numeric => {
      let Some((precision, scale)) = numeric_bounds(target.typmod) else {
        return Ok(());
      };
      if numeric_bounds(old.typmod)
        .is_some_and(|(old_precision, old_scale)| precision >= old_precision && scale >= old_scale)
      {
        return Ok(());
      }
      let OwnedDatum::Numeric(decimal) = value else {
        return Ok(());
      };
      if !decimal.is_finite() {
        return Ok(());
      }
      let rounded = decimal.round(i64::from(scale));
      if !rounded.eq(decimal) {
        return Err(pg_error(
          SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
          format!("numeric value requires more than {} fractional digits", scale),
        ));
      }
      let max_integer_digits = usize::from(precision).saturating_sub(usize::from(scale));
      if integer_digit_count(&rounded) > max_integer_digits {
        return Err(pg_error(
          SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
          format!("numeric field overflow for type numeric({precision},{scale})"),
        ));
      }
    }
    SqlType::Bit | SqlType::VarBit => {
      let Some(width) = bit_width(target) else {
        return Ok(());
      };
      if bit_width(old).is_some_and(|old_width| old_width <= width) {
        return Ok(());
      }
      let OwnedDatum::Text(text) = value else {
        return Ok(());
      };
      let len = text.as_str().len();
      if target.pg_type == SqlType::Bit && len != width {
        return Err(pg_error(
          SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
          format!("bit string length {len} does not match type bit({width})"),
        ));
      }
      if len > width {
        return Err(pg_error(
          SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
          format!("bit string too long for type bit varying({width})"),
        ));
      }
    }
    _ => {}
  }
  Ok(())
}

/// Inputs of one stored-row validation scan.
struct RewriteCheck<'a> {
  old_col: &'a ColumnMeta,
  target: &'a ColumnMeta,
  table_name: &'a str,
  check_not_null: bool,
  check_type: bool,
  rewrite_required: bool,
  dependent_storage: bool,
}

/// Keeps `missing_val` strictly aligned with `new_col.pg_type` after
/// `ALTER COLUMN TYPE`.
pub(super) fn sync_missing_val_for_type(
  old_col: &ColumnMeta,
  new_col: &mut ColumnMeta,
) -> PgResult<()> {
  let Some(existing) = new_col.missing_val.take() else {
    return Ok(());
  };
  if type_change_needs_rewrite(old_col, new_col) {
    // Validation already rejected any table that still has rows reading this
    // missing value under the old encoding, so no row depends on it.
    return Ok(());
  }
  let coerced = match (&existing, new_col.pg_type) {
    (OwnedDatum::Bool(flag), ty) if ty.is_integer() => {
      coerce_for_column(new_col, OwnedDatum::Int8(i64::from(*flag)))?
    }
    _ => coerce_for_column(new_col, existing)?,
  };
  validate_typmod_narrowing(old_col, new_col, &coerced)?;
  if matches!(&coerced, OwnedDatum::Numeric(dec) if !dec.is_finite()) {
    new_col.has_non_finite_numeric = true;
  }
  new_col.missing_val = (!coerced.is_null()).then_some(coerced);
  Ok(())
}

/// Scans every row through the pre-ALTER descriptor and validates it.
async fn validate_rewrite_rows<B: KvClient>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  check: &RewriteCheck<'_>,
) -> PgResult<()> {
  let col_id = check.target.col_id;
  let row_prefix = store.row_prefix();
  let mut cursor: Option<Vec<u8>> = None;
  let keyspace_id = txn.keyspace_id();
  loop {
    let page = store
      .scan_raw_dir(txn, (cursor.as_deref(), None), VALIDATE_SCAN_PAGE, false)
      .await
      .map_err(store_diag)?;
    let short = page.len() < VALIDATE_SCAN_PAGE as usize;
    let last_key = page.last().map(|(key, _)| key.clone());
    for (key, raw) in &page {
      let prepared = store
        .prepare_row(raw, anydb_store::RowKeyAad::new(keyspace_id, key))
        .map_err(store_diag)?;
      let stored_non_null = prepared.has_non_null(col_id).map_err(store_diag)?;
      let missing_non_null = !stored_non_null
        && check
          .old_col
          .missing_val
          .as_ref()
          .is_some_and(|val| !val.is_null());
      if check.rewrite_required && (stored_non_null || missing_non_null || check.dependent_storage)
      {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!(
            "cannot change type of column \"{}\" of relation \"{}\": changing storage encoding requires a table rewrite",
            check.old_col.name.as_str(),
            check.table_name
          ),
        ));
      }
      let value = prepared.decode_col(col_id).map_err(store_diag)?;
      if value.is_null() {
        if check.check_not_null {
          return Err(Box::new(
            PgDiag::new(
              SQLSTATE_NOT_NULL_VIOLATION,
              format!(
                "column \"{}\" of relation \"{}\" contains null values",
                check.target.name.as_str(),
                check.table_name
              ),
            )
            .with_table(check.table_name)
            .with_column(check.target.name.as_str()),
          ));
        }
        continue;
      }
      if check.check_type {
        validate_typmod_narrowing(check.old_col, check.target, &value)?;
      }
    }
    if short {
      break;
    }
    let Some(last) = last_key else {
      break;
    };
    let Some(handle) = last.strip_prefix(row_prefix.as_slice()) else {
      break;
    };
    let mut next = handle.to_vec();
    next.push(0);
    cursor = Some(next);
  }
  Ok(())
}

/// Validates every stored row before a `SET NOT NULL` or type rewrite.
///
/// The scan reads the table through its pre-`ALTER` descriptor, so a value is
/// decoded with the type it was written under. A null value rejects
/// `SET NOT NULL` with `23502`; a type change whose Row v2 payload or index key
/// encoding differs rejects with `0A000` before the descriptor is published.
pub(super) async fn exec_validate_column_rewrite<B: KvClient>(
  req: ColumnRewriteReq<'_, '_, B>,
) -> PgResult<()> {
  let ColumnRewriteReq {
    engine,
    bridge,
    scan_meta,
    old_col,
    target,
    check_not_null,
    check_type,
    budget,
  } = req;
  if !check_not_null && !check_type {
    return Ok(());
  }
  let store = TableStore::new(scan_meta.clone(), handle_col(scan_meta)).map_err(store_diag)?;
  let rewrite_required = check_type && type_change_needs_rewrite(old_col, target);
  let dependent_storage =
    rewrite_required && column_has_dependent_storage(scan_meta, target.col_id);
  let check = RewriteCheck {
    old_col,
    target,
    table_name: scan_meta.name.as_str(),
    check_not_null,
    check_type,
    rewrite_required,
    dependent_storage,
  };
  if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lock().await;
    validate_rewrite_rows(&mut txn, &store, &check).await?;
  } else {
    let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
    validate_rewrite_rows(&mut txn, &store, &check).await?;
  }
  Ok(())
}
