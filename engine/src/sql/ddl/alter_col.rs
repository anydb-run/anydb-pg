//! Column rewrite validation, descriptor CAS helpers, and online `ADD COLUMN`.

use core::mem::replace;

use anydb_base::{DatabaseId, RawUsageDelta, SqlDecimal};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_NOT_NULL_VIOLATION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
  SQLSTATE_STRING_DATA_LENGTH_MISMATCH, SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
};
use anydb_plan::numeric_bounds;
use anydb_spi_kv::KvStore;
use anydb_store::{PreparedRow, encode_table_row_xmin_with_cap, fixed_col_width};
use anydb_tuple::{RowKeyAad, RowV2};

use super::prelude::*;
use crate::{engine::OrgId, sql::dml_host::coerce_for_column};

mod add;
mod constraints;
mod volatility;

pub(super) use add::{
  AddColCtx, AddColEnv, PreparedAddCol, exec_add_column_online, prepare_add_column,
  stage_and_apply_add_column,
};

/// Rows fetched per page while validating a column rewrite.
const VALIDATE_SCAN_PAGE: u32 = 1_024;

/// Builds the canonical `23502` diagnostic for a column not-null violation.
fn not_null_diag(table_name: &str, col_name: &str) -> Box<PgDiag> {
  Box::new(
    PgDiag::new(
      SQLSTATE_NOT_NULL_VIOLATION,
      format!("column \"{col_name}\" of relation \"{table_name}\" contains null values"),
    )
    .with_table(table_name)
    .with_column(col_name),
  )
}

/// Persists `embed.meta` plus its dialect extensions through `DdlExecutor` CAS.
pub(super) async fn flush_alter_table_ext<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  embed: &mut EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  let part_entry = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    tid,
  );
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
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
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
pub(super) struct ColumnRewriteReq<'a, 'b, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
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
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Year => Some(StorageEncoding::SignedInt),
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

/// Whether changing `old` to `new` alters the storage encoding class or
/// narrows an integer/float representation (disallowed on populated tables).
fn encoding_or_narrowing_rewrite(old: &ColumnMeta, new: &ColumnMeta) -> bool {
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
  let (Some(old_encoding), Some(new_encoding)) =
    (storage_encoding(old.pg_type), storage_encoding(new.pg_type))
  else {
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

/// Whether widening `old` to `new` keeps the index-key/value class intact while
/// changing the dense Row v2 fixed-section byte width (e.g. `int4 -> int8`).
fn dense_width_rewrite(old: &ColumnMeta, new: &ColumnMeta) -> bool {
  !encoding_or_narrowing_rewrite(old, new)
    && fixed_col_width(old.pg_type) != fixed_col_width(new.pg_type)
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
          format!(
            "numeric value requires more than {} fractional digits",
            scale
          ),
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

/// Coerces one existing value to `new_col`'s declared type for `ALTER COLUMN TYPE`.
fn coerce_column_value(new_col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  match (&value, new_col.pg_type) {
    (OwnedDatum::Bool(flag), ty) if ty.is_integer() => {
      coerce_for_column(new_col, OwnedDatum::Int8(i64::from(*flag)))
    }
    _ => coerce_for_column(new_col, value),
  }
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
  if encoding_or_narrowing_rewrite(old_col, new_col) {
    // Validation already rejected any table that still has rows reading this
    // missing value under an incompatible encoding, so no row depends on it.
    return Ok(());
  }
  let coerced = coerce_column_value(new_col, existing)?;
  validate_typmod_narrowing(old_col, new_col, &coerced)?;
  if matches!(&coerced, OwnedDatum::Numeric(dec) if !dec.is_finite()) {
    new_col.has_non_finite_numeric = true;
  }
  new_col.missing_val = (!coerced.is_null()).then_some(coerced);
  Ok(())
}

/// Pre-built target store used when widening a dense Row v2 fixed column.
struct DenseRewriteTarget<'a> {
  store: TableStore,
  full_proj: Vec<ColId>,
  target_col: &'a ColumnMeta,
}

/// Re-encodes one dense persistent row whose fixed-section width changed.
fn rewrite_dense_row<B: KvStore>(
  txn: &mut SqlTxn<B>,
  old_store: &TableStore,
  target: &DenseRewriteTarget<'_>,
  prepared: &PreparedRow<'_>,
  key: &[u8],
  old_len: usize,
  keyspace_id: anydb_spi_type::KeyspaceId,
) -> PgResult<()> {
  let mut value_li = prepared
    .decode_row_li(&target.full_proj)
    .map_err(store_diag)?;
  for (id, val) in &mut value_li {
    if *id == target.target_col.col_id {
      *val = coerce_column_value(target.target_col, replace(val, OwnedDatum::Null))?;
    }
  }
  value_li.sort_unstable_by_key(|(id, _)| id.get());
  let aad = RowKeyAad::new(keyspace_id, key);
  let new_raw = encode_table_row_xmin_with_cap(
    target.store.row_schema(),
    &value_li,
    prepared.xmin(),
    aad,
    old_len.saturating_add(16),
  )
  .map_err(store_diag)?;
  txn.note_table_write(old_store.meta().phys_table_id, key);
  txn.put(key, &new_raw).map_err(store_diag)?;
  let before_byte = u64::try_from(key.len().saturating_add(old_len)).unwrap_or(u64::MAX);
  let after_byte = u64::try_from(key.len().saturating_add(new_raw.len())).unwrap_or(u64::MAX);
  let delta = i64::try_from(after_byte)
    .unwrap_or(i64::MAX)
    .saturating_sub(i64::try_from(before_byte).unwrap_or(i64::MAX));
  txn.record_usage(RawUsageDelta {
    storage_byte_delta: delta,
    write_row_cnt: 1,
    write_byte: after_byte,
    ..RawUsageDelta::default()
  });
  Ok(())
}

/// Scans every row through the pre-ALTER descriptor and validates it.
async fn validate_rewrite_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  check: &RewriteCheck<'_>,
) -> PgResult<()> {
  let _ = validate_rewrite_rows_ext(txn, store, check, None).await?;
  Ok(())
}

/// Scans every row through the pre-ALTER descriptor, validates constraints and
/// encoding compatibility, and rewrites dense rows whose fixed width widened.
async fn validate_rewrite_rows_ext<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  check: &RewriteCheck<'_>,
  dense_target: Option<&DenseRewriteTarget<'_>>,
) -> PgResult<usize> {
  let col_id = check.target.col_id;
  let row_prefix = store.row_prefix();
  let mut cursor: Option<Vec<u8>> = None;
  let keyspace_id = txn.keyspace_id();
  let mut rewritten = 0_usize;
  loop {
    let page = store
      .scan_raw_dir(txn, (cursor.as_deref(), None), VALIDATE_SCAN_PAGE, false)
      .await
      .map_err(store_diag)?;
    let short = page.len() < VALIDATE_SCAN_PAGE as usize;
    let last_key = page.last().map(|(key, _)| key.clone());
    for (key, raw) in &page {
      let prepared = store
        .prepare_row(raw, RowKeyAad::new(keyspace_id, key))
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
          return Err(not_null_diag(check.table_name, check.target.name.as_str()));
        }
      } else if check.check_type {
        validate_typmod_narrowing(check.old_col, check.target, &value)?;
      }
      if let Some(target) = dense_target
        && RowV2::is_dense_frame(raw)
        && prepared.has_col(col_id).map_err(store_diag)?
      {
        rewrite_dense_row(txn, store, target, &prepared, key, raw.len(), keyspace_id)?;
        rewritten = rewritten.saturating_add(1);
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
  Ok(rewritten)
}

/// Validates every stored row before a `SET NOT NULL` or type rewrite.
///
/// The scan reads the table through its pre-`ALTER` descriptor, so a value is
/// decoded with the type it was written under. A null value rejects
/// `SET NOT NULL` with `23502`; a type change whose Row v2 payload or index key
/// encoding differs rejects with `0A000` before the descriptor is published.
/// Widening a fixed-width dense column (`int4 -> int8`, `float4 -> float8`)
/// rewrites stored dense frames that physically contain the column.
pub(super) async fn exec_validate_column_rewrite<B: KvStore + Clone + 'static>(
  req: ColumnRewriteReq<'_, '_, B>,
) -> PgResult<()> {
  let ColumnRewriteReq {
    engine,
    auth,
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
  let encoding_rewrite = check_type && encoding_or_narrowing_rewrite(old_col, target);
  let dense_rewrite = check_type && dense_width_rewrite(old_col, target);
  let dependent_storage =
    encoding_rewrite && column_has_dependent_storage(scan_meta, target.col_id);
  let dense_target = if dense_rewrite {
    let mut next_meta = scan_meta.clone();
    if let Some(col) = next_meta
      .column_li
      .iter_mut()
      .find(|col| col.col_id == target.col_id)
    {
      *col = target.clone();
    }
    let next_store = TableStore::new(next_meta, handle_col(scan_meta)).map_err(store_diag)?;
    let full_proj = next_store.full_projection();
    Some(DenseRewriteTarget {
      store: next_store,
      full_proj,
      target_col: target,
    })
  } else {
    None
  };
  let check = RewriteCheck {
    old_col,
    target,
    table_name: scan_meta.name.as_str(),
    check_not_null,
    check_type,
    rewrite_required: encoding_rewrite,
    dependent_storage,
  };
  if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lock().await;
    let _ = validate_rewrite_rows_ext(&mut txn, &store, &check, dense_target.as_ref()).await?;
  } else {
    let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
    let rewritten =
      validate_rewrite_rows_ext(&mut txn, &store, &check, dense_target.as_ref()).await?;
    if rewritten > 0 {
      let outcome = txn.commit().await.map_err(store_diag)?;
      engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    } else {
      let _ = txn.rollback().await;
    }
  }
  Ok(())
}
