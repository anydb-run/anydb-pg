//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use anydb_base::DatabaseId;
use anydb_catalog::{FkAction, FkMatch};
use anydb_index::Row;
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_UNDEFINED_OBJECT};
use anydb_spi_kv::KvStore;
use ihash::{HashMap, HashSet};

use super::{
  fk_cache::{FkCacheKey, encode_fk_cache_val},
  partition::TargetStoreSpec,
  *,
};
use crate::{
  engine::{IncomingFk, OrgId},
  pl_host::EmbedRoutineHost,
};

mod fk_probe;

pub(crate) use fk_probe::validate_fast_update_row;
pub(super) use fk_probe::{
  FkBatchPrefetchReq, fk_index_of, fk_index_probe_key, prefetch_fk_batch, ref_match,
  validate_fk_li, validate_incoming_fk_li,
};

const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
const SQLSTATE_CHECK_VIOLATION: &str = "23514";

/// Rejects a value outside one user-defined enum type.
fn check_enum_label(item: &EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Text(text) => {
      if !item.has_label(text.as_str()) {
        return Err(pg_error(
          "22P02",
          format!(
            "invalid input value for enum {}: \"{}\"",
            item.name.as_str(),
            text.as_str()
          ),
        ));
      }
      Ok(())
    }
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        check_enum_label(item, &raw.get_owned(index).unwrap_or(OwnedDatum::Null))?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Validates enum labels and NOT NULL columns of one parent-order row.
///
/// Every value is read by its projection slot, so a dropped column that kept
/// its descriptor slot never shifts the validation onto the wrong column.
pub(super) fn validate_enum_not_null<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  let has_enum = table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some());
  let dir = bridge.engine.catalog.dir.borrow();
  for (slot, col) in projection.iter().enumerate() {
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.dropped {
      continue;
    }
    let Some(value) = row.get(slot) else {
      continue;
    };
    if has_enum
      && let Some(oid) = column.enum_type_oid
      && let Some(item) = dir.enum_by_oid(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        oid,
      )
    {
      check_enum_label(item, value)?;
    }
    if column.not_null && value.is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            column.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(column.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      let Some(slot) = projection.iter().position(|col| col == cid) else {
        continue;
      };
      let Some(column) = table.column(*cid) else {
        continue;
      };
      if column.dropped {
        continue;
      }
      if row.get(slot).is_none_or(OwnedDatum::is_null) {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(table.name.as_str())
          .with_column(column.name.as_str())
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Evaluates every enforced `CHECK` constraint over one image.
pub(super) fn validate_check_li<B: KvStore + Clone + 'static>(
  table: &TableMeta,
  image: &RowImage,
  host: &mut EmbedRoutineHost<B>,
) -> PgResult<()> {
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::Check || !constraint.conenforced {
      continue;
    }
    let Some(raw) = &constraint.expr_raw else {
      continue;
    };
    // A stored CHECK expression is written by this engine in UTF-8, so bytes
    // that fail to decode mean a corrupt catalog entry that must fail the
    // statement instead of silently skipping the validation.
    let expr_sql = str::from_utf8(raw).map_err(|_| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "check constraint \"{}\" expression is not valid UTF-8",
          constraint.name.as_str()
        ),
      )
    })?;
    let ok = host
      .eval_row_expr(table, expr_sql, None, Some(image))
      .map_err(pl_diag_err)?;
    if matches!(ok, OwnedDatum::Bool(false)) {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "new row for relation \"{}\" violates check constraint \"{}\"",
            table.name.as_str(),
            constraint.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_constraint(constraint.name.as_str()),
      ));
    }
  }
  Ok(())
}

/// Pre-resolved referenced table, parent columns and leaf stores of one FK.
pub(super) struct ResolvedFk {
  pub(super) ref_meta: TableMeta,
  pub(super) ref_col_li: Vec<ColId>,
  pub(super) leaf_li: Vec<TargetStoreSpec>,
}

/// Pre-resolved parent key columns and child leaf stores of one incoming FK.
pub(super) struct ResolvedIncomingFk {
  pub(super) ref_col_li: Vec<ColId>,
  pub(super) leaf_li: Vec<TargetStoreSpec>,
}

/// Resolves the parent columns referenced by `fk`.
pub(super) fn resolve_ref_col_li(parent: &TableMeta, fk: &ForeignKey) -> PgResult<Vec<ColId>> {
  if fk.ref_col_name_li.is_empty() {
    return target_pk_col_li(parent)?
      .map(<[ColId]>::to_vec)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!(
            "foreign key \"{}\" references a table without a primary key",
            fk.name.as_str()
          ),
        )
      });
  }
  fk.ref_col_name_li
    .iter()
    .map(|name| {
      // Column identifiers are case-insensitive in PostgreSQL, so the match
      // follows ASCII-case folding consistently across both FK directions.
      parent
        .column_li
        .iter()
        .find(|column| !column.dropped && column.name.as_str().eq_ignore_ascii_case(name.as_str()))
        .map(|column| column.col_id)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{}\" does not exist", name.as_str()),
          )
        })
    })
    .collect()
}

/// Resolves the parent table descriptor of `fk`, honoring `ref_schema` when set.
fn resolve_ref_table_meta<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  child: &TableMeta,
  fk: &ForeignKey,
) -> PgResult<TableMeta> {
  let dir = bridge.engine.catalog.dir.borrow();
  let org_id = OrgId::new(bridge.auth.tenant_id.get());
  let db_id = DatabaseId::new(bridge.auth.db_id.get());
  let ref_name = fk.ref_table.as_str();
  let found = match &fk.ref_schema {
    Some(schema_name) => {
      let schema_id = dir
        .schema(org_id, db_id, schema_name.as_str())
        .or_else(|| {
          dir.schema_li(org_id, db_id).find(|schema| {
            schema
              .name
              .as_str()
              .eq_ignore_ascii_case(schema_name.as_str())
          })
        })
        .map(|schema| schema.schema_id);
      schema_id.and_then(|sid| {
        dir.table_in(org_id, db_id, sid, ref_name).or_else(|| {
          dir
            .table_li(org_id, db_id)
            .map(|(_, entry)| entry)
            .find(|entry| {
              entry.meta.schema_id == sid && entry.meta.name.as_str().eq_ignore_ascii_case(ref_name)
            })
        })
      })
    }
    None => dir
      .table_in(org_id, db_id, child.schema_id, ref_name)
      .or_else(|| dir.table(org_id, db_id, ref_name))
      .or_else(|| {
        dir
          .table_li(org_id, db_id)
          .map(|(_, entry)| entry)
          .find(|entry| entry.meta.name.as_str().eq_ignore_ascii_case(ref_name))
      }),
  };
  found.map(|embed| embed.meta.clone()).ok_or_else(|| {
    pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" referenced by foreign key \"{}\" does not exist",
        fk.ref_table.as_str(),
        fk.name.as_str()
      ),
    )
  })
}

/// Builds a `23503` foreign-key violation diagnostic for child writes.
fn fk_violation_diag(table: &TableMeta, fk: &ForeignKey, detail: Option<&str>) -> Box<PgDiag> {
  let diag = PgDiag::new(
    SQLSTATE_FOREIGN_KEY_VIOLATION,
    format!(
      "insert or update on table \"{}\" violates foreign key constraint \"{}\"",
      table.name.as_str(),
      fk.name.as_str()
    ),
  )
  .with_table(table.name.as_str())
  .with_constraint(fk.name.as_str());
  match detail {
    Some(msg) => Box::new(diag.with_detail(msg)),
    None => Box::new(diag),
  }
}

/// Target leaf and key values of one foreign-key existence probe.
pub(super) struct RefMatchReq<'a> {
  pub(super) ref_meta: &'a TableMeta,
  pub(super) child_meta: &'a TableMeta,
  pub(super) store: &'a TableStore,
  pub(super) ref_col_li: &'a [ColId],
  pub(super) fk_val_li: &'a [OwnedDatum],
  pub(super) exclude_handle: Option<&'a Handle>,
}

/// Parent row images of one incoming foreign-key check.
pub(super) struct IncomingFkCheck<'a> {
  pub(super) parent: &'a TableMeta,
  pub(super) store_meta: &'a TableMeta,
  pub(super) old_row: &'a [(ColId, OwnedDatum)],
  pub(super) new_row: Option<&'a [(ColId, OwnedDatum)]>,
  pub(super) self_handle: Option<&'a Handle>,
}

/// Inputs for validating existing child rows against a newly added foreign key.
pub(in crate::sql) struct FkExistingRowReq<'a, B: KvStore + Clone + 'static> {
  pub(in crate::sql) engine: &'a EngineCtx<B>,
  pub(in crate::sql) auth: &'a SessionIdentity,
  pub(in crate::sql) child_meta: &'a TableMeta,
  pub(in crate::sql) fk: &'a ForeignKey,
  pub(in crate::sql) ref_meta: &'a TableMeta,
  pub(in crate::sql) ref_col_li: &'a [ColId],
  pub(in crate::sql) row_li: &'a [Vec<(ColId, OwnedDatum)>],
}

/// Validates existing `row_li` of `child_meta` against a new `fk` referencing `ref_meta`.
pub(in crate::sql) async fn validate_fk_existing_row_li<B: KvStore + Clone + 'static>(
  req: FkExistingRowReq<'_, B>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let FkExistingRowReq {
    engine,
    auth,
    child_meta,
    fk,
    ref_meta,
    ref_col_li,
    row_li,
  } = req;
  let leaf_li =
    super::partition::collect_leaf_store_li(engine, auth, ref_meta, handle_col(ref_meta))?;
  for row in row_li {
    let mut fk_val_li = Vec::with_capacity(fk.col_li.len());
    for cid in &fk.col_li {
      fk_val_li.push(col_value(row, *cid));
    }
    let has_null = fk_val_li.iter().any(OwnedDatum::is_null);
    match fk.match_type {
      FkMatch::Simple => {
        if has_null {
          continue;
        }
      }
      FkMatch::Full => {
        if has_null {
          if fk_val_li.iter().all(OwnedDatum::is_null) {
            continue;
          }
          return Err(fk_violation_diag(
            child_meta,
            fk,
            Some("MATCH FULL does not allow mixing of null and nonnull key values."),
          ));
        }
      }
      FkMatch::Partial => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "MATCH PARTIAL not yet implemented",
        ));
      }
    }
    let mut matched = false;
    for (_, leaf_meta, store) in &leaf_li {
      if ref_match(
        txn,
        RefMatchReq {
          ref_meta,
          child_meta: leaf_meta,
          store,
          ref_col_li,
          fk_val_li: &fk_val_li,
          exclude_handle: None,
        },
      )
      .await?
      .is_some()
      {
        matched = true;
        break;
      }
    }
    if !matched {
      return Err(fk_violation_diag(child_meta, fk, None));
    }
  }
  Ok(())
}

/// Ensures `cache[idx]` has resolved metadata and leaf stores for `fk`.
fn ensure_resolved_fk<'a, B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  fk: &ForeignKey,
  slot: &'a mut Option<ResolvedFk>,
) -> PgResult<&'a ResolvedFk> {
  if slot.is_none() {
    let ref_meta = resolve_ref_table_meta(bridge, table, fk)?;
    let ref_col_li = resolve_ref_col_li(&ref_meta, fk)?;
    let leaf_li =
      super::partition::collect_target_store_li(bridge, &ref_meta, handle_col(&ref_meta))?;
    *slot = Some(ResolvedFk {
      ref_meta,
      ref_col_li,
      leaf_li,
    });
  }
  slot.as_ref().ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "foreign key cache slot missing after resolution",
    )
  })
}
