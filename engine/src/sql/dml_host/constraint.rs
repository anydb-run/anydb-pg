//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use core::cmp::Ordering;

use anydb_base::{DatabaseId, LockStrength, LockWait};
use anydb_catalog::{FkAction, FkMatch};
use anydb_exec::cmp_datum;
use anydb_index::{Handle, IndexEntry, Row};
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_UNDEFINED_OBJECT};
use anydb_spi_kv::KvStore;
use anydb_tuple::RowKeyAad;
use ihash::{HashMap, HashSet};
use ordkey::prefix_end;

use super::{
  fk_cache::{FkCacheKey, encode_fk_cache_val},
  partition::TargetStoreSpec,
  *,
};
use crate::{
  engine::{IncomingFk, OrgId},
  pl_host::EmbedRoutineHost,
  sql::ddl::compile_index_spec,
};

mod fk_probe;

pub(crate) use fk_probe::validate_fast_update_row;
use fk_probe::{EncodedFkCand, batch_probe_fk_leaves};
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
  if row_li.is_empty() {
    return Ok(());
  }
  let leaf_li =
    super::partition::collect_leaf_store_li(engine, auth, ref_meta, handle_col(ref_meta))?;
  let mut cand_li: Vec<EncodedFkCand> = Vec::new();
  let mut seen: HashSet<Vec<u8>> = HashSet::default();
  let mut unkeyed_li: Vec<Vec<OwnedDatum>> = Vec::new();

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
    if let Some(encoded) = encode_fk_cache_val(ref_meta, ref_col_li, &fk_val_li) {
      if seen.insert(encoded.clone()) {
        cand_li.push((encoded, fk_val_li));
      }
    } else {
      unkeyed_li.push(fk_val_li);
    }
  }

  let outcome = batch_probe_fk_leaves(ref_meta, ref_col_li, &leaf_li, &cand_li, txn).await?;
  for (encoded, fk_val_li) in &cand_li {
    if outcome.hit_phys_map.contains_key(encoded) {
      continue;
    }
    let mut matched = false;
    for &leaf_idx in &outcome.unindexed_leaf_idx_li {
      let (_, leaf_meta, store) = &leaf_li[leaf_idx];
      if ref_match(
        txn,
        RefMatchReq {
          ref_meta,
          child_meta: leaf_meta,
          store,
          ref_col_li,
          fk_val_li,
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
  for fk_val_li in unkeyed_li {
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

enum LeafProbeMode {
  Done,
  Pk(Handle),
  Index {
    spec: Box<IndexSpec>,
    cursor: Vec<u8>,
    stop: Vec<u8>,
    seen: HashSet<Vec<u8>>,
  },
  Table {
    col_slot_li: Vec<usize>,
    cursor: super::scan::TablePageCursor,
  },
}

/// Streams matching child rows of one leaf in bounded `SCAN_PAGE` / `SCAN_PAGE_BYTE` pages.
pub(super) struct LeafCascadeCursor<'a> {
  leaf_meta: &'a TableMeta,
  leaf_store: &'a TableStore,
  leaf_full: Vec<ColId>,
  old_val_li: &'a [OwnedDatum],
  mode: LeafProbeMode,
}

impl<'a> LeafCascadeCursor<'a> {
  pub(super) fn new(
    child_parent_meta: &TableMeta,
    leaf_meta: &'a TableMeta,
    leaf_store: &'a TableStore,
    child_parent_col_li: &[ColId],
    old_val_li: &'a [OwnedDatum],
  ) -> PgResult<Self> {
    let leaf_full = leaf_store.full_projection();
    let child_col_li = image::child_projection(child_parent_meta, leaf_meta, child_parent_col_li);
    let mut cursor = Self {
      leaf_meta,
      leaf_store,
      leaf_full,
      old_val_li,
      mode: LeafProbeMode::Done,
    };
    if child_col_li.len() != old_val_li.len() {
      return Ok(cursor);
    }
    let paired: Vec<_> = child_col_li
      .iter()
      .copied()
      .zip(old_val_li.iter().cloned())
      .collect();
    if target_pk_col_li(leaf_meta)?.is_some_and(|pk| same_col_set(&child_col_li, pk))
      && let Some(handle) = encode_pk_handle(leaf_meta, &paired)
    {
      cursor.mode = LeafProbeMode::Pk(handle);
    } else if let Some(index) = fk_index_of(leaf_meta, &child_col_li) {
      let spec = compile_index_spec(leaf_meta, index)?;
      if let Some(start) = fk_index_probe_key(leaf_meta, &spec, &child_col_li, old_val_li)?
        && let Some(stop) = prefix_end(&start)
      {
        cursor.mode = LeafProbeMode::Index {
          spec: Box::new(spec),
          cursor: start,
          stop,
          seen: HashSet::default(),
        };
      }
    } else {
      let col_slot_li: Vec<_> = child_col_li
        .iter()
        .filter_map(|cid| cursor.leaf_full.iter().position(|col| col == cid))
        .collect();
      if col_slot_li.len() == child_col_li.len() {
        cursor.mode = LeafProbeMode::Table {
          col_slot_li,
          cursor: super::scan::TablePageCursor::new(),
        };
      }
    }
    Ok(cursor)
  }

  pub(super) async fn next_page<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
  ) -> PgResult<Option<Vec<(Handle, Vec<(ColId, OwnedDatum)>)>>> {
    match &mut self.mode {
      LeafProbeMode::Done => Ok(None),
      LeafProbeMode::Pk(handle) => {
        let handle = handle.clone();
        self.mode = LeafProbeMode::Done;
        let key = self.leaf_store.row_key(&handle);
        let raw_opt = if txn.can_pipeline() {
          txn.get(&key).await.map_err(store_error_diag)?
        } else {
          txn
            .get_for_update_row(&key, LockStrength::Update, LockWait::Block)
            .await
            .map_err(store_error_diag)?
        };
        let Some(raw) = raw_opt else {
          return Ok(None);
        };
        let val_li = self
          .leaf_store
          .decode(
            &raw,
            &self.leaf_full,
            RowKeyAad::new(txn.keyspace_id(), &key),
          )
          .map_err(store_error_diag)?;
        Ok(Some(vec![(handle, val_li)]))
      }
      LeafProbeMode::Index {
        spec,
        cursor,
        stop,
        seen,
      } => {
        let (done, out) = loop {
          let page = txn
            .scan_scoped(
              self.leaf_meta.phys_table_id,
              (cursor.as_slice(), stop.as_slice()),
              super::scan::SCAN_PAGE,
              false,
            )
            .await
            .map_err(store_error_diag)?;
          let short = page.len() < super::scan::SCAN_PAGE as usize;
          let next_cursor = page.last().map(|(k, _)| [k.as_slice(), &[0]].concat());
          let mut handle_li = Vec::with_capacity(page.len());
          for (key, value) in page {
            let decoded = spec
              .decode(&IndexEntry { key, value })
              .map_err(error_diag)?;
            if seen.insert(decoded.handle.encode_handle()) {
              handle_li.push(decoded.handle);
            }
          }
          let out = if handle_li.is_empty() {
            Vec::new()
          } else {
            let fetched = self
              .leaf_store
              .batch_get(txn, &handle_li, &self.leaf_full)
              .await
              .map_err(store_error_diag)?;
            handle_li
              .into_iter()
              .zip(fetched)
              .filter_map(|(h, r)| r.map(|v| (h, v)))
              .collect()
          };
          let exhausted =
            match next_cursor.filter(|next| !short && (stop.is_empty() || *next < *stop)) {
              Some(next) => {
                *cursor = next;
                false
              }
              None => true,
            };
          if !out.is_empty() || exhausted {
            break (exhausted, out);
          }
        };
        if done {
          self.mode = LeafProbeMode::Done;
        }
        Ok((!out.is_empty()).then_some(out))
      }
      LeafProbeMode::Table {
        col_slot_li,
        cursor,
      } => {
        while let Some(page) = cursor
          .next_page(txn, self.leaf_store, &self.leaf_full)
          .await?
        {
          let out: Vec<_> = page
            .into_iter()
            .filter(|(_, val_li)| {
              col_slot_li.iter().zip(self.old_val_li).all(|(&slot, exp)| {
                val_li
                  .get(slot)
                  .is_some_and(|act| cmp_datum(act, exp) == Ordering::Equal)
              })
            })
            .map(|(h, val_li)| (h, self.leaf_full.iter().copied().zip(val_li).collect()))
            .collect();
          if !out.is_empty() {
            return Ok(Some(out));
          }
        }
        self.mode = LeafProbeMode::Done;
        Ok(None)
      }
    }
  }
}
