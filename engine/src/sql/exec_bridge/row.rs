//! Row handle encoding and plan reference helpers.

use anydb_kv::KvClient;

use super::{prelude::*, *};

/// Builds a snapshot [`UsageSnapshot`] merging committed usage with pending table sizes.
///
/// Only worker and SQL statement CPU is billable here. Remote TiKV CPU lives in
/// [`UsageSlice::tikv_cpu_us`] and must never be folded into `cpu_ms` or
/// `active_ms`, just as lock and storage wait time is excluded upstream.
pub(crate) fn build_usage_snapshot<B: KvClient>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  pending_sql_cpu_us: u64,
) -> UsageSnapshot {
  let committed = engine.committed_usage(org_id, db_id);
  let sql_cpu_us = committed.sql_cpu_us.saturating_add(pending_sql_cpu_us);
  UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id,
      db_id,
      node_id: engine.node_id_wire(),
      // Storage growth and row counts are not measured at the RPC boundary;
      // leaving them zero avoids billing read traffic as stored bytes or
      // write traffic as row writes.
      storage_byte: 0,
      index_byte: 0,
      storage_byte_sec: 0,
      cpu_ms: sql_cpu_us as f64 / 1000.0,
      active_ms: sql_cpu_us / 1000,
      query_cnt: committed.read_op_cnt.saturating_add(committed.write_op_cnt),
      txn_commit_cnt: 0,
      txn_rollback_cnt: 0,
      row_read_cnt: committed.read_op_cnt,
      row_write_cnt: committed.write_op_cnt,
      kv_read_byte: committed.processed_byte_cnt,
      kv_write_byte: committed.write_byte_cnt,
      last_rollup_ts: now_sec(),
    }],
    bucket_li: Vec::new(),
    table_li: Vec::new(),
  }
}

/// Resolves `table_id` inside the authenticated session's org & database.
pub(crate) fn table_meta_for<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
) -> PgResult<TableMeta> {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id(auth.org_id, auth.db_id, table_id)
    .map(|table| table.meta.clone())
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation with table id {} does not exist", table_id.get()),
      )
    })
}

/// Primary key or leading column used as row handle.
#[inline]
pub(crate) fn handle_col(meta: &TableMeta) -> ColId {
  let is_active = |cid: ColId| meta.column(cid).is_some_and(|col| !col.dropped);
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .and_then(|constraint| constraint.col_li.first().copied())
    .filter(|cid| is_active(*cid))
    .or_else(|| {
      meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::Unique)
        .and_then(|constraint| constraint.col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .index_li
        .iter()
        .find(|index| index.unique)
        .and_then(|index| index.key_col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .column_li
        .iter()
        .find(|col| !col.dropped)
        .map(|col| col.col_id)
    })
    .unwrap_or_else(|| ColId::new(1))
}

/// Active primary-key columns of `meta`, if a primary key is declared.
pub(crate) fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|cid| meta.column(*cid).is_some_and(|col| !col.dropped))
    })
}

/// Encodes a single column value into memcomparable key bytes matching `col_ty`.
///
/// The declared column type decides the representation. A literal it cannot
/// represent is rejected instead of falling back to its raw or text bytes:
/// callers drop the bound and let the residual filter report the real error.
pub(crate) fn encode_pk_col_byte_li(
  val: &OwnedDatum,
  col_ty: SqlType,
  out: &mut IndexKeyBuf,
) -> Option<()> {
  anydb_exec::encode_pk_col_bytes(val, col_ty, out)
}

/// Encodes the declared primary-key tuple into a storage [`Handle`], or `None` when PK-less.
pub(crate) fn encode_pk_handle(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  let mut val_li: Vec<&OwnedDatum> = Vec::with_capacity(pk_li.len());
  for &cid in pk_li {
    let val = row
      .iter()
      .find(|(id, _)| *id == cid)
      .map_or(&OwnedDatum::Null, |(_, v)| v);
    if val.is_null() {
      // A NULL key part cannot form a clustered handle; let the caller use a
      // synthetic handle so NOT NULL validation reports the real error.
      return None;
    }
    val_li.push(val);
  }
  if let [single] = val_li.as_slice() {
    let col_ty = meta
      .column(pk_li[0])
      .map_or(SqlType::Unknown, |col| col.pg_type);
    return anydb_exec::pk_handle_of_value(single, col_ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(&val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_byte_li(val, col_ty, &mut buf)?;
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Computes the storage [`Handle`] for an inserted row, allocating a synthetic id when PK-less.
pub(crate) async fn row_handle_for_insert<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
  row: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<Handle> {
  match encode_pk_handle(meta, row) {
    Some(handle) => Ok(handle),
    None => Ok(Handle::Int(
      engine
        .alloc_row_id(meta.org_id, meta.db_id, budget)
        .await
        .map_err(store_diag)?,
    )),
  }
}

pub(crate) fn col_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ColId>> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or_else(|| internal("column reference range is out of bound"))
}

pub(crate) fn expr_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ExprId>> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or_else(|| internal("expression range is out of bound"))
}

pub(crate) fn assignment_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<Assignment>> {
  plan
    .assignment_li
    .get(range.start as usize..range.end as usize)
    .map(<[Assignment]>::to_vec)
    .ok_or_else(|| internal("assignment range is out of bound"))
}

pub(super) fn extract_col_ref_li(
  plan: &PlanRef<'_>,
  range: Range<u32>,
) -> Result<Vec<ColId>, ExecError> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or(ExecError::Invalid("column reference range is out of bound"))
}

pub(super) fn extract_expr_ref_li(
  plan: &PlanRef<'_>,
  range: Range<u32>,
) -> Result<Vec<ExprId>, ExecError> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or(ExecError::Invalid("expression range is out of bound"))
}
