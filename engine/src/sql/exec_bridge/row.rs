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
    .pk_col_li()
    .ok()
    .flatten()
    .and_then(<[ColId]>::first)
    .copied()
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

/// Active primary-key columns of `meta`, if a primary key is usable.
pub(crate) use anydb_exec::pk_col_li;

/// Declared primary-key columns of a write target.
///
/// A malformed descriptor is a PostgreSQL error; `Ok(None)` is returned only
/// when the table declares no primary key and may allocate a synthetic row id.
pub(crate) fn target_pk_col_li(meta: &TableMeta) -> PgResult<Option<&[ColId]>> {
  meta
    .pk_col_li()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
}

/// Encodes the declared primary-key tuple into a storage [`Handle`].
///
/// Lookup paths treat an unencodable constant as an unavailable handle, so
/// `None` also covers malformed or NULL keys while the residual filter keeps
/// reporting the real error.
pub(crate) fn encode_pk_handle(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> Option<Handle> {
  anydb_exec::encode_pk_handle_row(meta, row).ok().flatten()
}

/// Computes the storage [`Handle`] for an inserted row, allocating a synthetic id when PK-less.
pub(crate) async fn row_handle_for_insert<B: KvClient>(
  engine: &EngineCtx<B>,
  meta: &TableMeta,
  row: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<Handle> {
  match anydb_exec::encode_pk_handle_row(meta, row).map_err(exec_diag)? {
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
