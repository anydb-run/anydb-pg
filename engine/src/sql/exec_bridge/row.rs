//! Row handle encoding and plan reference helpers.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{prelude::*, *};
use crate::engine::OrgId;

/// Builds a raw usage snapshot from the committed scalar counters of this core.
pub(crate) fn build_usage_snapshot<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> UsageSnapshot {
  let committed = engine.committed_usage(org_id, db_id);
  UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id,
      db_id,
      node_id: engine.node_id_wire(),
      storage_byte: committed.storage_byte_delta,
      read_row_cnt: committed.read_row_cnt,
      write_row_cnt: committed.write_row_cnt,
      read_byte: committed.read_byte,
      write_byte: committed.write_byte,
    }],
    bucket_li: Vec::new(),
    table_li: Vec::new(),
    ..UsageSnapshot::default()
  }
}

/// Resolves `table_id` inside the authenticated session's org & database.
pub(crate) fn table_meta_for<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
) -> PgResult<TableMeta> {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|table| table.meta.clone())
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation with table id {} does not exist", table_id.get()),
      )
    })
}

pub(crate) use anydb_catalog::handle_col;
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
pub(crate) async fn row_handle_for_insert<B: KvStore + Clone + 'static>(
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
