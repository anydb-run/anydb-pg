//! `SysTableSpi` adapter exposing the DNS and mail system tables to PG.

use anydb_spi_kv::KvStore;
use anydb_sys_table::{PutReq, SysCursor, WritePolicy};
use anydb_spi_tenant::{
  SysMutateReq, SysMutateRes, SysMutation, SysScanReq, SysTableSpi, TableError, TableResult,
};

use super::{sys_dml::AnyRec, sys_rows::{kind_of_table, table_def}};

/// Per-engine streaming access to the 16 DNS and mail system tables.
pub(super) struct PgSysTables<B: KvStore + Clone> {
  store: B,
}

impl<B: KvStore + Clone> PgSysTables<B> {
  pub(super) const fn new(store: B) -> Self {
    Self { store }
  }
}

fn map_sys_err(err: anydb_sys_table::Error) -> TableError {
  match err {
    anydb_sys_table::Error::Conflict => TableError::Contract(anydb_spi_tenant::Error::Conflict),
    anydb_sys_table::Error::NotFound => TableError::Contract(anydb_spi_tenant::Error::NotFound),
    anydb_sys_table::Error::Contract(err) => TableError::Contract(err),
    other => TableError::Backend(other.to_string()),
  }
}

impl<B: KvStore + Clone + 'static> SysTableSpi for PgSysTables<B> {
  type Cursor = SysCursor<B>;

  async fn scan_stream(&self, req: SysScanReq) -> TableResult<Self::Cursor> {
    let table = table_def(req.table).ok_or(TableError::TableNotFound)?;
    if req.include_subtree {
      return Err(TableError::Contract(
        anydb_spi_tenant::Error::InvalidPredicate,
      ));
    }
    table.scan(self.store.clone(), req).await.map_err(map_sys_err)
  }

  async fn mutate(&self, req: SysMutateReq) -> TableResult<SysMutateRes> {
    let table = table_def(req.table).ok_or(TableError::TableNotFound)?;
    let mut applied = 0usize;
    let mut commit_ts = 0u64;
    for mutation in req.mutation_li {
      match mutation {
        SysMutation::Put { key, value } => {
          let index_li = kind_of_table(req.table)
            .and_then(|kind| AnyRec::decode(kind, &value).ok())
            .map(|rec| rec.index_li())
            .unwrap_or_default();
          commit_ts = table
            .put(
              &self.store,
              PutReq {
                tenant_id: req.tenant_id,
                primary_key: key,
                payload: value,
                index_li,
                policy: WritePolicy::Upsert,
              },
            )
            .await
            .map_err(map_sys_err)?;
          applied += 1;
        }
        SysMutation::Delete { key } => {
          table
            .delete(&self.store, req.tenant_id, &key)
            .await
            .map_err(map_sys_err)?;
          applied += 1;
        }
      }
    }
    Ok(SysMutateRes { applied, commit_ts })
  }
}
