//! Default table ACL application after table creation.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::super::prelude::*;
use crate::engine::{OrgId, TableAclGrant, TableAclUpdate};

pub(super) async fn apply_default_table_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let default_li = engine
    .catalog
    .acl
    .borrow()
    .matching_default_table_grantee_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.owner,
      meta.schema_id,
    );
  if default_li.is_empty() {
    return Ok(());
  }
  // One table ACL record carries every default grantee, so a CREATE TABLE with
  // many matching defaults still commits one table ACL row. A fresh table has
  // no previous record, so the defaults replace the whole one.
  let grant_li: Vec<TableAclGrant> = default_li
    .iter()
    .map(|&(grantee_id, bits)| TableAclGrant {
      role_id: grantee_id,
      bits,
      grant_option_bits: 0,
      grantor: meta.owner,
    })
    .collect();
  catalog_store::persist_table_acl(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.table_id,
    TableAclUpdate::Full(grant_li.clone()),
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine.catalog.acl.borrow_mut().set_table_acl(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.table_id,
    &grant_li,
  );
  Ok(())
}
