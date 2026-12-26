//! Temporary table namespace reclamation.
//!
//! A temporary table lives in a synthetic per-session schema and owns ordinary
//! KV rows, so disconnecting or losing the owning node must destroy both the
//! catalog descriptor and its physical range. Lease expiry is checked against
//! `SYS_NODE_LEASE`; a session of this node is live exactly while its cancel
//! registration exists.

use anydb_base::{DatabaseId, DatabaseId as AnydbBaseDatabaseId, OrgId, RoleId, TimeoutBudget};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, EngineId, PrincipalId, TenantId};

use super::{prelude::*, storage::drop_table_storage};
use crate::{
  cluster::node_id_of_pid,
  engine,
  engine::{temp_schema_id, temp_schema_name},
  sql::util::unix_now_ms,
};

/// Removes every temporary table owned by one session.
pub(crate) async fn drop_session_temp_tables<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  owner: u32,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let table_li: Vec<(anydb_base::SchemaId, EmbedTable)> = engine
    .catalog
    .dir
    .borrow()
    .table_li(
      engine::OrgId::new(auth.tenant_id.get()),
      AnydbBaseDatabaseId::new(auth.db_id.get()),
    )
    .filter(|(_, table)| table.temp_owner == Some(owner))
    .map(|(_, table)| (table.meta.schema_id, table.clone()))
    .collect();
  if table_li.is_empty() {
    return Ok(());
  }
  for (schema_id, table) in table_li {
    drop_table_storage(engine, auth, schema_id, table, budget).await?;
  }
  let schema_id = temp_schema_id(owner);
  engine
    .catalog
    .kv
    .delete_schema(
      engine::OrgId::new(auth.tenant_id.get()),
      AnydbBaseDatabaseId::new(auth.db_id.get()),
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  let schema_name = temp_schema_name(owner);
  engine.catalog.dir.borrow_mut().drop_schema(
    engine::OrgId::new(auth.tenant_id.get()),
    AnydbBaseDatabaseId::new(auth.db_id.get()),
    &schema_name,
  );
  Ok(())
}

/// Reclaims temporary tables of this database whose owner is gone.
///
/// Runs on a cold database load. A same-node session is live while its cancel
/// registration exists; a remote owner is live while its node lease has not
/// expired.
pub(crate) async fn sweep_stale_temp_tables<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if org_id.get() == 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "organization id must not be zero",
    ));
  }
  let owner_li: Vec<(u32, RoleId)> = {
    let dir = engine.catalog.dir.borrow();
    let mut out: Vec<(u32, RoleId)> = Vec::new();
    for (_, table) in dir.table_li(org_id, db_id) {
      if let Some(owner) = table.temp_owner
        && !out.iter().any(|(known, _)| *known == owner)
      {
        out.push((owner, table.meta.owner));
      }
    }
    out
  };
  if owner_li.is_empty() {
    return Ok(());
  }
  let now_ms = unix_now_ms();
  let local_node = engine.node_id.get();
  for (owner, role_id) in owner_li {
    let node = node_id_of_pid(owner);
    let alive = if engine.cluster.cancel_map.borrow().contains_key(&owner) {
      true
    } else if node == local_node {
      false
    } else {
      engine
        .catalog
        .kv
        .get_node_lease(node, budget)
        .await
        .map_err(store_diag)?
        .is_some_and(|lease| lease.expire_ts_ms > now_ms)
    };
    if alive {
      continue;
    }
    let auth = cleanup_identity(org_id, db_id, role_id)?;
    if let Err(err) = drop_session_temp_tables(engine, &auth, owner, budget).await {
      log::warn!(
        "temporary table reclaim failed for session {owner}: {}",
        err.message
      );
    }
  }
  Ok(())
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Reclaims temporary tables of this database whose owner is gone.
  pub async fn sweep_stale_temp_tables(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    sweep_stale_temp_tables(self, org_id, db_id, budget).await
  }

  /// Builds the internal identity used to reclaim temporary tables.
  pub fn temp_cleanup_identity(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> PgResult<SessionIdentity> {
    cleanup_identity(org_id, db_id, role_id)
  }
}

/// Internal identity used to reclaim objects no live session owns any more.
fn cleanup_identity(
  org_id: OrgId,
  db_id: DatabaseId,
  role_id: RoleId,
) -> PgResult<SessionIdentity> {
  let tenant_id = TenantId::new(org_id.get()).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "organization id must not be zero",
    )
  })?;
  let principal_id = PrincipalId::new(role_id.get())
    .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "role id must not be zero"))?;
  Ok(SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id,
    tenant_name: Box::from(""),
    db_id: AnydbSpiTypeDatabaseId::new(db_id.get()),
    db_name: Box::from(""),
    principal_id,
    principal_name: Box::from(""),
    is_superuser: true,
    is_system: true,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  })
}
