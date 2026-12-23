//! Function `EXECUTE` privilege storage and checks.
//!
//! PostgreSQL grants `EXECUTE` to `PUBLIC` for every new function and lets an
//! owner revoke it. The grant list is persisted in the reserved ACL namespace
//! of the database, keyed by the routine signature, so a revoke survives a
//! core restart and a database clone can copy it like any other object ACL.

use anydb_base::{DatabaseId, OrgId, RoleId, TableId, TimeoutBudget};
use anydb_pg_err::SQLSTATE_INSUFFICIENT_PRIVILEGE;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::resolve_role_member;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;

use crate::{
  auth::role_member_pair_li,
  catalog_store, engine,
  engine::{EngineCtx, PUBLIC_ROLE_ID, TableAclDelta, TableAclGrant, TableAclUpdate, seed_id},
  sql::exec_bridge::store_diag,
};

/// Bit granted by `EXECUTE` on a routine ACL record.
pub(crate) const PRIV_EXECUTE: u16 = 1;

/// Reserved grantee of a routine ACL record that currently grants nothing.
///
/// A record with no grantee is deleted by the shared ACL writer, which would
/// restore the implicit `PUBLIC` default after a reload. The marker keeps the
/// record alive so an explicit all-revoked state stays observable.
const EMPTY_ACL_MARKER: RoleId = RoleId::new(u64::MAX);

/// Synthetic table identifier holding one routine's ACL record.
pub(crate) fn acl_table_id(sig_text: &str) -> TableId {
  TableId::new(u64::MAX - seed_id("routine_acl", sig_text))
}

fn default_grant_li() -> Vec<TableAclGrant> {
  vec![
    TableAclGrant {
      role_id: PUBLIC_ROLE_ID,
      bits: PRIV_EXECUTE,
      grant_option_bits: 0,
      grantor: PUBLIC_ROLE_ID,
    },
    TableAclGrant {
      role_id: EMPTY_ACL_MARKER,
      bits: PRIV_EXECUTE,
      grant_option_bits: 0,
      grantor: PUBLIC_ROLE_ID,
    },
  ]
}

/// Whether an ACL record already exists for `sig_text`.
fn acl_record_exists<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  sig_text: &str,
) -> bool {
  !engine
    .catalog
    .acl
    .borrow()
    .table_acl_entry_li(org_id, db_id, acl_table_id(sig_text))
    .is_empty()
}

/// Mirrors one persisted routine ACL record into the local ACL cache.
fn sync_local<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  acl_id: TableId,
  merged_li: &[TableAclGrant],
) {
  engine
    .catalog
    .acl
    .borrow_mut()
    .set_table_acl(org_id, db_id, acl_id, merged_li);
}

/// Persists the default `PUBLIC` grant of a newly created routine.
///
/// A `fresh` creation always rewrites the default, so an ACL record orphaned
/// by `DROP SCHEMA ... CASCADE` can never be inherited by a recreated
/// signature. `CREATE OR REPLACE`, `ALTER ... OWNER TO` and a live row known
/// from another node keep the stored grants.
pub(crate) async fn ensure_default_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  sig_text: &str,
  fresh: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if !fresh && acl_record_exists(engine, org_id, db_id, sig_text) {
    return Ok(());
  }
  let acl_id = acl_table_id(sig_text);
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog.kv,
    org_id,
    db_id,
    acl_id,
    TableAclUpdate::Full(default_grant_li()),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, org_id, db_id, acl_id, &merged_li);
  Ok(())
}

/// Copies the ACL of one routine signature into another database.
pub(crate) async fn copy_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  sig_text: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let acl_id = acl_table_id(sig_text);
  let src_entry_li = engine
    .catalog
    .acl
    .borrow()
    .table_acl_entry_li(org_id, src_db_id, acl_id);
  let grant_li = if src_entry_li.is_empty() {
    default_grant_li()
  } else {
    let mut grant_li: Vec<TableAclGrant> = src_entry_li
      .into_iter()
      .filter(|(role_id, bits)| *role_id != EMPTY_ACL_MARKER && bits & PRIV_EXECUTE != 0)
      .map(|(role_id, bits)| TableAclGrant {
        role_id,
        bits,
        grant_option_bits: 0,
        grantor: PUBLIC_ROLE_ID,
      })
      .collect();
    grant_li.push(TableAclGrant {
      role_id: EMPTY_ACL_MARKER,
      bits: PRIV_EXECUTE,
      grant_option_bits: 0,
      grantor: PUBLIC_ROLE_ID,
    });
    grant_li
  };
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog.kv,
    org_id,
    dst_db_id,
    acl_id,
    TableAclUpdate::Full(grant_li),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, org_id, dst_db_id, acl_id, &merged_li);
  Ok(())
}

/// Applies one `GRANT`/`REVOKE EXECUTE` delta to a routine ACL record.
pub(crate) async fn apply_execute_delta<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  sig_text: &str,
  delta_li: Vec<TableAclDelta>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  ensure_default_acl(engine, org_id, db_id, sig_text, false, budget).await?;
  let acl_id = acl_table_id(sig_text);
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog.kv,
    org_id,
    db_id,
    acl_id,
    TableAclUpdate::DeltaList(delta_li),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, org_id, db_id, acl_id, &merged_li);
  Ok(())
}

/// Removes the ACL record of one dropped routine.
pub(crate) async fn drop_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  sig_text: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let acl_id = acl_table_id(sig_text);
  catalog_store::delete_table_acl_li(&engine.catalog.kv, org_id, db_id, acl_id, budget)
    .await
    .map_err(store_diag)?;
  engine
    .catalog
    .acl
    .borrow_mut()
    .drop_table_acl(org_id, db_id, acl_id);
  Ok(())
}

/// Roles holding `EXECUTE` on `sig_text`, defaulting to `PUBLIC`.
///
/// An absent record is the implicit PostgreSQL default. A present record with
/// only the empty marker grants nothing.
pub(crate) fn execute_grantee_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  sig_text: &str,
) -> Vec<RoleId> {
  let entry_li =
    engine
      .catalog
      .acl
      .borrow()
      .table_acl_entry_li(org_id, db_id, acl_table_id(sig_text));
  if entry_li.is_empty() {
    return vec![PUBLIC_ROLE_ID];
  }
  entry_li
    .into_iter()
    .filter(|(role_id, bits)| *role_id != EMPTY_ACL_MARKER && bits & PRIV_EXECUTE != 0)
    .map(|(role_id, _)| role_id)
    .collect()
}

/// Whether `auth` holds `EXECUTE` on `sig_text` directly or through a role.
pub(crate) fn caller_has_execute<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
) -> bool {
  if auth.is_superuser {
    return true;
  }
  let mut granted_li = execute_grantee_li(
    engine,
    engine::OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    sig_text,
  );
  if let Some(owner) = engine.tier2.routine_owner_of(
    engine::OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    sig_text,
  ) && !granted_li.contains(&owner)
  {
    granted_li.push(owner);
  }
  if granted_li.is_empty() {
    return false;
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let auth_role_id = RoleId::new(auth.principal_id.get());
  if auth.is_superuser
    || granted_li
      .iter()
      .any(|role_id| *role_id == PUBLIC_ROLE_ID || *role_id == auth_role_id)
  {
    return true;
  }
  let Some(snapshot) = engine.cached_org_snapshot(org_id) else {
    return false;
  };
  let pair_li = role_member_pair_li(&snapshot);
  granted_li.iter().any(|role_id| {
    snapshot.pg_role_of(*role_id).is_some_and(|role| {
      resolve_role_member(pair_li, auth.principal_name.as_ref(), role.name.as_str())
    })
  })
}

/// Rejects a call when the caller holds no `EXECUTE` privilege.
///
/// A `SECURITY DEFINER` routine is checked before its owner identity is
/// assumed, so the owner's privileges never authorize the caller's call.
pub(crate) fn check_execute<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
) -> PgResult<()> {
  if caller_has_execute(engine, auth, sig_text) {
    return Ok(());
  }
  let name = sig_text.split_once('(').map_or(sig_text, |(head, _)| head);
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for function {name}"),
  ))
}
