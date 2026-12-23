//! DDL privilege checks for database/schema `CREATE`, schema ownership, and type `USAGE`.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_plan::resolve_role_member;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_tenant::CAP_TENANT_ADMIN;

use super::prelude::*;
use crate::{
  auth::role_member_pair_li,
  engine,
  engine::{ObjAclKind, PRIV_DB_CREATE, PRIV_SCHEMA_CREATE, PRIV_TYPE_USAGE, PUBLIC_ROLE_ID},
};

/// Returns the effective owner of a view, sequence, or enum type, falling back
/// to the owning schema when no explicit object owner record exists.
pub(super) fn effective_obj_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  kind: ObjAclKind,
  obj_id: u64,
  schema_id: SchemaId,
) -> Option<RoleId> {
  if let Some(owner) = engine
    .catalog
    .acl
    .borrow()
    .obj_owner(org_id, db_id, kind, obj_id)
  {
    return Some(owner);
  }
  engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(org_id, db_id, schema_id)
    .map(|schema| schema.owner_role_id)
}

/// Collects `auth.role_id` plus every role it transitively inherits in the org.
pub(super) async fn caller_effective_role_id_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  budget: TimeoutBudget,
) -> Vec<RoleId> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let mut out = vec![role_id];
  if auth.is_superuser || auth.is_system {
    return out;
  }
  if let Ok(snapshot) = engine.org_snapshot(org_id, budget).await {
    let pair_li = role_member_pair_li(&snapshot);
    for role in &snapshot.role_li {
      if role.role_id != role_id
        && resolve_role_member(pair_li, auth.principal_name.as_ref(), role.name.as_str())
      {
        out.push(role.role_id);
      }
    }
  }
  out
}

/// Validates `CREATE` privilege on the current database when strict ACLs are active.
pub(super) async fn require_db_create<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser || auth.is_system {
    return Ok(());
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  if let Ok(snapshot) = engine.org_snapshot(org_id, budget).await
    && snapshot
      .pg_role_of(role_id)
      .is_some_and(|r| r.cap_mask.contains(CapMask::from_raw(CAP_TENANT_ADMIN)))
  {
    return Ok(());
  }
  let db_id = DatabaseId::new(auth.db_id.get());
  let caller_li = caller_effective_role_id_li(engine, auth, budget).await;
  let db_owner = engine
    .catalog
    .dir
    .borrow()
    .database_meta(org_id, db_id)
    .map_or(RoleId::new(0), |meta| meta.owner_role_id);
  if caller_li.contains(&db_owner) {
    return Ok(());
  }
  if !engine.db_acl_strict(org_id, db_id) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for database \"{}\"", auth.db_name),
    ));
  }
  let acl = engine.catalog.acl.borrow();
  let mut bits = acl.obj_priv_bits(
    org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
    PUBLIC_ROLE_ID,
  );
  for rid in caller_li {
    bits |= acl.obj_priv_bits(org_id, db_id, ObjAclKind::Database, db_id.get(), rid);
  }
  if bits & PRIV_DB_CREATE != 0 {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for database \"{}\"", auth.db_name),
  ))
}

/// Validates `CREATE` privilege on `schema_id` when strict ACLs are active.
pub(super) async fn require_schema_create_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser {
    return Ok(());
  }
  require_schema_create_inner(engine, auth, schema_id, true, budget).await
}

/// Validates `CREATE` privilege on `schema_id` unconditionally (owner, DB owner, or `CREATE`).
pub(super) async fn require_schema_create_strict<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser {
    return Ok(());
  }
  require_schema_create_inner(engine, auth, schema_id, false, budget).await
}

/// Requires caller direct/inherited ownership of `schema_id` (excludes `CREATE` grant).
pub(super) async fn require_schema_owner_strict<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser {
    return Ok(());
  }
  let schema = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      engine::OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .cloned();
  let Some(schema) = schema else {
    return Ok(());
  };
  let caller_li = caller_effective_role_id_li(engine, auth, budget).await;
  if caller_li.contains(&schema.owner_role_id) {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for schema {}", schema.name),
  ))
}

async fn require_schema_create_inner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  allow_public_db_owner: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = engine::OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let schema = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(org_id, db_id, schema_id)
    .cloned();
  let Some(schema) = schema else {
    return Ok(());
  };
  let caller_li = caller_effective_role_id_li(engine, auth, budget).await;
  if caller_li.contains(&schema.owner_role_id) {
    return Ok(());
  }
  let db_owner = engine
    .catalog
    .dir
    .borrow()
    .database_meta(org_id, db_id)
    .map_or(RoleId::new(0), |meta| meta.owner_role_id);
  let acl = engine.catalog.acl.borrow();
  if allow_public_db_owner
    && schema.name.as_str() == "public"
    && !acl.has_obj_acl(org_id, db_id, ObjAclKind::Schema, schema_id.get())
    && caller_li.contains(&db_owner)
  {
    return Ok(());
  }
  if !engine.db_acl_strict(org_id, db_id) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for schema {}", schema.name),
    ));
  }
  let mut bits = acl.obj_priv_bits(
    org_id,
    db_id,
    ObjAclKind::Schema,
    schema_id.get(),
    PUBLIC_ROLE_ID,
  );
  for rid in caller_li {
    bits |= acl.obj_priv_bits(org_id, db_id, ObjAclKind::Schema, schema_id.get(), rid);
  }
  if bits & PRIV_SCHEMA_CREATE != 0 {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for schema {}", schema.name),
  ))
}

/// Validates `USAGE` privilege on enum type `enum_oid` when strict ACLs are active.
pub(super) async fn require_type_usage_acl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  enum_oid: u32,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser {
    return Ok(());
  }
  let org_id = engine::OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let meta = engine
    .catalog
    .dir
    .borrow()
    .enum_li(org_id, db_id)
    .find(|item| item.pg_oid == enum_oid)
    .cloned();
  let Some(meta) = meta else {
    return Ok(());
  };
  let obj_id = u64::from(enum_oid);
  let caller_li = caller_effective_role_id_li(engine, auth, budget).await;
  if effective_obj_owner(
    engine,
    org_id,
    db_id,
    ObjAclKind::Type,
    obj_id,
    meta.schema_id,
  )
  .is_some_and(|owner| caller_li.contains(&owner))
  {
    return Ok(());
  }
  if !engine.db_acl_strict(org_id, db_id) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for type {}", meta.name),
    ));
  }
  let acl = engine.catalog.acl.borrow();
  if !acl.has_obj_acl(org_id, db_id, ObjAclKind::Type, obj_id) {
    return Ok(());
  }
  let mut bits = acl.obj_priv_bits(org_id, db_id, ObjAclKind::Type, obj_id, PUBLIC_ROLE_ID);
  for rid in caller_li {
    bits |= acl.obj_priv_bits(
      engine::OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Type,
      obj_id,
      rid,
    );
  }
  if bits & PRIV_TYPE_USAGE != 0 {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for type {}", meta.name),
  ))
}
