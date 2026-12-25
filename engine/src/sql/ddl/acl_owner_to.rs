//! `OWNER TO` validation and ownership-transfer handlers for schemas, tables,
//! views, sequences, and routines.

use anydb_base::{DatabaseId, SchemaId, TableId};
use anydb_spi_kv::KvStore;

use super::{
  acl_object::effective_obj_owner,
  acl_owner::resolve_owner_target,
  context::node_list_part_li,
  parse_util::node_list_name,
  prelude::*,
  routine::{parse_drop_func_sig, persist_routine_obj},
};
use crate::{
  engine::{ObjAclKind, ObjOwnerPayload, OrgId, RoleId},
  tier2::require_routine_owner,
};

/// Transfers schema ownership on `ALTER SCHEMA <name> OWNER TO <role>`.
pub(super) async fn exec_alter_schema_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_name: &str,
  new_owner_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let new_owner = resolve_owner_target(engine, auth, new_owner_name, budget).await?;
  let mut schema = engine
    .catalog
    .dir
    .borrow()
    .schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_name,
    )
    .cloned()
    .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
  if !auth.is_superuser && schema.owner_role_id != RoleId::new(auth.principal_id.get()) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of schema {schema_name}"),
    ));
  }
  schema.owner_role_id = new_owner;
  catalog_store::persist_schema_row(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    &schema,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_schema(OrgId::new(auth.tenant_id.get()), schema);
  Ok(())
}

/// Transfers table ownership on `ALTER TABLE <name> OWNER TO <role>`.
pub(super) async fn exec_alter_table_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  new_owner_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let new_owner = resolve_owner_target(engine, auth, new_owner_name, budget).await?;
  let Some(mut embed) = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      table_name,
    )
    .cloned()
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{table_name}\" does not exist"),
    ));
  };
  if !auth.is_superuser && embed.meta.owner != RoleId::new(auth.principal_id.get()) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of table {table_name}"),
    ));
  }
  embed.meta.owner = new_owner;
  embed.meta.table_version = embed.meta.table_version.saturating_add(1);
  let part_entry = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id.get(),
  );
  engine
    .persist_table_meta_with_part(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &embed.meta,
      part_entry.as_ref(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    table_name,
  ) {
    slot.meta = embed.meta;
  }
  Ok(())
}

/// Non-table object descriptor for `ALTER ... OWNER TO ...`.
pub(super) struct AlterObjOwnerTarget<'a> {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub schema_id: SchemaId,
  pub name: &'a str,
  pub backing_table: Option<TableId>,
}

/// Transfers ownership of one view, sequence, or enum type and persists its
/// `ObjOwnerPayload` (plus backing table when `backing_table` is present).
pub(super) async fn exec_alter_obj_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: AlterObjOwnerTarget<'_>,
  new_owner_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let new_owner = resolve_owner_target(engine, auth, new_owner_name, budget).await?;
  if let Some(table_id) = target.backing_table {
    transfer_backing_table_owner(engine, auth, table_id, new_owner, budget).await?;
  } else {
    let current_owner = effective_obj_owner(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      target.kind,
      target.obj_id,
      target.schema_id,
    )
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{}\" does not exist", target.name),
      )
    })?;
    require_object_owner(auth, current_owner, target.name)?;
  }
  persist_non_table_owner(engine, auth, target.kind, target.obj_id, new_owner, budget).await
}

pub(super) async fn persist_non_table_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: ObjAclKind,
  obj_id: u64,
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let payload = ObjOwnerPayload {
    kind,
    obj_id,
    owner_role_id: new_owner,
  };
  catalog_store::persist_obj_owner(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &payload,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine.catalog.acl.borrow_mut().set_obj_owner(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    kind,
    obj_id,
    new_owner,
  );
  engine.bump_catalog_epoch(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    None,
  );
  Ok(())
}

/// Removes persisted and cached ACL and owner rows for one dropped non-table object.
pub(super) async fn purge_obj_acl_and_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: ObjAclKind,
  obj_id: u64,
  budget: TimeoutBudget,
) {
  if let Err(err) = catalog_store::delete_obj_acl(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    kind,
    obj_id,
    budget,
  )
  .await
  {
    log::warn!("anydb: could not purge acl for {kind:?} object {obj_id}: {err}");
  }
  if let Err(err) = catalog_store::delete_obj_owner(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    kind,
    obj_id,
    budget,
  )
  .await
  {
    log::warn!("anydb: could not purge owner for {kind:?} object {obj_id}: {err}");
  }
  let mut acl = engine.catalog.acl.borrow_mut();
  acl.drop_obj_acl(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    kind,
    obj_id,
  );
  acl.drop_obj_owner(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    kind,
    obj_id,
  );
}

async fn transfer_backing_table_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let target = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.name.as_str().to_owned(),
        entry.meta.owner,
      )
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        "backing relation of the materialized view does not exist",
      )
    })?;
  let (schema_id, table_name, current_owner) = target;
  require_object_owner(auth, current_owner, &table_name)?;
  let mut embed = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &table_name,
    )
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  embed.meta.owner = new_owner;
  engine
    .persist_table_meta_with_part(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &embed.meta,
      None,
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    &table_name,
  ) {
    slot.meta = embed.meta;
  }
  Ok(())
}

/// Transfers ownership of one routine (`ALTER FUNCTION/PROCEDURE/AGGREGATE ... OWNER TO`).
pub(super) async fn exec_alter_routine_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &FunctionDef,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(owner_li) = def.owner else {
    return Ok(());
  };
  let new_owner_name = node_list_name(arena, owner_li)?;
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let part_li = node_list_part_li(arena, def.name);
  let name = part_li
    .last()
    .cloned()
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "OWNER TO target is malformed"))?;
  let qualifier = part_li
    .len()
    .checked_sub(2)
    .map(|idx| part_li[idx].as_str());
  if !def.arg_list_present {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("argument list is required for \"{name}\""),
    ));
  }
  let arg_sig =
    parse_drop_func_sig(engine, auth, search_li, arena, Some(def.arg_li))?.ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_SYNTAX_ERROR,
        format!("invalid routine signature \"{name}\""),
      )
    })?;
  exec_routine_owner(
    engine,
    auth,
    new_owner,
    RoutineOwnerTarget {
      name: &name,
      qualifier,
      arg_sig: &arg_sig,
    },
    search_li,
    budget,
  )
  .await
}

/// Resolved routine overload targeted by an ownership transfer.
struct RoutineOwnerTarget<'a> {
  /// Unqualified routine name.
  name: &'a str,
  /// Optional schema qualifier.
  qualifier: Option<&'a str>,
  /// Resolved argument identity.
  arg_sig: &'a [SigArgTy],
}

/// Transfers ownership of exactly one routine overload.
///
/// The caller must name the argument list, so a transfer never widens to every
/// overload of the same name. The permission check reads the persisted creator
/// rather than the schema owner, and the new owner is written back to
/// `SYS_META_EXT` before the in-memory owner registry.
async fn exec_routine_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  new_owner: RoleId,
  target: RoutineOwnerTarget<'_>,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let sig_text = matching_routine_sig(
    engine,
    auth,
    target.name,
    target.qualifier,
    target.arg_sig,
    search_li,
  )?;
  let owner = engine.tier2.routine_owner_of(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &sig_text,
  );
  require_routine_owner(engine, auth, &sig_text, owner, budget).await?;
  let src = engine
    .tier2
    .routine_src_of(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &sig_text,
    )
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_INTERNAL_ERROR,
        format!("source of function \"{sig_text}\" is not loaded"),
      )
    })?;
  persist_routine_obj(engine, auth, &sig_text, &src, new_owner, budget).await
}

/// Resolves the unique registered signature of one routine overload.
///
/// An unqualified name scans the expanded `search_path` one schema at a time and
/// stops at the first schema that holds a matching overload, mirroring PG name
/// resolution instead of collecting every same-named routine across schemas.
fn matching_routine_sig<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  qualifier: Option<&str>,
  arg_ty_li: &[SigArgTy],
  search_li: &[String],
) -> PgResult<String> {
  let hit_li = match qualifier {
    Some(schema) => engine
      .tier2
      .matching_function_sig_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        Some(schema),
        name,
        Some(arg_ty_li),
      )
      .map_err(|err| pg_error("42725", err))?,
    None => {
      let mut resolved_li = Vec::new();
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.principal_name.as_ref()
        } else {
          entry.as_str()
        };
        if engine
          .catalog
          .dir
          .borrow()
          .schema(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            candidate,
          )
          .is_none()
        {
          continue;
        }
        let candidate_li = engine
          .tier2
          .matching_function_sig_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            Some(candidate),
            name,
            Some(arg_ty_li),
          )
          .map_err(|err| pg_error("42725", err))?;
        if !candidate_li.is_empty() {
          resolved_li = candidate_li;
          break;
        }
      }
      resolved_li
    }
  };
  let mut iter = hit_li.into_iter();
  let Some(sig_text) = iter.next() else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("function \"{name}\" does not exist"),
    ));
  };
  if iter.next().is_some() {
    return Err(pg_error(
      "42725",
      format!("function name \"{name}\" is not unique"),
    ));
  }
  Ok(sig_text)
}

/// Rejects an ownership transfer by a caller that is neither superuser nor the
/// current owner.
pub(super) fn require_object_owner(
  auth: &SessionIdentity,
  current_owner: RoleId,
  object_name: &str,
) -> PgResult<()> {
  if auth.is_superuser || current_owner == RoleId::new(auth.principal_id.get()) {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of {object_name}"),
    ))
  }
}
