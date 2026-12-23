//! `DROP TYPE` execution for enum types.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  acl_object::effective_obj_owner,
  acl_owner_to::{purge_obj_acl_and_owner, require_object_owner},
  context::{DdlCtx, resolve_object_schema},
  prelude::*,
};
use crate::engine::{ObjAclKind, OrgId};

#[inline(never)]
pub(super) async fn drop_enum_type<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  parts: &[String],
  name: &str,
  stmt: &DropStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    search_li,
    budget,
    ..
  } = *ctx;
  let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        name,
      )
      .is_some()
  });
  let Some((schema_id, type_name)) = resolved else {
    if stmt.if_exists {
      return Ok(());
    }
    return Err(pg_error("42704", format!("type \"{name}\" does not exist")));
  };
  let (item_pg_oid, dependent_li) = {
    let dir = engine.catalog.dir.borrow();
    let Some(item) = dir
      .enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &type_name,
      )
      .cloned()
    else {
      return Ok(());
    };
    let type_owner = effective_obj_owner(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Type,
      u64::from(item.pg_oid),
      schema_id,
    )
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{type_name}\" does not exist"),
      )
    })?;
    require_object_owner(auth, type_owner, &type_name)?;
    let dependent_li: Vec<(SchemaId, String)> = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, table)| {
        table
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.enum_type_oid == Some(item.pg_oid))
      })
      .map(|(table_name, table)| (table.meta.schema_id, table_name.to_owned()))
      .collect();
    if !dependent_li.is_empty() && stmt.behavior != Some(DropBehavior::Cascade) {
      return Err(pg_error(
        "2BP01",
        format!("cannot drop type {type_name} because other objects depend on it"),
      ));
    }
    (item.pg_oid, dependent_li)
  };
  // Stage every dependent table change on a clone, persist it, and only then
  // drop the enum row and mutate in-memory state.
  let mut updated_li = Vec::new();
  {
    let dir = engine.catalog.dir.borrow();
    for (table_schema, table_name) in &dependent_li {
      if let Some(table) = dir.table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        *table_schema,
        table_name,
      ) {
        let mut meta = table.meta.clone();
        for col in &mut meta.column_li {
          if col.enum_type_oid == Some(item_pg_oid) {
            col.dropped = true;
            col.enum_type_oid = None;
          }
        }
        meta.table_version = meta.table_version.saturating_add(1);
        updated_li.push(meta);
      }
    }
  }
  for meta in &updated_li {
    let part_entry = engine.tier2.part_snapshot_for_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id.get(),
    );
    engine
      .persist_table_meta_with_part(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  catalog_store::delete_enum_row(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    item_pg_oid,
    budget,
  )
  .await
  .map_err(store_diag)?;
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for meta in updated_li {
      if let Some(embed) = dir.table_mut_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        meta.schema_id,
        meta.name.as_str(),
      ) {
        embed.meta = meta;
      }
    }
    dir.drop_enum_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &type_name,
    );
  }
  purge_obj_acl_and_owner(
    engine,
    auth,
    ObjAclKind::Type,
    u64::from(item_pg_oid),
    budget,
  )
  .await;
  Ok(())
}
