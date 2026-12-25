//! `REASSIGN OWNED` and `DROP OWNED` execution.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use ihash::HashMap;

use super::{
  acl_object::effective_obj_owner,
  acl_owner::resolve_role_by_name_or_session,
  acl_owner_to::persist_non_table_owner,
  parse_util::{node_list_name, node_name},
  prelude::*,
  storage::drop_one_table_in,
};
use crate::engine::{ObjAclKind, OrgId};

/// Reassigns all schemas and tables owned by `old_role` in the current DB to `new_role`.
pub(super) async fn exec_reassign_owned<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  stmt: &ReassignOwnedStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let old_name_li = role_name_li(arena, stmt.old_role_li);
  let new_name = node_list_name(arena, stmt.new_role)?;
  if old_name_li.is_empty() || new_name.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "invalid REASSIGN OWNED BY syntax",
    ));
  }
  let mut old_id_li = Vec::with_capacity(old_name_li.len());
  for old_name in &old_name_li {
    let role_id = resolve_role_by_name_or_session(engine, auth, old_name, budget).await?;
    require_role_membership(engine, auth, role_id, old_name, budget).await?;
    old_id_li.push(role_id);
  }
  let new_owner = resolve_role_by_name_or_session(engine, auth, &new_name, budget).await?;
  require_role_membership(engine, auth, new_owner, &new_name, budget).await?;
  reassign_schema_and_table_li(engine, auth, &old_id_li, new_owner, budget).await
}

/// Drops objects owned by the named role(s) in the current database.
pub(super) async fn exec_drop_owned<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let old_name_li = role_name_li(arena, drop.name_li);
  if old_name_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "invalid DROP OWNED BY syntax",
    ));
  }
  let cascade = drop.behavior == Some(DropBehavior::Cascade);
  let mut old_id_li = Vec::with_capacity(old_name_li.len());
  for name in &old_name_li {
    let role_id = resolve_role_by_name_or_session(engine, auth, name, budget).await?;
    require_role_membership(engine, auth, role_id, name, budget).await?;
    old_id_li.push(role_id);
  }
  let mut completed: Vec<&'static str> = Vec::with_capacity(5);
  drop_owned_table_li(engine, auth, &old_id_li, budget).await?;
  completed.push("tables");
  if let Err(err) = drop_owned_view_li(engine, auth, &old_id_li, cascade, budget).await {
    return Err(annotate_drop_owned_partial(err, &completed));
  }
  completed.push("views");
  if let Err(err) = drop_owned_sequence_li(engine, auth, &old_id_li, budget).await {
    return Err(annotate_drop_owned_partial(err, &completed));
  }
  completed.push("sequences");
  if let Err(err) = drop_owned_enum_li(engine, auth, &old_id_li, cascade, budget).await {
    return Err(annotate_drop_owned_partial(err, &completed));
  }
  completed.push("enums");
  if let Err(err) = drop_owned_schema_li(engine, auth, &old_id_li, cascade, budget).await {
    return Err(annotate_drop_owned_partial(err, &completed));
  }
  Ok(())
}

fn annotate_drop_owned_partial(mut err: Box<PgDiag>, completed: &[&'static str]) -> Box<PgDiag> {
  if !completed.is_empty() && err.detail.is_none() {
    err.detail = Some(
      format!(
        "partially completed DROP OWNED stages: {}",
        completed.join(", ")
      )
      .into(),
    );
  }
  err
}

/// Requires a superuser, or membership in the named role, for a role-wide
/// `REASSIGN OWNED` / `DROP OWNED` operation.
async fn require_role_membership<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: RoleId,
  target_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  if auth.is_superuser || role_id == target {
    return Ok(());
  }
  let member_li = engine
    .list_role_member_li(org_id, budget)
    .await
    .map_err(store_diag)?;
  let mut adj: HashMap<RoleId, Vec<RoleId>> = HashMap::default();
  for member in &member_li {
    adj
      .entry(member.member_id)
      .or_default()
      .push(member.role_id);
  }
  let mut visited = HashSet::default();
  visited.insert(role_id);
  let mut frontier = vec![role_id];
  while let Some(current) = frontier.pop() {
    if let Some(parent_li) = adj.get(&current) {
      for &parent in parent_li {
        if parent == target {
          return Ok(());
        }
        if visited.insert(parent) {
          frontier.push(parent);
        }
      }
    }
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied to reassign objects of role \"{target_name}\""),
  ))
}

async fn drop_owned_table_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let drop_target_li: Vec<(SchemaId, TableId, String)> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, embed)| old_id_li.contains(&embed.meta.owner))
      .map(|(name, embed)| (embed.meta.schema_id, embed.meta.table_id, name.to_owned()))
      .collect()
  };
  for (schema_id, table_id, table_name) in drop_target_li {
    // Detach children before their parent so no dangling partition route
    // survives the drop.
    let mut child_route_li = Vec::new();
    let mut stack = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine.tier2.is_partitioned(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_id,
      ) {
        stack.extend(engine.tier2.partition_child_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_id,
        ));
      }
      child_route_li.push(route);
    }
    for route in child_route_li {
      let child = {
        engine
          .catalog
          .dir
          .borrow()
          .table_by_id(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            TableId::new(route.table_id),
          )
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()))
      };
      if let Some((child_schema, child_name)) = child {
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await?;
    engine.tier2.drop_partition_scheme(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
    engine.tier2.detach_partition_child_parent(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    );
  }
  Ok(())
}

async fn drop_owned_view_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let view_li: Vec<(SchemaId, u32, String)> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::View,
          u64::from(entry.meta.view_id),
          entry.meta.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|entry| {
        (
          entry.meta.schema_id,
          entry.meta.view_id,
          entry.meta.name.to_string(),
        )
      })
      .collect()
  };
  if !cascade && !view_li.is_empty() {
    return Err(pg_error(
      "2BP01",
      "cannot drop owned objects because other objects depend on them",
    ));
  }
  for (schema_id, view_id, view_name) in view_li {
    catalog_store::delete_view_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      view_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let obj_id = u64::from(view_id);
    catalog_store::delete_obj_acl(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::View,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    catalog_store::delete_obj_owner(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::View,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    {
      let mut acl = engine.catalog.acl.borrow_mut();
      acl.drop_obj_acl(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::View,
        obj_id,
      );
      acl.drop_obj_owner(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::View,
        obj_id,
      );
    }
    engine.catalog.dir.borrow_mut().drop_view_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &view_name,
    );
  }
  Ok(())
}

async fn drop_owned_sequence_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let seq_li: Vec<(SchemaId, u32, String)> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .sequence_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Sequence,
          u64::from(entry.meta.pg_oid.get()),
          entry.meta.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|entry| {
        (
          entry.meta.schema_id,
          entry.meta.pg_oid.get(),
          entry.meta.name.to_string(),
        )
      })
      .collect()
  };
  for (schema_id, pg_oid, seq_name) in seq_li {
    catalog_store::delete_sequence_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      pg_oid,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let obj_id = u64::from(pg_oid);
    catalog_store::delete_obj_acl(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Sequence,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    catalog_store::delete_obj_owner(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Sequence,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    {
      let mut acl = engine.catalog.acl.borrow_mut();
      acl.drop_obj_acl(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::Sequence,
        obj_id,
      );
      acl.drop_obj_owner(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::Sequence,
        obj_id,
      );
    }
    engine.catalog.dir.borrow_mut().drop_sequence_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &seq_name,
    );
  }
  Ok(())
}

async fn drop_owned_enum_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let enum_li: Vec<(SchemaId, u32, String)> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|item| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Type,
          u64::from(item.pg_oid),
          item.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|item| (item.schema_id, item.pg_oid, item.name.to_string()))
      .collect()
  };
  for (schema_id, pg_oid, enum_name) in enum_li {
    let has_dep = engine
      .catalog
      .dir
      .borrow()
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .any(|(_, t)| {
        t.meta
          .column_li
          .iter()
          .any(|c| !c.dropped && c.enum_type_oid == Some(pg_oid))
      });
    if has_dep && !cascade {
      return Err(pg_error(
        "2BP01",
        "cannot drop owned objects because other objects depend on them",
      ));
    }
    if has_dep {
      continue;
    }
    catalog_store::delete_enum_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      pg_oid,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let obj_id = u64::from(pg_oid);
    catalog_store::delete_obj_acl(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Type,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    catalog_store::delete_obj_owner(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Type,
      obj_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    {
      let mut acl = engine.catalog.acl.borrow_mut();
      acl.drop_obj_acl(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::Type,
        obj_id,
      );
      acl.drop_obj_owner(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        ObjAclKind::Type,
        obj_id,
      );
    }
    engine.catalog.dir.borrow_mut().drop_enum_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &enum_name,
    );
  }
  Ok(())
}

async fn drop_owned_schema_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .filter(|schema| old_id_li.contains(&schema.owner_role_id) && schema.name.as_str() != "public")
    .cloned()
    .collect();
  for schema in schema_li {
    let empty = {
      let dir = engine.catalog.dir.borrow();
      !dir
        .table_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        )
        .any(|(_, embed)| embed.meta.schema_id == schema.schema_id)
        && !dir
          .view_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
          .any(|entry| entry.meta.schema_id == schema.schema_id)
        && !dir
          .sequence_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
          .any(|entry| entry.meta.schema_id == schema.schema_id)
    };
    if !empty {
      if !cascade {
        return Err(pg_error(
          "2BP01",
          format!(
            "cannot drop schema \"{}\" because other objects depend on it",
            schema.name
          ),
        ));
      }
      continue;
    }
    engine
      .catalog
      .kv
      .delete_schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema.schema_id,
        budget,
      )
      .await
      .map_err(store_diag)?;
    engine.tier2.drop_schema_routine_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema.schema_id,
    );
    engine.catalog.dir.borrow_mut().drop_schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema.name.as_str(),
    );
  }
  Ok(())
}

async fn reassign_schema_and_table_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let view_id_li: Vec<u64> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::View,
          u64::from(entry.meta.view_id),
          entry.meta.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|entry| u64::from(entry.meta.view_id))
      .collect()
  };
  for obj_id in view_id_li {
    persist_non_table_owner(engine, auth, ObjAclKind::View, obj_id, new_owner, budget).await?;
  }
  let seq_id_li: Vec<u64> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .sequence_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Sequence,
          u64::from(entry.meta.pg_oid.get()),
          entry.meta.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|entry| u64::from(entry.meta.pg_oid.get()))
      .collect()
  };
  for obj_id in seq_id_li {
    persist_non_table_owner(
      engine,
      auth,
      ObjAclKind::Sequence,
      obj_id,
      new_owner,
      budget,
    )
    .await?;
  }
  let enum_id_li: Vec<u64> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|item| {
        effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Type,
          u64::from(item.pg_oid),
          item.schema_id,
        )
        .is_some_and(|owner| old_id_li.contains(&owner))
      })
      .map(|item| u64::from(item.pg_oid))
      .collect()
  };
  for obj_id in enum_id_li {
    persist_non_table_owner(engine, auth, ObjAclKind::Type, obj_id, new_owner, budget).await?;
  }
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .filter(|schema| old_id_li.contains(&schema.owner_role_id))
    .cloned()
    .collect();
  for mut schema in schema_li {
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
  }
  let table_li: Vec<EmbedTable> = engine
    .catalog
    .dir
    .borrow()
    .table_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .filter(|(_, embed)| old_id_li.contains(&embed.meta.owner))
    .map(|(_, embed)| embed.clone())
    .collect();
  for mut embed in table_li {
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
      embed.meta.schema_id,
      embed.meta.name.as_str(),
    ) {
      slot.meta = embed.meta;
    }
  }
  Ok(())
}

/// Collects role names from identifier nodes.
fn role_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .filter(|name| !name.is_empty())
    .collect()
}
