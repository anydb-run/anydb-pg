//! Schema and enum type DDL.

use anydb_base::DatabaseId;
use anydb_pg_parser::AlterActionDetail;
use anydb_spi_kv::KvStore;

use super::{
  acl_check::caller_effective_role_id_li,
  acl_object::{effective_obj_owner, require_db_create, require_schema_create_acl},
  acl_owner_to::{
    AlterObjOwnerTarget, exec_alter_obj_owner, persist_non_table_owner, purge_obj_acl_and_owner,
    require_object_owner,
  },
  context::{
    DdlCtx, PluginDdl, check_schema_name, node_list_part_li, resolve_create_schema,
    resolve_object_schema,
  },
  db_clone::resolve_role_by_name,
  extension_drop::drop_extension_scope,
  parse_util::node_list_name,
  prelude::*,
  storage::{drop_one_table_in, stage_partition_detach},
};
use crate::engine::{ObjAclKind, OrgId, RoleId};

#[inline(never)]
pub(super) async fn exec_create_schema<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &SchemaDef,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let has_name = !arena.list_slice(def.name).is_empty();
  let has_auth = !arena.list_slice(def.authorization).is_empty();
  let (name, owner_role_id) = if has_auth {
    let auth_name = node_list_name(arena, def.authorization)?;
    let (owner_id, owner_name) = resolve_schema_owner(engine, auth, &auth_name, budget).await?;
    let name = if has_name {
      node_list_name(arena, def.name)?
    } else {
      owner_name
    };
    (name, owner_id)
  } else if has_name {
    (
      node_list_name(arena, def.name)?,
      RoleId::new(auth.principal_id.get()),
    )
  } else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing schema name"));
  };
  check_schema_name(&name)?;
  require_db_create(engine, auth, budget).await?;
  let role_id = RoleId::new(auth.principal_id.get());
  if owner_role_id != role_id && !auth.is_superuser && !auth.is_system {
    let caller_li = caller_effective_role_id_li(engine, auth, budget).await;
    if !caller_li.contains(&owner_role_id) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to create schema for role \"{}\"", name),
      ));
    }
  }
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &name,
    )
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .schema_exists_by_name(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P06",
      format!("schema \"{name}\" already exists"),
    ));
  }
  let schema_id = engine.alloc_schema_id(budget).await.map_err(store_diag)?;
  let schema = SchemaMeta {
    schema_id,
    db_id: DatabaseId::new(auth.db_id.get()),
    name: LocalHipStr::from(name.as_str()),
    owner_role_id,
  };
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

/// Resolves the `AUTHORIZATION` target role and returns `(role_id, role_name)`.
async fn resolve_schema_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<(RoleId, String)> {
  if target.eq_ignore_ascii_case("current_user")
    || target.eq_ignore_ascii_case("current_role")
    || target.eq_ignore_ascii_case("session_user")
  {
    return Ok((
      RoleId::new(auth.principal_id.get()),
      auth.principal_name.to_string(),
    ));
  }
  let role = resolve_role_by_name(engine, OrgId::new(auth.tenant_id.get()), target, budget).await?;
  Ok((role.role_id, role.name.to_string()))
}

pub(super) fn enum_label_text(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  let Node::Expr(expr) = arena.node(id) else {
    return None;
  };
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.to_string()),
    _ => None,
  }
}

#[inline(never)]
pub(super) async fn exec_create_enum<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &TypeDef,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let parts = node_list_part_li(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  require_schema_create_acl(engine, auth, schema_id, budget).await?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .enum_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &name,
    )
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Enum,
        (
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
        ),
        &name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error("42710", format!("type \"{name}\" already exists")));
  }
  let pg_oid = engine
    .alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let array_oid = engine
    .alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let mut label_li = Vec::new();
  for &element_id in arena.list_slice(def.element_li) {
    let Some(label) = enum_label_text(arena, element_id) else {
      continue;
    };
    if label_li
      .iter()
      .any(|item: &EnumLabelMeta| item.name.as_str() == label)
    {
      return Err(pg_error(
        "42710",
        format!("enum label \"{label}\" already exists"),
      ));
    }
    let label_oid = engine
      .alloc_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(store_diag)?;
    label_li.push(EnumLabelMeta {
      name: LocalHipStr::from(label.as_str()),
      pg_oid: label_oid,
      sort_order: label_li.len() as f32 + 1.0,
    });
  }
  let item = EnumTypeMeta {
    pg_oid,
    array_oid,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    label_li,
  };
  catalog_store::persist_enum_row(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &item,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_enum(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    item,
  );
  persist_non_table_owner(
    engine,
    auth,
    ObjAclKind::Type,
    u64::from(pg_oid),
    RoleId::new(auth.principal_id.get()),
    budget,
  )
  .await?;
  Ok(())
}

#[inline(never)]
pub(super) async fn exec_alter_type<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  tbl: &AlterTable,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let parts = node_list_part_li(arena, tbl.name);
  let (schema_id, type_name) =
    resolve_object_schema(engine, auth, &parts, search_li, |schema_id, name| {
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
    })
    .ok_or_else(|| {
      PgDiag::new(
        "42704",
        format!(
          "type \"{}\" does not exist",
          parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut item) = engine
    .catalog
    .dir
    .borrow()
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
  let mut active_name = type_name.clone();
  let mut renamed_to = None;
  let mut changed = false;
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    match &action.detail {
      AlterActionDetail::AddEnumValue {
        if_not_exists,
        label,
        anchor,
      } => {
        let Some(label_text) = label.and_then(|id| enum_label_text(arena, id.node())) else {
          continue;
        };
        if item.has_label(&label_text) {
          if *if_not_exists {
            continue;
          }
          return Err(pg_error(
            "42710",
            format!("enum label \"{label_text}\" already exists"),
          ));
        }
        let label_oid = engine
          .alloc_oid(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            budget,
          )
          .await
          .map_err(store_diag)?;
        item.push_label(&label_text, label_oid);
        if let Some(pos_anchor) = anchor {
          let anchor_text = pos_anchor
            .label
            .and_then(|id| enum_label_text(arena, id.node()))
            .unwrap_or_default();
          let Some(slot) = item
            .label_li
            .iter()
            .position(|entry| entry.name.as_str() == anchor_text)
          else {
            return Err(pg_error(
              "22023",
              format!("enum label \"{anchor_text}\" does not exist"),
            ));
          };
          let moved = item
            .label_li
            .pop()
            .ok_or_else(|| internal("enum label insertion lost its label"))?;
          let at = if pos_anchor.after { slot + 1 } else { slot };
          item.label_li.insert(at, moved);
          item.renumber();
        }
        changed = true;
      }
      AlterActionDetail::RenameEnumValue { old, new } => {
        let Some(old_text) = old.and_then(|id| enum_label_text(arena, id.node())) else {
          continue;
        };
        let Some(new_text) = new.and_then(|id| enum_label_text(arena, id.node())) else {
          continue;
        };
        if !item.has_label(&old_text) {
          return Err(pg_error(
            "42704",
            format!("enum label \"{old_text}\" does not exist"),
          ));
        }
        if item.has_label(&new_text) {
          return Err(pg_error(
            "42710",
            format!("enum label \"{new_text}\" already exists"),
          ));
        }
        for label in &mut item.label_li {
          if label.name.as_str() == old_text {
            label.name = LocalHipStr::from(new_text.as_str());
          }
        }
        changed = true;
      }
      AlterActionDetail::Owner(role_li) => {
        let owner_name = node_list_name(arena, *role_li)?;
        exec_alter_obj_owner(
          engine,
          auth,
          AlterObjOwnerTarget {
            kind: ObjAclKind::Type,
            obj_id: u64::from(item.pg_oid),
            schema_id,
            name: &active_name,
            backing_table: None,
          },
          &owner_name,
          budget,
        )
        .await?;
      }
      AlterActionDetail::None if action.kind == AlterActionKind::Rename => {
        let tail = action.tail.trim();
        let after_to = tail
          .get(..2)
          .filter(|kw| kw.eq_ignore_ascii_case("to"))
          .and_then(|_| tail.get(2..))
          .map(str::trim)
          .unwrap_or(tail);
        let new_name = if let Some(inner) = after_to
          .strip_prefix('\'')
          .and_then(|rest| rest.strip_suffix('\''))
        {
          inner.replace("''", "'")
        } else {
          clean_ident(after_to)
        };
        if !new_name.is_empty() {
          renamed_to = Some(new_name);
        }
      }
      _ => {}
    }
  }
  if let Some(new_name) = renamed_to {
    if engine
      .catalog
      .dir
      .borrow()
      .enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &new_name,
      )
      .is_some()
    {
      return Err(pg_error(
        "42710",
        format!("type \"{new_name}\" already exists"),
      ));
    }
    item.name = LocalHipStr::from(new_name.as_str());
    active_name = new_name;
    changed = true;
  }
  if changed {
    // Persist the staged row first; only then mutate the directory.
    catalog_store::persist_enum_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &item,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if active_name != type_name {
      dir.drop_enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &type_name,
      );
    }
    dir.insert_enum(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      item,
    );
  }
  let _ = active_name;
  Ok(())
}

#[inline(never)]
pub(super) async fn drop_schema<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  stmt: &DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if check_schema_name(name).is_err() {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because it is required by the database system"),
    ));
  }
  if name.eq_ignore_ascii_case("public") {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "cannot drop schema public because it is required by the database system",
    ));
  }
  let (schema_id, schema_owner, table_li, view_li, sequence_li, enum_li) = {
    let dir = engine.catalog.dir.borrow();
    let Some(schema) = dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        name,
      )
      .cloned()
    else {
      if stmt.if_exists {
        return Ok(());
      }
      return Err(pg_error(
        "3F000",
        format!("schema \"{name}\" does not exist"),
      ));
    };
    let schema_id = schema.schema_id;
    if schema_id == DEFAULT_SCHEMA_ID {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "cannot drop schema public because it is required by the database system",
      ));
    }
    let table_li: Vec<(TableId, String)> = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, table)| table.meta.schema_id == schema_id)
      .map(|(table_name, table)| (table.meta.table_id, table_name.to_owned()))
      .collect();
    let view_li: Vec<(String, u64)> = dir
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| (entry.meta.name.to_string(), u64::from(entry.meta.view_id)))
      .collect();
    let sequence_li: Vec<(String, u64)> = dir
      .sequence_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| {
        (
          entry.meta.name.to_string(),
          u64::from(entry.meta.pg_oid.get()),
        )
      })
      .collect();
    let enum_li: Vec<(String, u64)> = dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|item| item.schema_id == schema_id)
      .map(|item| (item.name.to_string(), u64::from(item.pg_oid)))
      .collect();
    (
      schema_id,
      schema.owner_role_id,
      table_li,
      view_li,
      sequence_li,
      enum_li,
    )
  };
  require_object_owner(auth, schema_owner, name)?;
  let routine_meta_li = engine.tier2.routine_meta_li_for_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let ext_li = engine.plugin.host.ext_li_in_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let c_func_li = engine.plugin.host.c_func_li_in_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let non_empty = !table_li.is_empty()
    || !view_li.is_empty()
    || !sequence_li.is_empty()
    || !enum_li.is_empty()
    || !routine_meta_li.is_empty()
    || !ext_li.is_empty()
    || !c_func_li.is_empty();
  if non_empty && stmt.behavior != Some(DropBehavior::Cascade) {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because other objects depend on it"),
    ));
  }
  for (table_id, table_name) in &table_li {
    // Resolve descendants by logical table id so a child in another schema is
    // dropped by its exact qualified name.
    let mut child_route_li = Vec::new();
    let mut stack = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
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
    stage_partition_detach(engine, auth, *table_id, budget).await?;
    let _ = drop_one_table_in(engine, auth, schema_id, table_name, budget).await?;
    for route in child_route_li {
      let child_id = TableId::new(route.table_id);
      let child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_id,
        )
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        stage_partition_detach(engine, auth, child_id, budget).await?;
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    engine.tier2.drop_partition_scheme(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
    );
    engine.tier2.detach_partition_child_parent(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
    );
  }
  // Commit the schema-row and owned-object deletion before mutating in-memory
  // directory state.
  engine
    .catalog
    .kv
    .delete_schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.tier2.drop_schema_routine_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  for (ext_name, _) in ext_li {
    let plugin = PluginDdl {
      engine,
      auth,
      txn: plugin_txn,
      budget,
    };
    drop_extension_scope(plugin, None, &ext_name, false).await?;
  }
  let scope = engine.plugin_scope(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  );
  for (func_name, _) in c_func_li {
    if !engine.plugin.host.other_db_c_func_reference(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &func_name,
    ) {
      engine.plugin.host.remove_c_func(scope, &func_name);
    }
    let _ = engine.plugin.host.take_c_func_meta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &func_name,
    );
  }
  if plugin_txn.is_none() {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
  }
  for (_, obj_id) in &view_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::View, *obj_id, budget).await;
  }
  for (_, obj_id) in &sequence_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::Sequence, *obj_id, budget).await;
  }
  for (_, obj_id) in &enum_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::Type, *obj_id, budget).await;
  }
  purge_obj_acl_and_owner(engine, auth, ObjAclKind::Schema, schema_id.get(), budget).await;
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for (view_name, _) in &view_li {
      dir.drop_view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        view_name,
      );
    }
    for (sequence_name, _) in &sequence_li {
      dir.drop_sequence_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        sequence_name,
      );
    }
    for (enum_name, _) in &enum_li {
      dir.drop_enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        enum_name,
      );
    }
    dir.drop_schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      name,
    );
  }
  Ok(())
}

pub(super) use super::enum_type::drop_enum_type;
