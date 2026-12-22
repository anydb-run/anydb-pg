//! Schema and enum type DDL.

use anydb_kv_spi::KvStore;
use anydb_pg_parser::AlterActionDetail;

use super::{
  acl_check::caller_effective_role_id_li,
  acl_object::{effective_obj_owner, require_db_create, require_schema_create_acl},
  acl_owner_to::{
    AlterObjOwnerTarget, exec_alter_obj_owner, persist_non_table_owner, purge_obj_acl_and_owner,
    require_object_owner,
  },
  context::{
    DdlCtx, check_schema_name, node_list_part_li, resolve_create_schema, resolve_object_schema,
  },
  db_clone::resolve_role_by_name,
  extension_drop::drop_extension_scope,
  parse_util::node_list_name,
  prelude::*,
  storage::{drop_one_table_in, stage_partition_detach},
};
use crate::engine::ObjAclKind;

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
    (node_list_name(arena, def.name)?, auth.role_id)
  } else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "missing schema name"));
  };
  check_schema_name(&name)?;
  require_db_create(engine, auth, budget).await?;
  if owner_role_id != auth.role_id && auth.scope == RoleScope::DatabaseScoped {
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
    .schema(auth.org_id, auth.db_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .schema_exists_by_name(auth.org_id, auth.db_id, &name, budget)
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
    db_id: auth.db_id,
    name: LocalHipStr::from(name.as_str()),
    owner_role_id,
  };
  catalog_store::persist_schema_row(&engine.catalog.kv, auth.org_id, &schema, budget)
    .await
    .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_schema(auth.org_id, schema);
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
    return Ok((auth.role_id, auth.role_name.to_string()));
  }
  let role = resolve_role_by_name(engine, auth.org_id, target, budget).await?;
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
    .enum_in(auth.org_id, auth.db_id, schema_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Enum,
        (auth.org_id, auth.db_id, schema_id),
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
    .alloc_oid(auth.org_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let array_oid = engine
    .alloc_oid(auth.org_id, auth.db_id, budget)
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
      .alloc_oid(auth.org_id, auth.db_id, budget)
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
  catalog_store::persist_enum_row(&engine.catalog.kv, auth.org_id, auth.db_id, &item, budget)
    .await
    .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_enum(auth.org_id, auth.db_id, item);
  persist_non_table_owner(
    engine,
    auth,
    ObjAclKind::Type,
    u64::from(pg_oid),
    auth.role_id,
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
        .enum_in(auth.org_id, auth.db_id, schema_id, name)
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
    .enum_in(auth.org_id, auth.db_id, schema_id, &type_name)
    .cloned()
  else {
    return Ok(());
  };
  let type_owner = effective_obj_owner(
    engine,
    auth.org_id,
    auth.db_id,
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
          .alloc_oid(auth.org_id, auth.db_id, budget)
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
      .enum_in(auth.org_id, auth.db_id, schema_id, &new_name)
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
    catalog_store::persist_enum_row(&engine.catalog.kv, auth.org_id, auth.db_id, &item, budget)
      .await
      .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if active_name != type_name {
      dir.drop_enum_in(auth.org_id, auth.db_id, schema_id, &type_name);
    }
    dir.insert_enum(auth.org_id, auth.db_id, item);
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
    let Some(schema) = dir.schema(auth.org_id, auth.db_id, name).cloned() else {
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
      .table_li(auth.org_id, auth.db_id)
      .filter(|(_, table)| table.meta.schema_id == schema_id)
      .map(|(table_name, table)| (table.meta.table_id, table_name.to_owned()))
      .collect();
    let view_li: Vec<(String, u64)> = dir
      .view_li(auth.org_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| (entry.meta.name.to_string(), u64::from(entry.meta.view_id)))
      .collect();
    let sequence_li: Vec<(String, u64)> = dir
      .sequence_li(auth.org_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| {
        (
          entry.meta.name.to_string(),
          u64::from(entry.meta.pg_oid.get()),
        )
      })
      .collect();
    let enum_li: Vec<(String, u64)> = dir
      .enum_li(auth.org_id, auth.db_id)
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
  let routine_meta_li = engine
    .tier2
    .routine_meta_li_for_schema(auth.org_id, auth.db_id, schema_id);
  let ext_li = engine
    .plugin
    .host
    .ext_li_in_schema(auth.org_id, auth.db_id, schema_id);
  let c_func_li = engine
    .plugin
    .host
    .c_func_li_in_schema(auth.org_id, auth.db_id, schema_id);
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
    let mut stack = engine
      .tier2
      .partition_child_li(auth.org_id, auth.db_id, *table_id);
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine
        .tier2
        .is_partitioned(auth.org_id, auth.db_id, child_id)
      {
        stack.extend(
          engine
            .tier2
            .partition_child_li(auth.org_id, auth.db_id, child_id),
        );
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
        .table_by_id(auth.org_id, auth.db_id, child_id)
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        stage_partition_detach(engine, auth, child_id, budget).await?;
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    engine
      .tier2
      .drop_partition_scheme(auth.org_id, auth.db_id, *table_id);
    engine
      .tier2
      .detach_partition_child_parent(auth.org_id, auth.db_id, *table_id);
  }
  // Commit the schema-row and owned-object deletion before mutating in-memory
  // directory state.
  engine
    .catalog
    .kv
    .delete_schema(auth.org_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  engine
    .tier2
    .drop_schema_routine_li(auth.org_id, auth.db_id, schema_id);
  for (ext_name, _) in ext_li {
    drop_extension_scope(engine, auth, plugin_txn, &ext_name, false, budget).await?;
  }
  let scope = engine.plugin_scope(auth.org_id, auth.db_id);
  for (func_name, _) in c_func_li {
    if !engine
      .plugin
      .host
      .other_db_c_func_reference(auth.org_id, auth.db_id, &func_name)
    {
      engine.plugin.host.remove_c_func(scope, &func_name);
    }
    let _ = engine
      .plugin
      .host
      .take_c_func_meta(auth.org_id, auth.db_id, &func_name);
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
      dir.drop_view_in(auth.org_id, auth.db_id, schema_id, view_name);
    }
    for (sequence_name, _) in &sequence_li {
      dir.drop_sequence_in(auth.org_id, auth.db_id, schema_id, sequence_name);
    }
    for (enum_name, _) in &enum_li {
      dir.drop_enum_in(auth.org_id, auth.db_id, schema_id, enum_name);
    }
    dir.drop_schema(auth.org_id, auth.db_id, name);
  }
  Ok(())
}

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
      .enum_in(auth.org_id, auth.db_id, schema_id, name)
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
      .enum_in(auth.org_id, auth.db_id, schema_id, &type_name)
      .cloned()
    else {
      return Ok(());
    };
    let type_owner = effective_obj_owner(
      engine,
      auth.org_id,
      auth.db_id,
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
      .table_li(auth.org_id, auth.db_id)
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
      if let Some(table) = dir.table_in(auth.org_id, auth.db_id, *table_schema, table_name) {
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
    let part_entry =
      engine
        .tier2
        .part_snapshot_for_table(auth.org_id, auth.db_id, meta.table_id.get());
    engine
      .persist_table_meta_with_part(auth.org_id, auth.db_id, meta, part_entry.as_ref(), budget)
      .await
      .map_err(store_diag)?;
  }
  catalog_store::delete_enum_row(
    &engine.catalog.kv,
    auth.org_id,
    auth.db_id,
    schema_id,
    item_pg_oid,
    budget,
  )
  .await
  .map_err(store_diag)?;
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for meta in updated_li {
      if let Some(embed) =
        dir.table_mut_in(auth.org_id, auth.db_id, meta.schema_id, meta.name.as_str())
      {
        embed.meta = meta;
      }
    }
    dir.drop_enum_in(auth.org_id, auth.db_id, schema_id, &type_name);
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
