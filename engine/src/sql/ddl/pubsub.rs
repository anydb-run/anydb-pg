//! Publication and subscription DDL.

use anydb_kv::KvClient;

use super::{
  context::DdlCtx,
  parse_util::{
    apply_subscription_opt, collect_ident_list, collect_pub_table_name_li, node_list_name,
    reject_publication_clause,
  },
  prelude::*,
};

/// Creates one publication row and registers it in the directory.
pub(super) async fn exec_create_publication<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &PublicationDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  reject_publication_clause(def.schema_li, def.except_li, def.option_li)?;
  let table_name_li = collect_pub_table_name_li(arena, def.table_li)?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .has_publication(auth.org_id, auth.db_id, &name);
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Publication,
        (auth.org_id, auth.db_id, DEFAULT_SCHEMA_ID),
        &name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    return Err(pg_error(
      "42710",
      format!("publication \"{name}\" already exists"),
    ));
  }
  let existing_oid = engine
    .catalog
    .dir
    .borrow()
    .publication_li(auth.org_id, auth.db_id)
    .find(|p| p.name == name)
    .map(|p| p.pg_oid)
    .filter(|oid| *oid != 0);
  let pg_oid = match existing_oid {
    Some(oid) => oid,
    None => pinned(|| engine.alloc_oid(auth.org_id, auth.db_id, budget))
      .await
      .map_err(store_diag)?,
  };
  let entry = PublicationEntry {
    pg_oid,
    name,
    all_table: def.all_relation,
    table_name_li,
  };
  pinned(|| {
    catalog_store::persist_publication_row(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
      &entry,
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_publication(auth.org_id, auth.db_id, entry);
  Ok(())
}

/// Creates one subscription row, registers it and starts its worker.
pub(super) async fn exec_create_subscription<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  engine_rc: Option<Rc<EngineCtx<B>>>,
  def: &SubscriptionDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    budget,
    ..
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .has_subscription(auth.org_id, auth.db_id, &name);
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Subscription,
        (auth.org_id, auth.db_id, DEFAULT_SCHEMA_ID),
        &name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    return Err(pg_error(
      "42710",
      format!("subscription \"{name}\" already exists"),
    ));
  }
  let pg_oid = pinned(|| engine.alloc_oid(auth.org_id, auth.db_id, budget))
    .await
    .map_err(store_diag)?;
  let conninfo = def
    .conninfo
    .map(|expr| {
      arena
        .expr(expr)
        .span()
        .slice(sql)
        .trim_matches('\'')
        .replace("''", "'")
    })
    .unwrap_or_default();
  let pub_li = collect_ident_list(arena, def.publication_li);
  let mut entry = SubscriptionEntry {
    pg_oid,
    slot_name: name.clone(),
    name,
    conninfo,
    pub_li,
    enabled: true,
    binary: false,
    copy_data: true,
    create_slot: true,
  };
  apply_subscription_opt(arena, def.option_li, &mut entry)?;
  pinned(|| {
    catalog_store::persist_subscription_row(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
      &entry,
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_subscription(auth.org_id, auth.db_id, entry.clone());
  engine.bump_catalog_epoch(auth.org_id, auth.db_id, None);
  engine.launch_subscription(engine_rc.clone(), auth, &entry);
  Ok(())
}

/// Applies one `ALTER PUBLICATION` action to the stored row.
pub(super) async fn exec_alter_publication<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &AlterPublication,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  reject_publication_clause(def.schema_li, def.except_li, def.option_li)?;
  let table_li = collect_pub_table_name_li(arena, def.table_li)?;
  // Build the target row on a clone; storage commits before any in-memory
  // directory mutation.
  let persisted = {
    let dir = engine.catalog.dir.borrow();
    let found = dir
      .publication_li(auth.org_id, auth.db_id)
      .find(|p| p.name == name)
      .cloned();
    found.map(|mut updated| {
      match def.action {
        PublicationAction::AddTable => {
          for t in table_li {
            if !updated.table_name_li.contains(&t) {
              updated.table_name_li.push(t);
            }
          }
        }
        PublicationAction::SetTable => {
          updated.all_table = def.all_relation;
          updated.table_name_li = table_li;
        }
        PublicationAction::DropTable => {
          updated.table_name_li.retain(|t| !table_li.contains(t));
        }
        PublicationAction::Rename => {
          if let Some(new_node) = def.new_name
            && let Ok(new_name) = node_list_name(arena, new_node)
          {
            updated.name = new_name;
          }
        }
        _ => {}
      }
      updated
    })
  };
  if let Some(entry) = persisted {
    pinned(|| {
      catalog_store::persist_publication_row(
        &engine.catalog.kv,
        auth.org_id,
        auth.db_id,
        &entry,
        budget,
      )
    })
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if entry.name != name {
      dir.drop_publication(auth.org_id, auth.db_id, &name);
    }
    dir.insert_publication(auth.org_id, auth.db_id, entry);
  }
  Ok(())
}

/// Applies one `ALTER SUBSCRIPTION` action to the stored row and its worker.
pub(super) async fn exec_alter_subscription<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  engine_rc: Option<Rc<EngineCtx<B>>>,
  def: &AlterSubscription,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    budget,
    ..
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  if matches!(def.action, SubscriptionAction::Rename)
    && let Some(new_node) = def.new_name
  {
    let new_name = node_list_name(arena, new_node)?;
    let dir = engine.catalog.dir.borrow();
    if new_name != name && dir.has_subscription(auth.org_id, auth.db_id, &new_name) {
      return Err(pg_error(
        "42710",
        format!("subscription \"{new_name}\" already exists"),
      ));
    }
  }
  // Build the target row on a clone; storage commits before any in-memory
  // directory mutation.
  let updated_entry = {
    let dir = engine.catalog.dir.borrow();
    let Some(mut entry) = dir
      .subscription_li(auth.org_id, auth.db_id)
      .find(|entry| entry.name == name)
      .cloned()
    else {
      return Ok(());
    };
    match def.action {
      SubscriptionAction::Enable => entry.enabled = true,
      SubscriptionAction::Disable => entry.enabled = false,
      SubscriptionAction::SetPublication => {
        entry.pub_li = collect_ident_list(arena, def.publication_li);
        apply_subscription_opt(arena, def.option_li, &mut entry)?;
      }
      SubscriptionAction::Connection => {
        if let Some(expr) = def.conninfo {
          entry.conninfo = arena
            .expr(expr)
            .span()
            .slice(sql)
            .trim_matches('\'')
            .replace("''", "'");
        }
      }
      SubscriptionAction::SetOption => {
        apply_subscription_opt(arena, def.option_li, &mut entry)?;
      }
      SubscriptionAction::RefreshPublication => {
        apply_subscription_opt(arena, def.option_li, &mut entry)?;
      }
      SubscriptionAction::Rename => {
        if let Some(new_node) = def.new_name
          && let Ok(new_name) = node_list_name(arena, new_node)
        {
          entry.name = new_name;
        }
      }
      _ => {}
    }
    Some(entry)
  };
  if let Some(entry) = updated_entry {
    pinned(|| {
      catalog_store::persist_subscription_row(
        &engine.catalog.kv,
        auth.org_id,
        auth.db_id,
        &entry,
        budget,
      )
    })
    .await
    .map_err(store_diag)?;
    {
      let mut dir = engine.catalog.dir.borrow_mut();
      if entry.name != name {
        dir.drop_subscription(auth.org_id, auth.db_id, &name);
      }
      dir.insert_subscription(auth.org_id, auth.db_id, entry.clone());
    }
    engine.bump_catalog_epoch(auth.org_id, auth.db_id, None);
    if entry.name != name {
      engine.rename_subscription_abort(auth.org_id, auth.db_id, &name, &entry.name);
    }
    match def.action {
      SubscriptionAction::Disable => {
        engine.stop_subscription(auth.org_id, auth.db_id, &entry.name);
      }
      SubscriptionAction::Enable
      | SubscriptionAction::SetPublication
      | SubscriptionAction::Connection
      | SubscriptionAction::SetOption => {
        if entry.enabled {
          engine.launch_subscription(engine_rc.clone(), auth, &entry);
        } else {
          engine.stop_subscription(auth.org_id, auth.db_id, &entry.name);
        }
      }
      _ => {}
    }
  }
  Ok(())
}
