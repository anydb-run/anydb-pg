//! Publication and subscription DDL.

use anydb_base::DatabaseId;
use anydb_pg_proto::PgOutputVersion;
use anydb_pg_repl::{PgReplSubscriber, SubscriberCfg};
use anydb_spi_kv::KvStore;

use super::{
  context::DdlCtx,
  parse_util::{
    apply_subscription_opt, collect_ident_list, collect_pub_table_name_li, node_list_name,
    reject_publication_clause,
  },
  prelude::*,
};
use crate::engine::{
  OrgId, SubTablePhase, SubTableSyncState, SubscriptionSyncState, subscription_state_key,
};

/// Creates one publication row and registers it in the directory.
pub(super) async fn exec_create_publication<B: KvStore + Clone + 'static>(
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
  let exists_in_dir = engine.catalog.dir.borrow().has_publication(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &name,
  );
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Publication,
        (
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          DEFAULT_SCHEMA_ID,
        ),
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
    .publication_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .find(|p| p.name == name)
    .map(|p| p.pg_oid)
    .filter(|oid| *oid != 0);
  let pg_oid = match existing_oid {
    Some(oid) => oid,
    None => pinned(|| {
      engine.alloc_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
    })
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
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &entry,
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_publication(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    entry,
  );
  Ok(())
}

/// Creates one subscription row, registers it and starts its worker.
pub(super) async fn exec_create_subscription<B: KvStore + Clone + 'static>(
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
  let exists_in_dir = engine.catalog.dir.borrow().has_subscription(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &name,
  );
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .meta_object_exists_by_name(
        MetaKind::Subscription,
        (
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          DEFAULT_SCHEMA_ID,
        ),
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
  let pg_oid = pinned(|| {
    engine.alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
  })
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
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &entry,
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_subscription(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    entry.clone(),
  );
  engine.bump_catalog_epoch(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    None,
  );
  engine.launch_subscription(engine_rc.clone(), auth, &entry);
  Ok(())
}

/// Applies one `ALTER PUBLICATION` action to the stored row.
pub(super) async fn exec_alter_publication<B: KvStore + Clone + 'static>(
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
      .publication_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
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
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &entry,
        budget,
      )
    })
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if entry.name != name {
      dir.drop_publication(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &name,
      );
    }
    dir.insert_publication(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      entry,
    );
  }
  Ok(())
}

/// Raw key of one subscription table's durable initial-copy row cursor.
fn copy_cursor_key(sync_key: &[u8], schema: &str, table: &str) -> Vec<u8> {
  let mut key = Vec::with_capacity(sync_key.len() + 4 + 8 + schema.len() + table.len());
  key.extend_from_slice(sync_key);
  key.extend_from_slice(b"copy");
  let schema_len = u32::try_from(schema.len()).unwrap_or(u32::MAX);
  key.extend_from_slice(&schema_len.to_be_bytes());
  key.extend_from_slice(schema.as_bytes());
  let table_len = u32::try_from(table.len()).unwrap_or(u32::MAX);
  key.extend_from_slice(&table_len.to_be_bytes());
  key.extend_from_slice(table.as_bytes());
  key
}

/// Fetches the publisher relation list and reconciles the subscription sync row.
async fn refresh_subscription_relation<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  entry: &SubscriptionEntry,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let spec = crate::parse_conninfo(&entry.conninfo)
    .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err))?;
  let mut cfg = SubscriberCfg::new(
    &spec.host,
    spec.port,
    &spec.user,
    &spec.database,
    &spec.password,
    &entry.slot_name,
  );
  cfg.ssl_mode = spec.ssl_mode;
  cfg.application_name = spec.application_name;
  cfg.proto_version = PgOutputVersion::V4;
  cfg.publication_li = entry.pub_li.clone();
  cfg.binary = entry.binary;
  let mut sub = PgReplSubscriber::connect(cfg).await.map_err(store_diag)?;
  let published_li = sub
    .discover_publication_table_li()
    .await
    .map_err(store_diag)?;
  let published: Vec<(String, String)> = published_li
    .into_iter()
    .map(|table| (table.schema, table.table))
    .collect();
  engine
    .stop_subscription_and_wait(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &entry.name,
      budget,
    )
    .await
    .map_err(store_diag)?;
  let sync_key = subscription_state_key(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    entry.pg_oid,
  );
  let raw = engine
    .catalog
    .kv
    .get_raw(&sync_key, budget)
    .await
    .map_err(store_diag)?;
  let mut state = match raw {
    Some(raw) => SubscriptionSyncState::decode(&raw).map_err(internal)?,
    None => SubscriptionSyncState::default(),
  };
  let mut delete_key_li = Vec::new();
  state.table_li.retain(|old| {
    let keep = published
      .iter()
      .any(|(schema, table)| schema == &old.schema && table == &old.table);
    if !keep {
      delete_key_li.push(copy_cursor_key(&sync_key, &old.schema, &old.table));
    }
    keep
  });
  let mut new_copy_li = Vec::new();
  for (schema, table) in &published {
    if state
      .table_li
      .iter()
      .any(|old| old.schema == *schema && old.table == *table)
    {
      continue;
    }
    let phase = if entry.copy_data {
      new_copy_li.push((schema.clone(), table.clone()));
      SubTablePhase::Init
    } else {
      SubTablePhase::Ready
    };
    state.table_li.push(SubTableSyncState {
      schema: schema.clone(),
      table: table.clone(),
      phase,
    });
  }
  // Preserve order stable across refreshes for the same publisher list.
  state.table_li.sort_by(|left, right| {
    left
      .schema
      .cmp(&right.schema)
      .then_with(|| left.table.cmp(&right.table))
  });
  if !delete_key_li.is_empty() {
    engine
      .catalog
      .kv
      .delete_raw_li(&delete_key_li, budget)
      .await
      .map_err(store_diag)?;
  }
  for (schema, table) in new_copy_li {
    let key = copy_cursor_key(&sync_key, &schema, &table);
    engine
      .catalog
      .kv
      .put_raw(&key, &0_u64.to_be_bytes(), budget)
      .await
      .map_err(store_diag)?;
  }
  engine
    .catalog
    .kv
    .put_raw(&sync_key, &state.encode(), budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}

/// Applies one `ALTER SUBSCRIPTION` action to the stored row and its worker.
pub(super) async fn exec_alter_subscription<B: KvStore + Clone + 'static>(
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
    if new_name != name
      && dir.has_subscription(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &new_name,
      )
    {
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
      .subscription_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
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
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &entry,
        budget,
      )
    })
    .await
    .map_err(store_diag)?;
    {
      let mut dir = engine.catalog.dir.borrow_mut();
      if entry.name != name {
        dir.drop_subscription(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &name,
        );
      }
      dir.insert_subscription(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        entry.clone(),
      );
    }
    engine.bump_catalog_epoch(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      None,
    );
    if entry.name != name {
      engine.rename_subscription_abort(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &name,
        &entry.name,
      );
    }
    if matches!(def.action, SubscriptionAction::RefreshPublication) {
      refresh_subscription_relation(engine, auth, &entry, budget).await?;
    }
    match def.action {
      SubscriptionAction::Disable => {
        engine.stop_subscription(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &entry.name,
        );
      }
      SubscriptionAction::Enable
      | SubscriptionAction::SetPublication
      | SubscriptionAction::Connection
      | SubscriptionAction::SetOption
      | SubscriptionAction::RefreshPublication => {
        if entry.enabled {
          engine.launch_subscription(engine_rc.clone(), auth, &entry);
        } else {
          engine.stop_subscription(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            &entry.name,
          );
        }
      }
      _ => {}
    }
  }
  Ok(())
}
