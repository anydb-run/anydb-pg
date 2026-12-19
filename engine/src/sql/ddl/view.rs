//! View and materialized view DDL.

use anydb_base::{LeaseOwnerId, UserId};
use anydb_ddl::{
  MATVIEW_COMMIT_BATCH, MatView, UniqueIndex, refresh_concurrently, refresh_full,
  validate_concurrent,
};
use anydb_engine_spi::DestroyHost;
use anydb_fts::gin::{GinConfig, GinDocKey, GinWriteKey, ShardedGin};
use anydb_fts_core::{TsVector, parse_or_tokenize_vector};
use anydb_kv::KvClient;

use super::{
  acl_object::{effective_obj_owner, require_schema_create_acl},
  acl_owner_to::{persist_non_table_owner, require_object_owner},
  context::{node_list_part_li, resolve_create_schema},
  matview_host::EmbedMatViewHost,
  parse_util::collect_ident_list,
  prelude::*,
  storage::{drop_one_table_in, rebind_ext_after_truncate},
};
use crate::engine::{MATVIEW_REFRESH_RENEW_MS, ObjAclKind, SidecarKeyReconcileReq, SidecarKind};

/// One staging HNSW index and its indexed column.
type StagingHnswLi<B> = Vec<(KvHnswIndex<HnswUsageKv<B>>, ColId)>;

pub(super) struct CreateViewReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bypass_rls: bool,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a ViewDef,
  pub(super) sql: &'a str,
  pub(super) search_li: &'a [String],
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_create_view<B: KvClient>(args: CreateViewReq<'_, B>) -> PgResult<()> {
  let CreateViewReq {
    engine,
    auth,
    bypass_rls,
    bridge,
    catalog,
    arena,
    def,
    sql,
    search_li,
    budget,
  } = args;
  let parts = node_list_part_li(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let existing = engine
    .catalog
    .dir
    .borrow()
    .view_in(auth.org_id, auth.db_id, schema_id, &name)
    .cloned();
  if let Some(prev) = &existing
    && replace
  {
    let owner = effective_obj_owner(
      engine,
      auth.org_id,
      auth.db_id,
      ObjAclKind::View,
      u64::from(prev.meta.view_id),
      schema_id,
    )
    .unwrap_or(RoleId::new(0));
    require_object_owner(auth, owner, &name)?;
  } else {
    require_schema_create_acl(engine, auth, schema_id, budget).await?;
  }
  // Check live catalog rows via O(1) name lookup, so two nodes creating the same
  // view without a reload first still detect the conflict without scanning.
  let live_view = engine
    .catalog
    .kv
    .get_meta_object_by_name(
      MetaKind::View,
      (auth.org_id, auth.db_id, schema_id),
      &name,
      budget,
    )
    .await
    .map_err(store_diag)?;
  let backing_name = format!("__mv_{name}");
  let backing_exists = def.materialized
    && engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.org_id, auth.db_id, schema_id, &backing_name)
      .is_some();
  if def.materialized {
    if existing.is_some() || live_view.is_some() || backing_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{name}\" already exists"),
      ));
    }
  } else if !replace && (existing.is_some() || live_view.is_some()) {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P07",
      format!("relation \"{name}\" already exists"),
    ));
  }
  let query_sql = def
    .query
    .map(|stmt_id| arena.stmt(stmt_id).span().slice(sql).to_owned())
    .unwrap_or_default();
  let mut col_li: Vec<ViewColumn> = Vec::new();
  if !query_sql.is_empty() {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.org_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let plan = bind_sql(catalog, bind_ctx, role_ctx, &query_sql).map_err(|err| err.to_diag())?;
    let explicit_li = collect_ident_list(arena, def.column_li);
    if !explicit_li.is_empty() && explicit_li.len() > plan.output_li().len() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "CREATE VIEW specifies more column names than columns",
      ));
    }
    let name_li = plan.name_li();
    for (idx, out) in plan.output_li().iter().enumerate() {
      let cname = explicit_li
        .get(idx)
        .map(String::as_str)
        .or_else(|| name_li.get(out.name_id as usize).map(|name| name.as_str()))
        .unwrap_or("col");
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: out.sql_type,
        nullable: out.nullable,
      });
    }
  } else if !def.column_li.is_empty() {
    for cname in collect_ident_list(arena, def.column_li) {
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: SqlType::Unknown,
        nullable: true,
      });
    }
  }

  let backing_table = if def.materialized {
    let col_meta_li: Vec<ColumnMeta> = if col_li.is_empty() {
      vec![ColumnMeta::new(ColId::new(1), "val", SqlType::Text)]
    } else {
      col_li
        .iter()
        .enumerate()
        .map(|(i, c)| {
          ColumnMeta::new(
            ColId::new(i as u32 + 1),
            c.name.as_str(),
            if c.sql_type == SqlType::Unknown {
              SqlType::Text
            } else {
              c.sql_type
            },
          )
        })
        .collect()
    };
    let meta = engine
      .create_table_with_ext(
        auth.org_id,
        auth.db_id,
        CreateTableSpec {
          schema_id,
          name: backing_name.clone(),
          column_li: col_meta_li,
          constraint_li: Vec::new(),
          index_li: Vec::new(),
          owner: auth.role_id,
          temporary: false,
          unlogged: false,
        },
        TableExt {
          identity_col: None,
          fk_li: &[],
          temp_owner: None,
        },
        budget,
      )
      .await
      .map_err(store_diag)?;
    let tid = meta.table_id;
    engine.catalog.dir.borrow_mut().insert_table(
      auth.org_id,
      auth.db_id,
      backing_name.clone(),
      EmbedTable {
        meta,
        identity_col: None,
        temp_owner: None,
        policy_li: Vec::new(),
        fk_li: Vec::new(),
      },
    );
    Some(tid)
  } else {
    None
  };

  // `CREATE OR REPLACE VIEW` must reuse the existing row identity, otherwise
  // the old `SYS_META_VIEW` row is left behind as an orphan.
  let reuse_view_id = existing
    .as_ref()
    .map(|entry| entry.meta.view_id)
    .filter(|id| *id != 0)
    .or_else(|| {
      live_view
        .as_ref()
        .and_then(|obj| u32::try_from(obj.object_id).ok())
    });
  let view_id = match reuse_view_id {
    Some(id) if replace || def.materialized => id,
    _ => engine
      .alloc_view_id(auth.org_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?,
  };
  let with_data = def.with_data.unwrap_or(true);
  let meta = ViewMeta {
    view_id,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    col_li,
  };
  let entry = ViewEntry {
    meta,
    query_sql: query_sql.clone(),
    materialized: def.materialized,
    backing_table,
    populated: !def.materialized || (with_data && query_sql.is_empty()),
    refresh_epoch: 0,
    refresh_fence: None,
  };
  if let Err(err) =
    catalog_store::persist_view_row(&engine.catalog.kv, auth.org_id, auth.db_id, &entry, budget)
      .await
  {
    // A materialized view creates its backing table before the view row; clean
    // it up when the view row cannot be persisted.
    if def.materialized {
      let _ = drop_one_table_in(engine, auth, schema_id, &backing_name, budget).await;
    }
    return Err(store_diag(err));
  }
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_view(auth.org_id, auth.db_id, entry);
  if existing.is_none() {
    persist_non_table_owner(
      engine,
      auth,
      ObjAclKind::View,
      u64::from(view_id),
      auth.role_id,
      budget,
    )
    .await?;
  }

  if def.materialized && with_data && !query_sql.is_empty() {
    exec_refresh_matview(RefreshMatViewReq {
      engine,
      auth,
      bridge,
      catalog,
      schema_id,
      name: &name,
      concurrently: false,
      with_data: true,
      budget,
    })
    .await?;
  }
  Ok(())
}

pub(super) struct RefreshMatViewReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) schema_id: SchemaId,
  pub(super) name: &'a str,
  pub(super) concurrently: bool,
  pub(super) with_data: bool,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_refresh_matview<B: KvClient>(
  req: RefreshMatViewReq<'_, B>,
) -> PgResult<()> {
  let RefreshMatViewReq {
    engine,
    auth,
    bridge,
    catalog,
    schema_id,
    name,
    concurrently,
    with_data,
    budget,
  } = req;
  if concurrently && !with_data {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "CONCURRENTLY and WITH NO DATA options cannot be used together",
    ));
  }
  let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
  let entry = engine
    .catalog
    .dir
    .borrow()
    .view_in(auth.org_id, auth.db_id, schema_id, name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("materialized view \"{name}\" does not exist"),
      )
    })?;
  if !entry.materialized {
    return Err(pg_error(
      "42809",
      format!("\"{name}\" is not a materialized view"),
    ));
  }
  let Some(backing_id) = entry.backing_table else {
    return Ok(());
  };
  let mut backing_meta = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(auth.org_id, auth.db_id, backing_id)
    .map(|e| e.meta.clone())
    .ok_or_else(|| internal("backing table for materialized view is missing"))?;

  if !with_data {
    let old_meta = backing_meta.clone();
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let outcome = executor
      .truncate_table(&backing_meta, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine
      .delete_table_storage_usage(&old_meta, auth, outcome.commit_ts, budget)
      .await
      .map_err(store_diag)?;
    backing_meta.table_version = outcome.table_version;
    if let Some(new_phys) = outcome.new_phys_table_id {
      backing_meta.phys_table_id = new_phys;
    }
    if let Some(new_scope) = outcome.new_scope_id {
      backing_meta.scope_id = Some(ScopeId::new(new_scope));
    }
    engine.catalog.kv.cache().remove(TableKey::new(
      auth.org_id,
      auth.db_id,
      backing_meta.schema_id,
      backing_meta.table_id,
    ));
    engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&backing_meta.table_id);
    engine.catalog.auto_id.0.invalidate_table(
      auth.org_id.get(),
      auth.db_id.get(),
      backing_meta.table_id.get(),
    );
    // Tier-2 GIN/HNSW indexes are keyed by the physical table, so the swap
    // must rebind them to the fresh physical id even though no rows remain.
    rebind_ext_after_truncate(engine, auth, &backing_meta)?;

    let mut next_entry = entry;
    next_entry.populated = false;
    next_entry.refresh_epoch = next_entry.refresh_epoch.saturating_add(1);
    next_entry.refresh_fence = None;
    catalog_store::persist_view_row(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
      &next_entry,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if let Some(slot) = dir.table_mut_in(
      auth.org_id,
      auth.db_id,
      backing_meta.schema_id,
      backing_meta.name.as_str(),
    ) {
      slot.meta = backing_meta;
    }
    dir.insert_view(auth.org_id, auth.db_id, next_entry);
    return Ok(());
  }

  let mut matview = build_matview(&entry, &backing_meta);
  if concurrently {
    validate_concurrent(&matview).map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  }

  let mut row_li: Vec<DataRow> = Vec::new();
  if !entry.query_sql.is_empty()
    && let Some(bridge_ctx) = bridge
  {
    let search_li = effective_search_path(Some(bridge_ctx.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.org_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let sub_plan =
      bind_sql(catalog, bind_ctx, role_ctx, &entry.query_sql).map_err(|err| err.to_diag())?;
    row_li = execute_query_plan(bridge_ctx, &sub_plan, Vec::new(), None, None).await?;
  }

  let now_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let staging_phys_table_id = engine
    .catalog
    .sys_id
    .next_phys_table_id(now_ms, budget)
    .await
    .map_err(store_diag)?;
  let unique_index_id = matview
    .concurrent_index()
    .and_then(|u| u64::try_from(u.index_id).ok().map(IndexId::new));
  // A full refresh bypasses `begin_refresh`, so claim the fence here before
  // the swap can run. The swap then verifies this exact token atomically with
  // the descriptor update.
  let full_fence = if concurrently {
    None
  } else {
    let fence_token = engine.store.tso.tso().await.map_err(store_diag)?;
    let owner_id = LeaseOwnerId::new(engine.node_owner_raw());
    let fence = catalog_store::ViewRefreshFence {
      org_id: auth.org_id,
      db_id: auth.db_id,
      schema_id: entry.meta.schema_id,
      view_id: entry.meta.view_id,
      expected_epoch: entry.refresh_epoch,
      owner_id,
      fence_token,
    };
    let Some(claimed) = catalog_store::claim_view_refresh(&engine.catalog.kv, fence, budget)
      .await
      .map_err(store_diag)?
    else {
      return Err(pg_error(
        SQLSTATE_T_R_SERIALIZATION_FAILURE,
        "materialized view refresh epoch changed",
      ));
    };
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_view(auth.org_id, auth.db_id, claimed);
    Some(fence)
  };
  let mut host = EmbedMatViewHost::new(
    engine,
    &entry,
    backing_meta.clone(),
    unique_index_id,
    full_fence,
    auth,
  );

  if let Err(err) = populate_staging_rows(
    engine,
    auth,
    &backing_meta,
    StagingTarget {
      phys_table_id: staging_phys_table_id,
      fence: full_fence.as_ref(),
    },
    row_li,
    budget,
  )
  .await
  {
    if let Some(fence) = full_fence
      && let Err(abort) =
        catalog_store::abort_view_refresh(&engine.catalog.kv, fence, false, budget).await
    {
      log::warn!("failed to release matview refresh fence: {abort}");
    }
    let _ = host.enqueue_destroy(staging_phys_table_id, budget).await;
    return Err(err);
  }

  if concurrently {
    refresh_concurrently(&mut host, &mut matview, staging_phys_table_id, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  } else {
    if let Err(err) = refresh_full(&mut host, &mut matview, staging_phys_table_id, budget).await {
      if let Some(fence) = full_fence
        && let Err(abort) =
          catalog_store::abort_view_refresh(&engine.catalog.kv, fence, false, budget).await
      {
        log::warn!("failed to release matview refresh fence: {abort}");
      }
      // The swap never committed, so the staging table is still invisible.
      let _ = host.enqueue_destroy(staging_phys_table_id, budget).await;
      return Err(pg_error(err.sqlstate(), err.to_string()));
    }
    // A staged Tier-2 index was written under the staging physical id; rebind
    // it to the now-visible id.
    let updated_meta = host.backing_meta().clone();
    rebind_ext_after_truncate(engine, auth, &updated_meta)?;
    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.org_id,
      auth.db_id,
      updated_meta.schema_id,
      updated_meta.name.as_str(),
    ) {
      slot.meta = updated_meta;
    }
  }
  Ok(())
}

fn build_matview(entry: &ViewEntry, backing_meta: &TableMeta) -> MatView {
  let mut matview = if entry.populated {
    MatView::new(
      u64::from(entry.meta.view_id),
      entry.meta.name.as_str().to_owned(),
      backing_meta.phys_table_id,
    )
  } else {
    MatView::new_without_data(
      u64::from(entry.meta.view_id),
      entry.meta.name.as_str().to_owned(),
      backing_meta.phys_table_id,
    )
  };
  matview.refresh_epoch = entry.refresh_epoch;
  matview.unique_index_li = backing_meta
    .index_li
    .iter()
    .filter(|index| index.unique)
    .filter_map(|index| {
      Some(UniqueIndex {
        index_id: i64::try_from(index.index_id.get()).ok()?,
        key_col_li: index.key_col_li.clone(),
        partial: index.pred_raw.is_some(),
        expression: index.expr_raw.is_some(),
        nulls_not_distinct: index.nulls_not_distinct,
        valid: index.state.is_public(),
        deferrable: false,
      })
    })
    .collect();
  matview
}

/// One GIN index rebound to a staging physical table during refresh.
struct StagingGin {
  gin: ShardedGin,
  col_id: ColId,
  tokenizer: TsConfig,
  expression: bool,
}

/// Target physical table and optional refresh fence of a staged populate.
struct StagingTarget<'a> {
  phys_table_id: i64,
  fence: Option<&'a catalog_store::ViewRefreshFence>,
}

async fn populate_staging_rows<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  backing_meta: &TableMeta,
  target: StagingTarget<'_>,
  row_li: Vec<DataRow>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if row_li.is_empty() {
    return Ok(());
  }
  let StagingTarget {
    phys_table_id: staging_phys_table_id,
    fence,
  } = target;
  let mut staging_meta = backing_meta.clone();
  staging_meta.phys_table_id = staging_phys_table_id;
  staging_meta.scope_id = None;
  let handle = handle_col(&staging_meta);
  let store = TableStore::new(staging_meta, handle).map_err(store_diag)?;
  let full_proj = store.full_projection();
  let table_id = backing_meta.table_id.get();

  // Tier-2 indexes are keyed by the physical table, so the staging rows must
  // be indexed under the staging id; the live registry keeps pointing at the
  // visible table until the swap commits.
  let staging_gin_li: Vec<StagingGin> = engine
    .tier2
    .gin_snapshot_li_for_table(table_id)
    .into_iter()
    .map(|gin| {
      let col_id = gin.col_id;
      let tokenizer = gin.tokenizer;
      let expression = backing_meta
        .column(col_id)
        .is_none_or(|col| col.pg_type != SqlType::TsVector);
      let cfg = GinConfig::new(staging_phys_table_id, IndexId::new(gin.index_id), None)
        .with_tokenizer(tokenizer);
      let sharded =
        ShardedGin::new(cfg).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      Ok(StagingGin {
        gin: sharded,
        col_id,
        tokenizer,
        expression,
      })
    })
    .collect::<PgResult<Vec<_>>>()?;
  let mut staging_hnsw_li: StagingHnswLi<B> = Vec::new();
  let hnsw_snapshot_li = engine.tier2.hnsw_snapshot_li_for_table(table_id);
  if !hnsw_snapshot_li.is_empty() {
    let backend = engine.kv_backend();
    for hnsw in hnsw_snapshot_li {
      let spec = KvHnsw {
        phys_table_id: staging_phys_table_id,
        index_id: IndexId::new(hnsw.index_id),
        scope_id: None,
      };
      // A failed staging index would let the swap publish an empty index, so
      // abort the refresh before the table becomes visible.
      let index = KvHnswIndex::new(HnswUsageKv::new(backend.clone()), spec, hnsw.metric, 4096)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      staging_hnsw_li.push((index, hnsw.col_id));
    }
  }
  let now_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
  let write = GinWriteKey::new(GinDocKey::new(auth.org_id, auth.db_id), now_ms, budget);
  let mut last_commit_ts = 0;
  let mut last_renew = Instant::now();

  for chunk in row_li.chunks(MATVIEW_COMMIT_BATCH) {
    if let Some(fence) = fence
      && last_renew.elapsed() >= Duration::from_millis(MATVIEW_REFRESH_RENEW_MS)
    {
      if fence
        .renew(&engine.catalog.kv, budget)
        .await
        .map_err(store_diag)?
        .is_none()
      {
        return Err(pg_error(
          SQLSTATE_T_R_SERIALIZATION_FAILURE,
          "materialized view refresh epoch changed",
        ));
      }
      last_renew = Instant::now();
    }
    let mut txn = engine
      .begin_aux_txn_for_db(
        auth.org_id,
        auth.db_id,
        budget,
        auth.user_id.map(UserId::get),
      )
      .await
      .map_err(store_diag)?;
    let mut staged_li = Vec::with_capacity(chunk.len());
    for row in chunk {
      let row_id = engine
        .alloc_row_id(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let val_li: Vec<(ColId, OwnedDatum)> = full_proj
        .iter()
        .enumerate()
        .map(|(i, cid)| (*cid, row.get(i).cloned().unwrap_or(OwnedDatum::Null)))
        .collect();
      let handle = Handle::Int(row_id);
      store
        .insert(&mut txn, &handle, &val_li)
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      staged_li.push((row_id, val_li));
    }
    if !staging_gin_li.is_empty() {
      for staging in &staging_gin_li {
        txn.track_gin_sidecar_prefix(staging.gin.key().prefix());
      }
      let mut gin_store = TiKvGinStore::new(&mut txn);
      for (row_id, val_li) in &staged_li {
        let handle = Handle::Int(*row_id);
        for staging in &staging_gin_li {
          let Some(OwnedDatum::Text(text)) = val_li
            .iter()
            .find(|(col_id, _)| *col_id == staging.col_id)
            .map(|(_, value)| value)
          else {
            continue;
          };
          let vector = if staging.expression {
            TsVector::from_text(text.as_str(), staging.tokenizer)
          } else {
            parse_or_tokenize_vector(text.as_str(), staging.tokenizer)
          };
          staging
            .gin
            .insert(&mut gin_store, &alloc, write, &handle, &vector)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
    }
    let outcome = txn
      .commit()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    last_commit_ts = outcome.commit_ts;
    engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    for (index, col_id) in &mut staging_hnsw_li {
      for (row_id, val_li) in &staged_li {
        if let Some((_, OwnedDatum::Vector(vector))) = val_li.iter().find(|(cid, _)| cid == col_id)
        {
          // The bind keeps the persisted mapping authoritative over the graph,
          // and the integer handle keeps the primary-key bit pattern as the
          // node id, so a later bound write of the same row lands here.
          let node_id = index
            .bind_node(&Handle::Int(*row_id), budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          index
            .put_node(node_id, vector, &[], budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          index
            .enqueue(node_id, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
      }
    }
  }
  for (index, _) in &mut staging_hnsw_li {
    while index
      .flush_delta(usize::MAX, budget)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      > 0
    {}
  }
  let staging_owner = auth.user_id.map(UserId::get);
  for (index, _) in &staging_hnsw_li {
    let changed = index.backend().drain_recorded();
    if changed.is_empty() {
      continue;
    }
    engine
      .reconcile_sidecar_key_li(SidecarKeyReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: index.logical_prefix(),
        key_li: &changed,
        owner: staging_owner,
        org_id: auth.org_id,
        db_id: auth.db_id,
        commit_ts: last_commit_ts,
        budget,
      })
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}
