//! Index creation, including GIN and HNSW backfill.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_sql_ir::{NullOrder, SortDir};

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::remap_index_for_child,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  index_build::{extract_index_col_name, gin_text_col},
  index_exec::{IndexExecReq, run_index_exec},
  index_expr::compile_index_expr_bytes,
  index_txn::{TxnIndexBuildReq, run_index_in_txn},
  parse_table::{index_key_supported, unsupported_unique_key},
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
};
use crate::{engine::OrgId, sql::plane::IndexOverlayHandle};

pub(super) struct CreateIndexReq<'a, B: KvStore + Clone + 'static> {
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) index_overlay: Option<&'a IndexOverlayHandle>,
  pub(super) def: &'a IndexDef,
  pub(super) explicit_txn: bool,
}

pub(super) async fn exec_create_index<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  req: CreateIndexReq<'_, B>,
) -> PgResult<()> {
  let CreateIndexReq {
    catalog,
    txn,
    bridge,
    index_overlay,
    def,
    explicit_txn,
  } = req;
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner,
  } = *ctx;
  let table_part_li = node_list_part_li(arena, def.table);
  let (schema_id, object_name) = resolve_object_schema(
    engine,
    auth,
    &table_part_li,
    search_li,
    |schema_id, name| {
      let dir = engine.catalog.dir.borrow();
      dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
        || dir
          .view_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            name,
          )
          .is_some_and(|entry| entry.materialized && entry.backing_table.is_some())
    },
  )
  .ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" does not exist",
        table_part_li.last().cloned().unwrap_or_default()
      ),
    )
  })?;
  // A materialized view stores its rows in a backing table. Indexing the view
  // attaches the index to that backing table, which is what `REFRESH ...
  // CONCURRENTLY` requires for its unique index.
  let (table_schema_id, table_name, target_table_id) = {
    let dir = engine.catalog.dir.borrow();
    if let Some(entry) = dir.table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &object_name,
    ) {
      (schema_id, object_name.clone(), entry.meta.table_id)
    } else {
      dir
        .view_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          &object_name,
        )
        .and_then(|entry| entry.backing_table)
        .and_then(|backing_id| {
          dir.table_by_id(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            backing_id,
          )
        })
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.name.as_str().to_owned(),
            entry.meta.table_id,
          )
        })
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{object_name}\" does not exist"),
          )
        })?
    }
  };
  let schema_id = table_schema_id;
  let method = node_list_name(arena, def.method).unwrap_or_else(|_| String::from("btree"));
  let index_name = def
    .name
    .and_then(|list| node_list_name(arena, list).ok())
    .unwrap_or_else(|| format!("{object_name}_idx"));

  let is_gin = method.eq_ignore_ascii_case("gin");
  let is_hnsw = method.eq_ignore_ascii_case("hnsw");
  let mut hnsw_metric = VectorMetric::L2;
  let mut gin_cfg = TsConfig::Auto;
  let mut col_name_li = Vec::new();
  let mut key_attr_li = Vec::new();
  let mut expr_li = Vec::new();
  let mut expr_sql_li = Vec::new();
  for &eid in arena.list_slice(def.element_li) {
    if let Node::IndexElem(elem) = arena.node(eid) {
      // Direction and null-order key encoding are not implemented, so the
      // index would silently build in the default order if accepted.
      if elem.dir == SortDir::Desc || elem.null_order != NullOrder::Default {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "index column direction and null ordering are not supported",
        ));
      }
      if let Some((cname, cfg_opt)) = extract_index_col_name(arena, elem.expr, is_gin)? {
        if let Some(cfg) = cfg_opt {
          gin_cfg = cfg;
        }
        col_name_li.push(cname);
        if !is_gin {
          let (coll, opclass) = index_elem_attr(arena, elem);
          if is_hnsw && key_attr_li.is_empty() {
            let oc_lower = opclass.to_ascii_lowercase();
            if oc_lower.contains("cosine") {
              hnsw_metric = VectorMetric::Cosine;
            } else if oc_lower.contains("ip") {
              hnsw_metric = VectorMetric::InnerProduct;
            }
          }
          key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
        }
      } else if is_gin {
        // A GIN expression that is not a recognised text key cannot be
        // represented by the text-search posting list; silently dropping it
        // would build an index that misses the declared column.
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "GIN index expression is not supported",
        ));
      } else {
        expr_li.push(canonical_index_elem(arena, elem));
        expr_sql_li.push(arena.expr(elem.expr).span().slice(sql).to_owned());
      }
    }
  }
  if key_attr_li.iter().all(IndexKeyAttr::is_default) {
    key_attr_li.clear();
  }
  if is_hnsw {
    let reg = engine.plugin.reg.borrow();
    if !reg.has_index_am("hnsw") && !reg.is_installed("vector") {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hnsw\" requires extension \"vector\"",
      ));
    }
  }
  let include_name_li = collect_ident_list(arena, def.include_li);
  let is_partitioned = engine.tier2.is_partitioned(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    target_table_id,
  );
  let is_only_part = def.only && is_partitioned;

  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let (table_meta, key_col_li, include_col_li, is_gin, gin_expression, gin_registrable) = {
    let staged_meta = index_overlay.and_then(|overlay| {
      overlay
        .borrow()
        .table_meta(org_id, db_id, target_table_id)
        .cloned()
    });
    let dir = engine.catalog.dir.borrow();
    let dir_meta = dir
      .table_in(org_id, db_id, schema_id, &table_name)
      .map(|embed| &embed.meta)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    let active_meta = staged_meta.as_ref().unwrap_or(dir_meta);
    if active_meta
      .index_li
      .iter()
      .any(|idx| idx.name.as_str().eq_ignore_ascii_case(&index_name))
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{index_name}\" already exists"),
      ));
    }
    let mut key_col_li = Vec::with_capacity(col_name_li.len());
    let mut gin_expression = false;
    let mut gin_registrable = true;
    let mut key_supported = true;
    let mut unsupported_ty = None;
    for (pos, cname) in col_name_li.iter().enumerate() {
      let col = active_meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      if is_gin && pos == 0 {
        // Only text-like columns feed the text-search GIN runtime; a plain
        // `USING gin (col)` on another type (for example `jsonb`) is not an
        // expression index and must not be registered as `TsConfig::Auto`.
        gin_expression = col.pg_type != SqlType::TsVector;
        gin_registrable = gin_text_col(col.pg_type);
      }
      if !is_gin && !is_hnsw && !index_key_supported(col.pg_type) {
        key_supported = false;
        unsupported_ty.get_or_insert(col.pg_type);
      }
      key_col_li.push(col.col_id);
    }
    if !is_gin && !is_hnsw && !key_supported {
      // An index that cannot encode its keys must not report success while
      // leaving lookups unindexed, whether or not it is unique.
      return Err(if def.unique {
        unsupported_unique_key(unsupported_ty.unwrap_or(SqlType::Unknown))
      } else {
        pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!(
            "index key type {} has no encoding",
            unsupported_ty.unwrap_or(SqlType::Unknown).name()
          ),
        )
      });
    }
    if is_gin && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"gin\" does not support unique indexes",
      ));
    }
    if method.eq_ignore_ascii_case("hash") && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hash\" does not support unique indexes",
      ));
    }
    if is_gin && key_col_li.is_empty() {
      // A GIN expression index needs a registered operator class to build a
      // posting list, which the catalog cannot infer from an arbitrary text.
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "GIN expression index requires a supported operator class",
      ));
    }
    let mut include_col_li = Vec::with_capacity(include_name_li.len());
    for cname in &include_name_li {
      let col = active_meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      include_col_li.push(col.col_id);
    }
    (
      active_meta.clone(),
      key_col_li,
      include_col_li,
      is_gin,
      gin_expression,
      gin_registrable,
    )
  };
  // Validate every HNSW restriction before any OID or descriptor is written,
  // so a rejected build cannot leave metadata behind.
  if is_hnsw {
    if def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hnsw\" does not support unique indexes",
      ));
    }
    if !expr_li.is_empty() || def.where_clause.is_some() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "hnsw index does not support expressions or predicates",
      ));
    }
    let [col_id] = key_col_li.as_slice() else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "hnsw index requires exactly one vector key column",
      ));
    };
    if table_meta
      .column(*col_id)
      .is_none_or(|column| column.pg_type != SqlType::Vector)
    {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "hnsw key column must be a vector column",
      ));
    }
  }
  // Concurrent builds and HNSW graphs mutate state outside the caller's
  // `SqlTxn`, so they cannot run inside an explicit transaction block.
  if explicit_txn && !is_only_part {
    if def.concurrently {
      return Err(pg_error(
        SQLSTATE_ACTIVE_SQL_TRANSACTION,
        "CREATE INDEX CONCURRENTLY cannot run inside a transaction block",
      ));
    }
    if is_hnsw {
      return Err(pg_error(
        SQLSTATE_ACTIVE_SQL_TRANSACTION,
        "CREATE INDEX USING hnsw cannot run inside a transaction block",
      ));
    }
  }
  let idx_oid = engine
    .alloc_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let idx_id = IndexId::new(u64::from(idx_oid));
  let mut new_index = IndexMeta::new(idx_id, &index_name, idx_oid, key_col_li);
  new_index.key_attr_li = key_attr_li;
  new_index.include_col_li = include_col_li;
  new_index.unique = def.unique;
  new_index.nulls_not_distinct = def.nulls_not_distinct;
  // Every key expression and partial predicate must compile into the binary
  // `EXPR_MAGIC` layout: DML maintenance has no SQL-text fallback, so an
  // unsupported construct is rejected before any metadata or backfill work.
  let expr_raw = if expr_li.is_empty() {
    None
  } else {
    if expr_li.len() != 1 || !col_name_li.is_empty() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "index keys must be columns or one single expression",
      ));
    }
    let expr_sql = expr_sql_li.first().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "index expression source is missing",
      )
    })?;
    Some(
      compile_index_expr_bytes(engine, auth, catalog, &table_meta, expr_sql, false).ok_or_else(
        || {
          pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "index expression is not supported",
          )
        },
      )?,
    )
  };
  let pred_raw = match def.where_clause {
    Some(expr) => {
      let pred_sql = arena.expr(expr).span().slice(sql);
      Some(
        compile_index_expr_bytes(engine, auth, catalog, &table_meta, pred_sql, true).ok_or_else(
          || {
            pg_error(
              SQLSTATE_FEATURE_NOT_SUPPORTED,
              "index predicate is not supported",
            )
          },
        )?,
      )
    }
    None => None,
  };
  new_index.expr_raw = expr_raw;
  new_index.pred_raw = pred_raw;
  new_index.state = if is_only_part {
    IndexState::Absent
  } else {
    IndexState::Public
  };
  // The descriptor carries the physical family so the online executor picks
  // the matching backfill and DML maintenance sees a non-B-tree index.
  if is_hnsw {
    new_index.kind = IndexKind::Hnsw {
      raw: catalog_store::encode_hnsw_kind_raw(catalog_store::HnswKindDecoded::Registered(
        hnsw_metric,
      )),
    };
  } else if is_gin {
    new_index.kind = IndexKind::Gin {
      raw: catalog_store::encode_gin_kind_raw(if gin_registrable {
        catalog_store::GinKindDecoded::Registered(gin_cfg)
      } else {
        catalog_store::GinKindDecoded::NonRegistrable
      }),
    };
  }

  // `ON ONLY` publishes an unbuilt descriptor on the parent alone; its
  // partitions are attached later and never backfilled by this statement.
  if is_only_part {
    publish_index_descriptor(IndexPublishReq {
      engine,
      auth,
      table_meta: &table_meta,
      target_meta_li: &[],
      new_index: &new_index,
      is_partitioned: false,
      budget,
    })
    .await?;
    return Ok(());
  }
  // Backfill existing rows (including leaf partitions) using the active or an
  // ephemeral transaction.
  let target_meta_li: Vec<TableMeta> = if is_partitioned {
    let mut stack = engine
      .tier2
      .partition_child_li(org_id, db_id, table_meta.table_id);
    let overlay_ref = index_overlay.map(|overlay| overlay.borrow());
    let dir = engine.catalog.dir.borrow();
    let mut out_li = Vec::new();
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine.tier2.is_partitioned(org_id, db_id, child_id) {
        stack.extend(engine.tier2.partition_child_li(org_id, db_id, child_id));
        continue;
      }
      if let Some(child_meta) = overlay_ref
        .as_ref()
        .and_then(|overlay| overlay.table_meta(org_id, db_id, child_id).cloned())
        .or_else(|| {
          dir
            .table_by_id(org_id, db_id, child_id)
            .map(|embed| embed.meta.clone())
        })
      {
        out_li.push(child_meta);
      }
    }
    out_li
  } else {
    vec![table_meta.clone()]
  };
  let fallback_abort = AbortSource::new();
  let abort = bridge
    .map(|ctx| ctx.abort.clone())
    .or_else(|| temp_owner.and_then(|pid| engine.session_cancel_token(pid)))
    .unwrap_or_else(|| fallback_abort.token());
  if explicit_txn {
    run_index_in_txn(TxnIndexBuildReq {
      engine,
      auth,
      txn,
      index_overlay,
      gin_pending: bridge.map(|bridged| &bridged.gin_pending),
      budget,
      abort,
      table_meta: &table_meta,
      target_meta_li: &target_meta_li,
      new_index: &new_index,
      index_name: &index_name,
      gin_cfg,
      gin_expression,
      gin_registrable,
      is_gin,
      is_partitioned,
    })
    .await?;
  } else {
    run_index_exec(IndexExecReq {
      engine,
      auth,
      budget,
      abort,
      table_meta: &table_meta,
      target_meta_li: &target_meta_li,
      new_index: &new_index,
      index_name: &index_name,
      gin_cfg,
      gin_expression,
      gin_registrable,
      is_gin,
      is_hnsw,
      hnsw_metric,
      is_partitioned,
    })
    .await?;
  }
  Ok(())
}

/// Inputs of one index descriptor publish.
struct IndexPublishReq<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  table_meta: &'a TableMeta,
  target_meta_li: &'a [TableMeta],
  new_index: &'a IndexMeta,
  is_partitioned: bool,
  budget: TimeoutBudget,
}

/// Publishes the parent and child descriptors of one index build.
///
/// `target_meta_li` holds the leaf descriptors that need a remapped child copy;
/// the parent is always published. The descriptor carries the family in
/// `TableMeta::index_li`, which is the only index definition track.
async fn publish_index_descriptor<B: KvStore + Clone + 'static>(
  req: IndexPublishReq<'_, B>,
) -> PgResult<()> {
  let IndexPublishReq {
    engine,
    auth,
    table_meta,
    target_meta_li,
    new_index,
    is_partitioned,
    budget,
  } = req;
  let Some(mut parent_embed) = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_meta.schema_id,
      table_meta.name.as_str(),
    )
    .cloned()
  else {
    return Ok(());
  };
  if !parent_embed
    .meta
    .index_li
    .iter()
    .any(|existing| existing.index_id == new_index.index_id)
  {
    parent_embed.meta.index_li.push(new_index.clone());
  }
  flush_alter_table_ext(engine, auth, &mut parent_embed, budget).await?;
  if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    parent_embed.meta.schema_id,
    parent_embed.meta.name.as_str(),
  ) {
    embed.meta = parent_embed.meta.clone();
  }
  engine.evict_table_store(&parent_embed.meta);
  if !is_partitioned {
    return Ok(());
  }
  for target_meta in target_meta_li {
    if target_meta.table_id == table_meta.table_id {
      continue;
    }
    let Some(mut child_embed) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        target_meta.table_id,
      )
      .cloned()
    else {
      continue;
    };
    if !child_embed
      .meta
      .index_li
      .iter()
      .any(|existing| existing.index_id == new_index.index_id)
    {
      child_embed.meta.index_li.push(remap_index_for_child(
        table_meta,
        target_meta,
        new_index,
        None,
      )?);
      child_embed.meta.index_li.sort_by_key(|idx| idx.index_id);
    }
    flush_alter_table_ext(engine, auth, &mut child_embed, budget).await?;
    if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      child_embed.meta.schema_id,
      child_embed.meta.name.as_str(),
    ) {
      embed.meta = child_embed.meta.clone();
    }
    engine.evict_table_store(&child_embed.meta);
  }
  Ok(())
}
