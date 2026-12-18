//! Index creation, including GIN and HNSW backfill.

use anydb_base::UserId;
use anydb_kv::KvClient;

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::remap_index_for_child,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  index_build::{
    backfill_one_index_entry, compile_index_spec, extract_index_col_name, gin_text_col,
    index_row_from_val_li, ordered_parent_val_li, register_gin_index,
  },
  index_exec::{IndexExecReq, run_index_exec},
  index_expr::compile_index_expr_bytes,
  parse_table::{index_key_supported, unsupported_unique_key},
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
};
use crate::sql::dml_host::scan::scan_table_all;

/// Evicts a transaction-local GIN registration when the creating statement fails.
///
/// The posting-list backfill resolves its index through the runtime registry,
/// so the entry exists before the descriptor is durable. Disarming after a
/// successful publish keeps a failed statement from leaking it into a later
/// transaction.
struct GinRegistrationGuard<'a, B: KvClient> {
  engine: &'a EngineCtx<B>,
  index_name: &'a str,
  table_id: u64,
  armed: bool,
}

impl<B: KvClient> Drop for GinRegistrationGuard<'_, B> {
  fn drop(&mut self) {
    if self.armed {
      let _removed: Option<u64> = self
        .engine
        .tier2
        .drop_gin_by_name(self.index_name, |tid| tid == self.table_id);
    }
  }
}

pub(super) async fn exec_create_index<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  catalog: &EmbedCatalog,
  txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  def: &IndexDef,
  explicit_txn: bool,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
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
        .table_in(auth.org_id, auth.db_id, schema_id, name)
        .is_some()
        || dir
          .view_in(auth.org_id, auth.db_id, schema_id, name)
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
    if let Some(entry) = dir.table_in(auth.org_id, auth.db_id, schema_id, &object_name) {
      (schema_id, object_name.clone(), entry.meta.table_id)
    } else {
      dir
        .view_in(auth.org_id, auth.db_id, schema_id, &object_name)
        .and_then(|entry| entry.backing_table)
        .and_then(|backing_id| dir.table_by_id(auth.org_id, auth.db_id, backing_id))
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
  let is_partitioned = engine
    .tier2
    .is_partitioned(auth.org_id, auth.db_id, target_table_id);
  let is_only_part = def.only && is_partitioned;

  let (table_meta, key_col_li, include_col_li, is_gin, gin_expression, gin_registrable) = {
    let dir = engine.catalog.dir.borrow();
    let embed = dir
      .table_in(auth.org_id, auth.db_id, schema_id, &table_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if embed
      .meta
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
      let col = embed
        .meta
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
      let col = embed
        .meta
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
      embed.meta.clone(),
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
  // `KvHnswIndex` writes graph nodes outside the caller's `SqlTxn`, so a user
  // `ROLLBACK` could not undo a partially built graph. Reject the build inside
  // an explicit transaction block instead of leaving orphaned metadata. The
  // `IF NOT EXISTS` no-op above still returns before this check.
  if is_hnsw && explicit_txn {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "CREATE INDEX USING hnsw cannot run inside a transaction block",
    ));
  }
  let idx_oid = engine
    .alloc_oid(auth.org_id, auth.db_id, budget)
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
      .partition_child_li(auth.org_id, auth.db_id, table_meta.table_id);
    let dir = engine.catalog.dir.borrow();
    let mut out_li = Vec::new();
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
        continue;
      }
      if let Some(child_embed) = dir.table_by_id(auth.org_id, auth.db_id, child_id) {
        out_li.push(child_embed.meta.clone());
      }
    }
    out_li
  } else {
    vec![table_meta.clone()]
  };
  // In autocommit mode the rows are committed, so every index family and every
  // partition leaf runs the canonical five-state online build. Inside an
  // explicit transaction the uncommitted rows are visible only to the caller,
  // so B-tree and GIN keep the in-transaction backfill; HNSW was rejected above.
  if !explicit_txn {
    run_index_exec(IndexExecReq {
      engine,
      auth,
      budget,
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
    return Ok(());
  }

  let mut gin_guard = GinRegistrationGuard {
    engine,
    index_name: &index_name,
    table_id: table_meta.table_id.get(),
    armed: false,
  };
  let sidecar_prefix = if is_gin && gin_registrable {
    Some(
      anydb_index::index_prefix(
        table_meta.phys_table_id,
        new_index.index_id,
        table_meta.scope_id,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
    )
  } else {
    None
  };
  let mut sidecar_marked = false;
  // The online executor streams its own bounded backfill and validates unique
  // keys batch by batch, so the in-memory scan below only serves the
  // in-transaction path. Scanning first would pull every row of a large table
  // into `scanned_target_li`.
  if !target_meta_li.is_empty() {
    let mut ephemeral_txn = if txn.is_none() {
      let cfg = SqlTxnCfg::new()
        .with_budget(budget)
        .with_owner(auth.user_id.map(UserId::get));
      let opened = SqlTxn::begin(engine.backend.clone(), cfg)
        .await
        .map_err(store_diag)?;
      Some(opened)
    } else {
      None
    };
    if let Some(prefix) = sidecar_prefix.as_deref() {
      if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        guard
          .mark_sidecar_prefix(prefix)
          .map_err(store_diag)?;
      } else if let Some(eph) = ephemeral_txn.as_mut() {
        eph.mark_sidecar_prefix(prefix).map_err(store_diag)?;
      }
      sidecar_marked = true;
    }

    let mut scanned_target_li = Vec::with_capacity(target_meta_li.len());
    for target_meta in &target_meta_li {
      let target_handle = handle_col(target_meta);
      let target_store = TableStore::new(target_meta.clone(), target_handle).map_err(store_diag)?;
      let full_proj = target_store.full_projection();
      let backfill_row_li = if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        scan_table_all(&mut guard, &target_store, &full_proj).await?
      } else if let Some(ref mut eph) = ephemeral_txn {
        scan_table_all(eph, &target_store, &full_proj).await?
      } else {
        Vec::new()
      };
      scanned_target_li.push((target_meta.clone(), target_store, backfill_row_li));
    }

    if new_index.unique
      && !is_gin
      && (!new_index.key_col_li.is_empty() || new_index.expr_raw.is_some())
    {
      let mut seen_key_set: HashSet<Vec<u8>> = HashSet::default();
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index, None)?
        };
        let spec =
          compile_index_spec(target_meta, &target_idx)?.with_handle_kind(target_meta.handle_kind());
        for (raw_key, val_li) in backfill_row_li {
          let h = target_store
            .decode_row_handle(raw_key)
            .map_err(store_diag)?;
          let idx_row = index_row_from_val_li(val_li);
          let Some(entry) = spec
            .entry(&idx_row, &h)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
          else {
            continue;
          };
          // The specification validates the declared layout and reports whether
          // the value still enforces uniqueness, so a strict handle whose first
          // byte equals a local tag is never mistaken for a demoted entry.
          if !spec
            .value_is_strict_unique(&entry.value)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
          {
            continue;
          }
          if !seen_key_set.insert(entry.key) {
            return Err(pg_error(
              SQLSTATE_UNIQUE_VIOLATION,
              format!("could not create unique index \"{index_name}\""),
            ));
          }
        }
      }
    }

    if is_gin && gin_registrable {
      register_gin_index(
        engine,
        &table_meta,
        &new_index,
        &index_name,
        gin_cfg,
        gin_expression,
      )?;
      gin_guard.armed = true;
      let col_pos_li: Vec<(ColId, usize)> = table_meta
        .column_li
        .iter()
        .enumerate()
        .map(|(ord, c)| (c.col_id, ord))
        .collect();
      let alloc = GinDocAllocator::new(engine.catalog.auto_id.as_ref());
      // Align the allocator clock with the node TSO physical time so cache
      // expiry never mixes wall-clock and transaction timestamps.
      let tso_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
      let ctx = GinWriteCtx {
        org_id: auth.org_id,
        db_id: auth.db_id,
        tso_ms,
        budget,
      };
      if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        engine.track_gin_sidecars(&mut guard, table_meta.table_id.get());
        let mut store = TiKvGinStore::new(&mut guard);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      } else if let Some(ref mut eph) = ephemeral_txn {
        engine.track_gin_sidecars(eph, table_meta.table_id.get());
        let mut store = TiKvGinStore::new(eph);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      }
    } else if !is_gin && (!new_index.key_col_li.is_empty() || new_index.expr_raw.is_some()) {
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        if backfill_row_li.is_empty() {
          continue;
        }
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index, None)?
        };
        let spec =
          compile_index_spec(target_meta, &target_idx)?.with_handle_kind(target_meta.handle_kind());
        if let Some(txn_rc) = txn.as_ref() {
          let mut guard = txn_rc.lock().await;
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            backfill_one_index_entry(target_store, &mut guard, &spec, &h, val_li).await?;
          }
        } else if let Some(ref mut eph) = ephemeral_txn {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            backfill_one_index_entry(target_store, eph, &spec, &h, val_li).await?;
          }
        }
      }
    }

    if let Some(mut eph) = ephemeral_txn {
      let outcome = eph.commit().await.map_err(store_diag)?;
      engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
    }
  }

  // The in-transaction path keeps the in-memory backfill but publishes the
  // descriptor through the same single `TableMeta::index_li` track. A target
  // list that already ran the posting-list backfill registered its runtime
  // index there, so this only covers an index with no leaf to backfill.
  if is_gin && gin_registrable && target_meta_li.is_empty() {
    register_gin_index(
      engine,
      &table_meta,
      &new_index,
      &index_name,
      gin_cfg,
      gin_expression,
    )?;
    gin_guard.armed = true;
  }
  publish_index_descriptor(IndexPublishReq {
    engine,
    auth,
    table_meta: &table_meta,
    target_meta_li: &target_meta_li,
    new_index: &new_index,
    is_partitioned,
    budget,
  })
  .await?;
  gin_guard.armed = false;
  if let Some(prefix) = sidecar_prefix
    && !sidecar_marked
  {
    engine
      .mark_sidecar_prefix_li(&[prefix], budget)
      .await
      .map_err(store_diag)?;
  }

  Ok(())
}

/// Inputs of one index descriptor publish.
struct IndexPublishReq<'a, B: KvClient> {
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
async fn publish_index_descriptor<B: KvClient>(req: IndexPublishReq<'_, B>) -> PgResult<()> {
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
      auth.org_id,
      auth.db_id,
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
    auth.org_id,
    auth.db_id,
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
      .table_by_id(auth.org_id, auth.db_id, target_meta.table_id)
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
      auth.org_id,
      auth.db_id,
      child_embed.meta.schema_id,
      child_embed.meta.name.as_str(),
    ) {
      embed.meta = child_embed.meta.clone();
    }
    engine.evict_table_store(&child_embed.meta);
  }
  Ok(())
}
