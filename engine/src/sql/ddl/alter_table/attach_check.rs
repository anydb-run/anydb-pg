//! Partition attach validation, rekey and index backfill helpers.

use anydb_base::UserId;

use super::*;
use crate::engine::{SidecarKind, SidecarReconcileReq};

pub(super) struct AttachBoundReq<'a> {
  pub(super) part_dir: &'a PartitionDirectory,
  pub(super) parent_meta: &'a TableMeta,
  pub(super) child_meta: &'a TableMeta,
  pub(super) part_key_col_li: &'a [ColId],
  pub(super) bound: &'a PartBound,
  pub(super) child_row_li: &'a [ChildRowPair],
}

pub(super) fn validate_attach_bound_row_li(req: AttachBoundReq<'_>) -> PgResult<()> {
  let AttachBoundReq {
    part_dir,
    parent_meta,
    child_meta,
    part_key_col_li,
    bound,
    child_row_li,
  } = req;
  if part_key_col_li.is_empty() || child_row_li.is_empty() {
    return Ok(());
  }
  let child_key_col_li: Vec<ColId> = part_key_col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent_meta, child_meta, pid))
    .collect();
  for (_, val_li) in child_row_li {
    let mut tuple: Vec<PartValue> = Vec::with_capacity(child_key_col_li.len());
    for cid in &child_key_col_li {
      let datum = val_li
        .iter()
        .find(|(id, _)| *id == *cid)
        .map_or(&OwnedDatum::Null, |(_, v)| v);
      let pv = datum_to_part_value(datum).ok_or_else(|| {
        Box::new(
          PgDiag::new(
            SQLSTATE_CHECK_VIOLATION,
            format!(
              "partition constraint of relation \"{}\" is violated by some row",
              child_meta.name.as_str()
            ),
          )
          .with_table(child_meta.name.as_str()),
        )
      })?;
      tuple.push(pv);
    }
    let valid = if bound.is_default() {
      !part_dir
        .root()
        .part_li()
        .iter()
        .any(|part| part.meta.state.is_readable() && part.bound.matches(&tuple))
    } else {
      bound.matches(&tuple)
    };
    if !valid {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "partition constraint of relation \"{}\" is violated by some row",
            child_meta.name.as_str()
          ),
        )
        .with_table(child_meta.name.as_str()),
      ));
    }
  }
  Ok(())
}

pub(super) struct AttachValidateReq<'a, 'b, B: KvClient> {
  pub(super) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(super) parent_meta: &'a TableMeta,
  pub(super) child_meta: &'a mut TableMeta,
  pub(super) child_row_li: &'a [ChildRowPair],
}

pub(super) fn validate_attach_child_row_li<B: KvClient>(
  req: AttachValidateReq<'_, '_, B>,
) -> PgResult<()> {
  let AttachValidateReq {
    bridge,
    parent_meta,
    child_meta,
    child_row_li,
  } = req;
  // Inherit NOT NULL from parent columns and verify no existing child row has NULL.
  for pcol in &parent_meta.column_li {
    if pcol.dropped || !pcol.not_null {
      continue;
    }
    let Some(ccol) = child_meta
      .column_li
      .iter_mut()
      .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
    else {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        format!(
          "child table \"{}\" is missing column \"{}\"",
          child_meta.name.as_str(),
          pcol.name.as_str()
        ),
      ));
    };
    if !ccol.not_null {
      for (_, val_li) in child_row_li {
        let is_null = val_li
          .iter()
          .find(|(cid, _)| *cid == ccol.col_id)
          .is_none_or(|(_, val)| val.is_null());
        if is_null {
          return Err(Box::new(
            PgDiag::new(
              SQLSTATE_NOT_NULL_VIOLATION,
              format!(
                "column \"{}\" of relation \"{}\" contains null values",
                ccol.name.as_str(),
                child_meta.name.as_str()
              ),
            )
            .with_table(child_meta.name.as_str())
            .with_column(ccol.name.as_str()),
          ));
        }
      }
      ccol.not_null = true;
    }
  }
  // Validate inherited CHECK constraints over every existing child row.
  let check_li: Vec<&ConstraintMeta> = parent_meta
    .constraint_li
    .iter()
    .filter(|con| con.conenforced && con.kind == ConstraintKind::Check && con.expr_raw.is_some())
    .collect();
  if !check_li.is_empty() && !child_row_li.is_empty() {
    let pl_host = bridge
      .and_then(|b| b.routine_host())
      .ok_or_else(|| internal("CHECK constraint validation requires a live execution context"))?;
    for (_, val_li) in child_row_li {
      let mut img_val_li = Vec::with_capacity(child_meta.column_li.len());
      for col in &child_meta.column_li {
        if col.dropped {
          img_val_li.push(OwnedDatum::Null);
        } else {
          let val = val_li
            .iter()
            .find(|(cid, _)| *cid == col.col_id)
            .map_or(OwnedDatum::Null, |(_, datum)| datum.clone());
          img_val_li.push(val);
        }
      }
      let img = RowImage::new(img_val_li);
      for con in &check_li {
        let Some(raw) = con.expr_raw.as_deref() else {
          continue;
        };
        let expr_sql = from_utf8(raw).map_err(|_| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!(
              "check constraint \"{}\" expression is not valid UTF-8",
              con.name.as_str()
            ),
          )
        })?;
        let ok = pl_host
          .eval_row_expr(child_meta, expr_sql, None, Some(&img))
          .map_err(pl_diag_err)?;
        if matches!(ok, OwnedDatum::Bool(false)) {
          return Err(Box::new(
            PgDiag::new(
              SQLSTATE_CHECK_VIOLATION,
              format!(
                "check constraint \"{}\" of relation \"{}\" is violated by some row",
                con.name.as_str(),
                child_meta.name.as_str()
              ),
            )
            .with_table(child_meta.name.as_str())
            .with_constraint(con.name.as_str()),
          ));
        }
      }
    }
  }
  // Validate inherited PRIMARY KEY and UNIQUE constraints against existing child rows.
  let old_store =
    TableStore::new(child_meta.clone(), handle_col(child_meta)).map_err(store_diag)?;
  for con in &parent_meta.constraint_li {
    if !con.conenforced
      || !matches!(
        con.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    {
      continue;
    }
    let child_col_li: Vec<ColId> = con
      .col_li
      .iter()
      .copied()
      .map(|pid| map_parent_col_id(parent_meta, child_meta, pid))
      .collect();
    if con.kind == ConstraintKind::PrimaryKey {
      for (_, val_li) in child_row_li {
        for cid in &child_col_li {
          let is_null = val_li
            .iter()
            .find(|(id, _)| *id == *cid)
            .is_none_or(|(_, val)| val.is_null());
          if is_null {
            let col_name = child_meta.column(*cid).map_or("id", |c| c.name.as_str());
            return Err(Box::new(
              PgDiag::new(
                SQLSTATE_NOT_NULL_VIOLATION,
                format!(
                  "column \"{col_name}\" of relation \"{}\" contains null values",
                  child_meta.name.as_str()
                ),
              )
              .with_table(child_meta.name.as_str())
              .with_column(col_name),
            ));
          }
        }
      }
    }
    if !child_row_li.is_empty() && !child_col_li.is_empty() {
      let mut synth_idx = IndexMeta::new(
        IndexId::new(0),
        con.name.as_str(),
        con.pg_oid.get(),
        child_col_li,
      );
      synth_idx.unique = true;
      validate_unique_index_row_li(
        child_meta,
        &old_store,
        &synth_idx,
        con.name.as_str(),
        child_row_li,
      )?;
    }
  }
  // Validate unique parent indexes that will be built on the child.
  if !child_row_li.is_empty() {
    for parent_idx in &parent_meta.index_li {
      if !parent_idx.unique
        || matches!(
          parent_idx.kind,
          IndexKind::Gin { .. } | IndexKind::Hnsw { .. }
        )
        || (parent_idx.key_col_li.is_empty() && parent_idx.expr_raw.is_none())
      {
        continue;
      }
      if child_meta.index_li.iter().any(|c| {
        c.name
          .as_str()
          .eq_ignore_ascii_case(parent_idx.name.as_str())
      }) {
        continue;
      }
      let remapped = remap_index_for_child(parent_meta, child_meta, parent_idx, None)?;
      validate_unique_index_row_li(
        child_meta,
        &old_store,
        &remapped,
        remapped.name.as_str(),
        child_row_li,
      )?;
    }
  }
  Ok(())
}

pub(in super::super) fn validate_unique_index_row_li(
  child_meta: &TableMeta,
  child_store: &TableStore,
  index: &IndexMeta,
  label: &str,
  child_row_li: &[ChildRowPair],
) -> PgResult<()> {
  let spec = compile_index_spec(child_meta, index)?.with_handle_kind(child_meta.handle_kind());
  let mut seen: HashSet<Vec<u8>> = HashSet::default();
  for (raw_key, val_li) in child_row_li {
    let h = child_store.decode_row_handle(raw_key).map_err(store_diag)?;
    let idx_row = index_row_from_val_li(val_li);
    let Some(entry) = spec
      .entry(&idx_row, &h)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    else {
      continue;
    };
    if !spec
      .value_is_strict_unique(&entry.value)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      continue;
    }
    if !seen.insert(entry.key) {
      return Err(pg_error(
        SQLSTATE_UNIQUE_VIOLATION,
        format!("could not create unique index \"{label}\""),
      ));
    }
  }
  Ok(())
}

pub(super) struct RekeyChildReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) old_meta: &'a TableMeta,
  pub(super) old_store: &'a TableStore,
  pub(super) new_meta: &'a TableMeta,
  pub(super) pk_col_li: &'a [ColId],
  pub(super) child_row_li: &'a [ChildRowPair],
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn rekey_attached_child_row_li<B: KvClient>(
  req: RekeyChildReq<'_, B>,
) -> PgResult<()> {
  let RekeyChildReq {
    engine,
    old_meta,
    old_store,
    new_meta,
    pk_col_li,
    child_row_li,
    budget,
  } = req;
  let new_store = TableStore::new(new_meta.clone(), handle_col(new_meta)).map_err(store_diag)?;
  let mut sec_spec_li = Vec::new();
  for old_idx in &old_meta.index_li {
    if !old_idx.is_btree() || (old_idx.key_col_li.is_empty() && old_idx.expr_raw.is_none()) {
      continue;
    }
    if let Some(new_idx) = new_meta
      .index_li
      .iter()
      .find(|idx| idx.index_id == old_idx.index_id)
    {
      sec_spec_li.push((
        compile_index_spec(old_meta, old_idx)?,
        compile_index_spec(new_meta, new_idx)?,
      ));
    }
  }
  let cfg = SqlTxnCfg::new().with_budget(budget);
  let mut eph = SqlTxn::begin(engine.backend.clone(), cfg)
    .await
    .map_err(store_diag)?;
  for (raw_key, val_li) in child_row_li {
    let old_handle = old_store.decode_row_handle(raw_key).map_err(store_diag)?;
    let mut pk_val_li = Vec::with_capacity(pk_col_li.len());
    for cid in pk_col_li {
      let val = val_li
        .iter()
        .find(|(id, _)| *id == *cid)
        .map(|(_, datum)| datum)
        .ok_or_else(|| internal("attached row is missing primary key column"))?;
      pk_val_li.push(val);
    }
    let new_handle =
      encode_pk_handle_for_col_li(new_meta, pk_col_li, &pk_val_li).map_err(|err| {
        internal(&format!(
          "failed to encode primary key handle for attached partition: {err}"
        ))
      })?;
    let _ = old_store
      .delete(&mut eph, &old_handle)
      .await
      .map_err(store_diag)?;
    new_store
      .insert(&mut eph, &new_handle, val_li)
      .map_err(store_diag)?;
    if !sec_spec_li.is_empty() {
      let idx_row = index_row_from_val_li(val_li);
      for (old_spec, new_spec) in &sec_spec_li {
        if let Some(old_entry) = old_spec
          .entry(&idx_row, &old_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          eph.delete(&old_entry.key).map_err(store_diag)?;
        }
        if let Some(new_entry) = new_spec
          .entry(&idx_row, &new_handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          eph
            .put(&new_entry.key, &new_entry.value)
            .map_err(store_diag)?;
        }
      }
    }
  }
  eph.commit().await.map_err(store_diag)?;
  Ok(())
}

pub(super) struct AttachIndexReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) parent_meta: &'a TableMeta,
  pub(super) child_embed: &'a mut EmbedTable,
  pub(super) missing_idx_li: Vec<IndexMeta>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn backfill_attached_child_index_li<B: KvClient>(
  req: AttachIndexReq<'_, B>,
) -> PgResult<()> {
  let AttachIndexReq {
    engine,
    auth,
    parent_meta,
    child_embed,
    missing_idx_li,
    budget,
  } = req;
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let gin_has_any = missing_idx_li
    .iter()
    .any(|idx| matches!(idx.kind, IndexKind::Gin { .. }));
  let gin_alloc = gin_has_any.then(|| GinDocAllocator::new(engine.catalog.auto_id.as_ref()));
  let gin_now_ms = if gin_has_any {
    tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?)
  } else {
    0
  };
  for child_idx in missing_idx_li {
    let meta_snapshot = child_embed.meta.clone();
    let child_index_id = child_idx.index_id;
    let child_is_hnsw = matches!(child_idx.kind, IndexKind::Hnsw { .. });
    let mut child_gin_registrable = false;
    let report = match &child_idx.kind {
      IndexKind::Gin { raw } => {
        let (registrable, tokenizer) = match catalog_store::decode_gin_kind_raw(raw)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        {
          catalog_store::GinKindDecoded::Registered(tokenizer) => (true, Some(tokenizer)),
          catalog_store::GinKindDecoded::NonRegistrable => (false, None),
        };
        child_gin_registrable = registrable;
        let expression = child_idx
          .key_col_li
          .first()
          .and_then(|cid| meta_snapshot.column(*cid))
          .is_some_and(|col| col.pg_type != SqlType::TsVector);
        let col_id = child_idx.key_col_li.first().copied().ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "GIN index requires at least one key column",
          )
        })?;
        let alloc = gin_alloc
          .as_ref()
          .ok_or_else(|| internal("GIN backfill requires a document allocator"))?;
        let mut host = EmbedGinHost::new(
          engine,
          EmbedGinCfg {
            phys_table_id: parent_meta.phys_table_id,
            index_id: child_idx.index_id.get(),
            tokenizer,
            expression,
            org_id: auth.org_id.get(),
            db_id: auth.db_id.get(),
            scope_id: parent_meta.scope_id,
            registrable: false,
            col_id: Some(col_id),
            now_ms: gin_now_ms,
            owner: auth.user_id.map(UserId::get),
          },
          alloc,
        )
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        executor
          .create_index_with_gin(
            &meta_snapshot,
            child_idx,
            handle_col(&meta_snapshot),
            1_024,
            IndexBuildReq {
              call,
              gin: &mut host,
            },
          )
          .await
      }
      IndexKind::Hnsw { .. } => {
        executor
          .create_index_hnsw(
            &meta_snapshot,
            child_idx,
            handle_col(&meta_snapshot),
            1_024,
            HnswBuildCall {
              call,
              target: HnswBuildTarget {
                phys_table_id: parent_meta.phys_table_id,
                scope_id: parent_meta.scope_id,
              },
            },
          )
          .await
      }
      IndexKind::BTree => {
        executor
          .create_index(
            &meta_snapshot,
            child_idx,
            handle_col(&meta_snapshot),
            1_024,
            call,
          )
          .await
      }
    };
    let report = match report {
      Ok(report) => report,
      Err(err) => {
        engine.mark_db_stale(auth.org_id, auth.db_id, 0, None);
        let _ = engine
          .ensure_db_loaded(auth.org_id, auth.db_id, budget)
          .await;
        return Err(pg_error(err.sqlstate(), err.to_string()));
      }
    };
    if child_is_hnsw || child_gin_registrable {
      let prefix = anydb_index::index_prefix(
        parent_meta.phys_table_id,
        child_index_id,
        parent_meta.scope_id,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let kind = if child_is_hnsw {
        SidecarKind::Hnsw
      } else {
        SidecarKind::Gin
      };
      engine
        .reconcile_sidecar_usage(SidecarReconcileReq {
          kind,
          prefix: &prefix,
          owner: auth.user_id.map(UserId::get),
          org_id: auth.org_id,
          db_id: auth.db_id,
          commit_ts: report.commit_ts,
          budget,
        })
        .await
        .map_err(store_diag)?;
    }
    child_embed.meta = report.meta;
    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.org_id,
      auth.db_id,
      child_embed.meta.schema_id,
      child_embed.meta.name.as_str(),
    ) {
      slot.meta = child_embed.meta.clone();
    }
    engine.evict_table_store(&child_embed.meta);
  }
  Ok(())
}
