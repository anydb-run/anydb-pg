//! Partition attach validation, rekey and index backfill helpers.

use anydb_base::DatabaseId;
use anydb_cdc::SafePointRegistration;
use anydb_ddl::SafePointReq;
use anydb_spi_type::KeyspaceSlot;

use super::*;
use crate::engine::OrgId;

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

pub(super) struct AttachValidateReq<'a, 'b, B: KvStore + Clone + 'static> {
  pub(super) bridge: Option<&'a BridgeCtx<'b, B>>,
  pub(super) parent_meta: &'a TableMeta,
  pub(super) child_meta: &'a mut TableMeta,
  pub(super) child_row_li: &'a [ChildRowPair],
}

pub(super) fn validate_attach_child_row_li<B: KvStore + Clone + 'static>(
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
      if child_meta
        .index_li
        .iter()
        .any(|c| index_signature_matches(parent_meta, child_meta, parent_idx, c))
      {
        continue;
      }
      if child_meta.index_li.iter().any(|c| {
        c.name
          .as_str()
          .eq_ignore_ascii_case(parent_idx.name.as_str())
      }) {
        return Err(pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          format!(
            "index \"{}\" on child table \"{}\" does not match the parent index definition",
            parent_idx.name.as_str(),
            child_meta.name.as_str()
          ),
        ));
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

/// Whether one child index is the inherited copy of a parent index.
///
/// Names alone are not a definition: uniqueness, key/include column mappings,
/// expression keys, partial predicates, operator classes and NULLS NOT
/// DISTINCT must all agree before an existing child index can be reused.
pub(super) fn index_signature_matches(
  parent_meta: &TableMeta,
  child_meta: &TableMeta,
  parent_idx: &IndexMeta,
  child_idx: &IndexMeta,
) -> bool {
  if !child_idx
    .name
    .as_str()
    .eq_ignore_ascii_case(parent_idx.name.as_str())
    || parent_idx.unique != child_idx.unique
    || parent_idx.nulls_not_distinct != child_idx.nulls_not_distinct
    || parent_idx.key_attr_li != child_idx.key_attr_li
  {
    return false;
  }
  let Ok(remapped) = remap_index_for_child(parent_meta, child_meta, parent_idx, None) else {
    return false;
  };
  remapped.key_col_li == child_idx.key_col_li
    && remapped.include_col_li == child_idx.include_col_li
    && remapped.expr_raw == child_idx.expr_raw
    && remapped.pred_raw == child_idx.pred_raw
}

pub(in super::super) fn validate_unique_index_row_li(
  child_meta: &TableMeta,
  child_store: &TableStore,
  index: &IndexMeta,
  label: &str,
  child_row_li: &[ChildRowPair],
) -> PgResult<()> {
  let spec = compile_index_spec(child_meta, index)?;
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

pub(super) struct AttachIndexReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) parent_meta: &'a TableMeta,
  pub(super) child_embed: &'a mut EmbedTable,
  pub(super) missing_idx_li: Vec<IndexMeta>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn backfill_attached_child_index_li<B: KvStore + Clone + 'static>(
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
  if missing_idx_li.is_empty() {
    return Ok(());
  }
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let safe_point = engine.safe_point().as_ref();
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let gin_has_any = missing_idx_li
    .iter()
    .any(|idx| matches!(idx.kind, IndexKind::Gin { .. }));
  let gin_alloc = gin_has_any.then(|| GinDocAllocator::new(engine.catalog.auto_id.as_ref()));
  let guard_ts = engine.store.tso.tso().await.map_err(store_diag)?;
  let gin_now_ms = if gin_has_any {
    tso_physical_ms(guard_ts)
  } else {
    0
  };
  let guard_reg = SafePointRegistration::new(
    &engine.store.keyspace,
    KeyspaceSlot::Sys,
    parent_meta.table_id.get(),
    guard_ts,
  );
  safe_point
    .set_kv_barrier(
      &engine.kv_backend(),
      (guard_reg.keyspace_id(), guard_reg.service_id()),
      guard_ts,
      600,
      budget,
    )
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let run_res: PgResult<()> = async {
    for mut child_idx in missing_idx_li {
      let meta_snapshot = child_embed.meta.clone();
      // GIN and HNSW families are shared by physical prefix on the parent, so a
      // child index descriptor must carry the parent index id that owns those
      // rows instead of the freshly allocated child-only id.
      if matches!(
        child_idx.kind,
        IndexKind::Gin { .. } | IndexKind::Hnsw { .. }
      ) {
        let Some(parent_idx) = parent_meta.index_li.iter().find(|parent_idx| {
          index_signature_matches(parent_meta, &meta_snapshot, parent_idx, &child_idx)
        }) else {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!(
              "attached child index \"{}\" has no matching parent index",
              child_idx.name.as_str()
            ),
          ));
        };
        child_idx.index_id = parent_idx.index_id;
      }
      let child_index_id = child_idx.index_id;
      let report = match &child_idx.kind {
        IndexKind::Gin { raw } => {
          let (registrable, tokenizer) = match catalog_store::decode_gin_kind_raw(raw)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
          {
            catalog_store::GinKindDecoded::Registered(tokenizer) => (true, Some(tokenizer)),
            catalog_store::GinKindDecoded::NonRegistrable => (false, None),
          };
          let child_gin_registrable = registrable;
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
              index_id: child_index_id.get(),
              tokenizer,
              expression,
              org_id: auth.tenant_id.get(),
              db_id: auth.db_id.get(),
              registrable: child_gin_registrable,
              col_id: Some(col_id),
              now_ms: gin_now_ms,
              owner: Some(auth.principal_id.get()),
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
              SafePointReq {
                safe_point,
                req: IndexBuildReq {
                  call,
                  gin: &mut host,
                },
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
              SafePointReq {
                safe_point,
                req: HnswBuildCall {
                  call,
                  target: HnswBuildTarget {
                    phys_table_id: parent_meta.phys_table_id,
                  },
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
              SafePointReq {
                safe_point,
                req: call,
              },
            )
            .await
        }
      };
      let report = match report {
        Ok(report) => report,
        Err(err) => {
          engine.mark_db_stale(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            0,
            None,
          );
          let _ = engine
            .ensure_db_loaded(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              budget,
            )
            .await;
          return Err(pg_error(err.sqlstate(), err.to_string()));
        }
      };
      child_embed.meta = report.meta;
      if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_embed.meta.schema_id,
        child_embed.meta.name.as_str(),
      ) {
        slot.meta = child_embed.meta.clone();
      }
      engine.evict_table_store(&child_embed.meta);
    }
    Ok(())
  }
  .await;
  if let Err(rel_err) = safe_point
    .delete_kv_barrier(
      &engine.kv_backend(),
      guard_reg.keyspace_id(),
      guard_reg.service_id(),
      TimeoutBudget::empty(),
    )
    .await
  {
    log::warn!(
      "failed to release partition attach index KV barrier {}: {rel_err}",
      guard_reg.service_id()
    );
  }
  run_res
}
