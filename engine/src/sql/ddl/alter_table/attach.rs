//! ATTACH PARTITION action handler.

use super::{
  attach_check::{
    AttachBoundReq, AttachIndexReq, AttachValidateReq, RekeyChildReq,
    backfill_attached_child_index_li, rekey_attached_child_row_li, validate_attach_bound_row_li,
    validate_attach_child_row_li,
  },
  *,
};

pub(super) async fn attach_partition<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  action: &AlterAction,
  table_name: &str,
  embed: &mut EmbedTable,
  dirty: &mut bool,
) -> PgResult<ActionFlow> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let AlterActionDetail::AttachPartition { child, bound } = &action.detail else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "ATTACH PARTITION requires a child relation and bound",
    ));
  };
  let Some(bound) = bound else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "ALTER TABLE ... ATTACH PARTITION requires a bound",
    ));
  };
  if bridge.is_some_and(|b| b.explicit_txn) {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "ALTER TABLE ... ATTACH PARTITION cannot run inside a transaction block",
    ));
  }
  let child_parts = node_list_part_li(arena, *child);
  let raw_child_name = child_parts.join(".");
  {
    if *dirty {
      flush_alter_table_ext(engine, auth, embed, budget).await?;
      *dirty = false;
    }
    let parent_meta = embed.meta.clone();
    let (child_schema_id, child_name) =
      resolve_object_schema(engine, auth, &child_parts, search_li, |sid, name| {
        engine
          .catalog
          .dir
          .borrow()
          .table_in(auth.org_id, auth.db_id, sid, name)
          .is_some()
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{raw_child_name}\" does not exist"),
        )
      })?;
    let mut child_embed = engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.org_id, auth.db_id, child_schema_id, &child_name)
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{raw_child_name}\" does not exist"),
        )
      })?;
    if child_embed.meta.table_id == parent_meta.table_id {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        format!("cannot attach table \"{table_name}\" as a partition of itself"),
      ));
    }
    let mut part_dir = engine
      .tier2
      .partition_directory(auth.org_id, auth.db_id, parent_meta.table_id)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          format!("table \"{table_name}\" is not partitioned"),
        )
      })?;
    if part_dir.root().part_li().iter().any(|part| {
      part.meta.table_id == child_embed.meta.table_id.get()
        || part.meta.name.as_str().eq_ignore_ascii_case(&child_name)
    }) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_OBJECT,
        format!("partition \"{child_name}\" is already attached to \"{table_name}\""),
      ));
    }
    let key_kind_li = engine
      .tier2
      .part_snapshot_for_table(auth.org_id, auth.db_id, parent_meta.table_id.get())
      .map(|snap| snap.key_kind_li)
      .unwrap_or_default();
    let bound = part_bound_from_ast(arena, bound, &key_kind_li)?;
    let candidate = Partition::new(
      PartitionMeta::new(
        child_name.clone(),
        child_embed.meta.table_id.get(),
        child_embed.meta.phys_table_id,
      )
      .with_tier_policy(TierPolicy::HOT_ONLY),
      bound.clone(),
    );
    // Pre-validate partition bounds, overlaps, default-partition collisions,
    // and existing child rows before performing any catalog or storage mutation.
    part_dir
      .validate_attach(&[], &candidate)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    if !candidate.bound.is_default()
      && let Some(default_part) = part_dir.root().default_part()
    {
      let pre_host = EmbedPartitionHost::new(
        engine,
        auth.org_id.get(),
        auth.db_id.get(),
        embed.meta.table_id.get(),
      );
      if pre_host
        .scan_matching_any(
          default_part.meta.phys_table_id,
          slice::from_ref(&candidate.bound),
          budget,
        )
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
        != 0
      {
        let err = PartError::PartitionOverlap {
          existing: default_part.meta.name.clone(),
          incoming: candidate.meta.name.clone(),
        };
        return Err(pg_error(err.sqlstate(), err.to_string()));
      }
    }
    let old_child_meta = child_embed.meta.clone();
    let old_child_store =
      TableStore::new(old_child_meta.clone(), handle_col(&old_child_meta)).map_err(store_diag)?;
    let child_row_li = {
      let full_proj = old_child_store.full_projection();
      let mut aux = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
      scan_table_all(&mut aux, &old_child_store, &full_proj).await?
    };
    let part_key_col_li = engine
      .tier2
      .partition_key_col_li(auth.org_id, auth.db_id, parent_meta.table_id)
      .unwrap_or_default();
    validate_attach_bound_row_li(AttachBoundReq {
      part_dir: &part_dir,
      parent_meta: &parent_meta,
      child_meta: &child_embed.meta,
      part_key_col_li: &part_key_col_li,
      bound: &bound,
      child_row_li: &child_row_li,
    })?;
    validate_attach_child_row_li(AttachValidateReq {
      bridge,
      parent_meta: &parent_meta,
      child_meta: &mut child_embed.meta,
      child_row_li: &child_row_li,
    })?;
    let old_pk_col_li: Option<Vec<ColId>> = old_child_meta
      .constraint_li
      .iter()
      .find(|c| c.kind == ConstraintKind::PrimaryKey)
      .map(|c| c.col_li.clone());
    let mut added_pk_col_li: Option<Vec<ColId>> = None;
    for parent_con in &parent_meta.constraint_li {
      if parent_con.conenforced
        && matches!(
          parent_con.kind,
          ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
        )
        && !child_embed.meta.constraint_li.iter().any(|c| {
          c.name
            .as_str()
            .eq_ignore_ascii_case(parent_con.name.as_str())
        })
      {
        let pg_oid = engine
          .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
          .await
          .map_err(store_diag)?;
        let remapped =
          remap_constraint_for_child(&parent_meta, &child_embed.meta, parent_con, pg_oid);
        if remapped.kind == ConstraintKind::PrimaryKey {
          added_pk_col_li = Some(remapped.col_li.clone());
        }
        child_embed.meta.constraint_li.push(remapped);
      }
    }
    // Persist constraints and NOT NULL updates before backfilling indexes.
    let saved_child_meta = old_child_meta.clone();
    flush_alter_table_ext(engine, auth, &mut child_embed, budget).await?;
    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.org_id,
      auth.db_id,
      child_embed.meta.schema_id,
      child_embed.meta.name.as_str(),
    ) {
      slot.meta = child_embed.meta.clone();
    }
    engine.evict_table_store(&child_embed.meta);

    let pk_changed = added_pk_col_li
      .as_ref()
      .is_some_and(|new_pk| old_pk_col_li.as_deref() != Some(new_pk.as_slice()));
    let mut post_err: Option<Box<PgDiag>> = None;
    let mut rebuilt_non_btree_li: Vec<IndexMeta> = Vec::new();
    if pk_changed && !child_row_li.is_empty() {
      let non_btree_id_li: Vec<IndexId> = old_child_meta
        .index_li
        .iter()
        .filter(|idx| !idx.is_btree())
        .map(|idx| idx.index_id)
        .collect();
      if !non_btree_id_li.is_empty() {
        match engine.ddl_executor() {
          Ok(executor) => {
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            for idx_id in non_btree_id_li {
              match executor.drop_index(&child_embed.meta, idx_id, call).await {
                Ok(report) => child_embed.meta = report.meta,
                Err(err) => {
                  post_err = Some(pg_error(err.sqlstate(), err.to_string()));
                  break;
                }
              }
            }
          }
          Err(err) => post_err = Some(pg_error(err.sqlstate(), err.to_string())),
        }
        let mut min_next_id = 0u64;
        if post_err.is_none() {
          for idx in old_child_meta.index_li.iter().filter(|idx| !idx.is_btree()) {
            match alloc_child_index_id(engine, auth, &child_embed.meta, min_next_id, budget).await {
              Ok((idx_id, pg_oid)) => {
                min_next_id = idx_id.get();
                let mut copy = idx.clone();
                copy.index_id = idx_id;
                copy.pg_oid = pg_oid;
                copy.state = IndexState::Absent;
                rebuilt_non_btree_li.push(copy);
              }
              Err(err) => {
                post_err = Some(err);
                break;
              }
            }
          }
        }
      }
    }
    if post_err.is_none()
      && let Some(new_pk_col_li) = added_pk_col_li
      && old_pk_col_li.as_deref() != Some(new_pk_col_li.as_slice())
      && !child_row_li.is_empty()
      && let Err(err) = rekey_attached_child_row_li(RekeyChildReq {
        engine,
        old_meta: &old_child_meta,
        old_store: &old_child_store,
        new_meta: &child_embed.meta,
        pk_col_li: &new_pk_col_li,
        child_row_li: &child_row_li,
        budget,
      })
      .await
    {
      post_err = Some(err);
    }
    if post_err.is_none() {
      let mut min_next_id = rebuilt_non_btree_li
        .iter()
        .map(|idx| idx.index_id.get())
        .max()
        .unwrap_or(0);
      let mut missing_idx_li: Vec<IndexMeta> = rebuilt_non_btree_li;
      for parent_idx in &parent_meta.index_li {
        if child_embed.meta.index_li.iter().any(|c| {
          c.name
            .as_str()
            .eq_ignore_ascii_case(parent_idx.name.as_str())
        }) || missing_idx_li.iter().any(|r| {
          r.name
            .as_str()
            .eq_ignore_ascii_case(parent_idx.name.as_str())
        }) {
          continue;
        }
        match alloc_child_index_id(engine, auth, &child_embed.meta, min_next_id, budget).await {
          Ok((idx_id, pg_oid)) => {
            min_next_id = idx_id.get();
            let mut remapped = match remap_index_for_child(
              &parent_meta,
              &child_embed.meta,
              parent_idx,
              Some((idx_id, pg_oid)),
            ) {
              Ok(remapped) => remapped,
              Err(err) => {
                post_err = Some(err);
                break;
              }
            };
            remapped.state = IndexState::Absent;
            missing_idx_li.push(remapped);
          }
          Err(err) => {
            post_err = Some(err);
            break;
          }
        }
      }
      if post_err.is_none() && !missing_idx_li.is_empty() {
        missing_idx_li.sort_by_key(|idx| idx.index_id);
        if let Err(err) = backfill_attached_child_index_li(AttachIndexReq {
          engine,
          auth,
          parent_meta: &parent_meta,
          child_embed: &mut child_embed,
          missing_idx_li,
          budget,
        })
        .await
        {
          post_err = Some(err);
        }
      }
    }
    if post_err.is_none() {
      let mut host = EmbedPartitionHost::new(
        engine,
        auth.org_id.get(),
        auth.db_id.get(),
        embed.meta.table_id.get(),
      );
      if let Err(err) = part_dir.attach(&mut host, &[], candidate, budget).await {
        post_err = Some(pg_error(err.sqlstate(), err.to_string()));
      }
    }
    if let Some(err) = post_err {
      // Reload the latest durable descriptor so rollback sees the current
      // `table_version` and any partially created/absent indexes from backfill.
      engine.mark_db_stale(auth.org_id, auth.db_id, 0, None);
      if let Err(reload_err) = engine
        .ensure_db_loaded(auth.org_id, auth.db_id, budget)
        .await
      {
        return Err(pg_error(
          err.sqlstate,
          format!(
            "{}; attach rollback reload failed: {reload_err}",
            err.message
          ),
        ));
      }
      if let Some(latest) = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(auth.org_id, auth.db_id, child_embed.meta.table_id)
        .cloned()
      {
        child_embed = latest;
      }
      let added_idx_id_li: Vec<IndexId> = child_embed
        .meta
        .index_li
        .iter()
        .filter(|idx| {
          !saved_child_meta
            .index_li
            .iter()
            .any(|old| old.index_id == idx.index_id)
        })
        .map(|idx| idx.index_id)
        .collect();
      if !added_idx_id_li.is_empty() {
        let executor = engine.ddl_executor().map_err(|rb_err| {
          pg_error(
            err.sqlstate,
            format!(
              "{}; attach rollback ddl_executor failed: {rb_err}",
              err.message
            ),
          )
        })?;
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        let call = DdlCall {
          budget,
          abort: &abort,
        };
        for idx_id in added_idx_id_li {
          let report = executor
            .drop_index(&child_embed.meta, idx_id, call)
            .await
            .map_err(|rb_err| {
              pg_error(
                err.sqlstate,
                format!(
                  "{}; attach rollback drop_index failed: {rb_err}",
                  err.message
                ),
              )
            })?;
          child_embed.meta = report.meta;
        }
      }
      let current_version = child_embed.meta.table_version;
      child_embed.meta = saved_child_meta;
      child_embed.meta.table_version = current_version;
      if let Err(rb_err) = flush_alter_table_ext(engine, auth, &mut child_embed, budget).await {
        return Err(pg_error(
          err.sqlstate,
          format!(
            "{}; attach rollback flush failed: {}",
            err.message, rb_err.message
          ),
        ));
      }
      if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
        auth.org_id,
        auth.db_id,
        child_embed.meta.schema_id,
        child_embed.meta.name.as_str(),
      ) {
        slot.meta = child_embed.meta.clone();
      }
      engine.evict_table_store(&child_embed.meta);
      return Err(err);
    }
    engine
      .tier2
      .store_partition_directory(auth.org_id, auth.db_id, embed.meta.table_id, part_dir);
    if let Some(persisted) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(auth.org_id, auth.db_id, embed.meta.table_id)
      .map(|entry| entry.meta.table_version)
    {
      embed.meta.table_version = persisted;
    }
    Ok(ActionFlow::Stop)
  }
}
