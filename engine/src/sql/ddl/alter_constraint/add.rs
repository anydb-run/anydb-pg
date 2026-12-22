//! ADD CONSTRAINT execution.

use super::{foreign_key::*, parse::*, rekey::rekey_rows_with_ctx, resolve::*, validate::*, *};

/// Executes one `AlterActionKind::AddConstraint` action against `embed`.
pub(in super::super) async fn exec_add_constraint<B: KvStore + Clone + 'static>(
  req: AddConstraintReq<'_, '_, B>,
) -> PgResult<()> {
  let AddConstraintReq {
    ctx,
    bridge,
    action,
    text,
    embed,
    dirty,
    rollback,
  } = req;
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    ..
  } = *ctx;

  let Some(def_id) = action.definition else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("invalid ADD CONSTRAINT clause: {}", text.trim()),
    ));
  };
  let Node::TableConstraint(tc) = arena.node(def_id) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("invalid constraint definition: {}", text.trim()),
    ));
  };

  let attrs = parse_constraint_attrs(arena, sql, tc, action.tail.trim())?;
  if attrs.initially_deferred && !attrs.deferrable {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "constraint declared INITIALLY DEFERRED must be DEFERRABLE",
    ));
  }

  let explicit_name = tc.name.as_ref().map(|ident| ident.as_str().to_owned());
  let explicit_txn = bridge.is_some_and(|b| b.explicit_txn);
  let is_partitioned = engine
    .tier2
    .is_partitioned(auth.org_id, auth.db_id, embed.meta.table_id);

  match &tc.constraint {
    Constraint::Check(expr_id) => {
      if is_partitioned && attrs.no_inherit {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "cannot add NO INHERIT constraint to partitioned table",
        ));
      }
      let expr_sql = arena.expr(*expr_id).span().slice(sql).trim();
      if expr_sql.is_empty() {
        return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "empty CHECK expression"));
      }
      let name = resolve_constraint_name(
        engine,
        auth,
        &embed.meta,
        explicit_name.as_deref(),
        &format!("{}_check", embed.meta.name.as_str()),
        false,
      )?;
      validate_check_expr_and_rows(CheckValidateReq {
        engine,
        auth,
        bridge,
        parent_meta: &embed.meta,
        con_name: &name,
        expr_sql,
        validate_rows: !attrs.not_valid && !attrs.not_enforced,
        is_partitioned,
        budget,
      })
      .await?;

      let pg_oid = engine
        .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let con = ConstraintMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid,
        kind: ConstraintKind::Check,
        conenforced: !attrs.not_enforced,
        conperiod: false,
        convalidated: !attrs.not_valid,
        col_li: Vec::new(),
        expr_raw: Some(expr_sql.as_bytes().to_vec()),
      };
      embed.meta.constraint_li.push(con.clone());
      *dirty = true;
      if is_partitioned && !attrs.no_inherit {
        propagate_constraint_to_leaves(LeafPropagateReq {
          engine,
          auth,
          parent_meta: &embed.meta,
          con: &con,
          fk: None,
          rollback,
          budget,
        })
        .await?;
      }
      Ok(())
    }
    Constraint::Unique => {
      if attrs.not_valid {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "UNIQUE constraints cannot be marked NOT VALID",
        ));
      }
      if attrs.not_enforced {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "NOT ENFORCED is not supported for UNIQUE constraints",
        ));
      }
      if attrs.no_inherit {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "UNIQUE constraints cannot be marked NO INHERIT",
        ));
      }
      let col_li = resolve_local_col_li(arena, &embed.meta, tc.column_li)?;
      if col_li.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "UNIQUE constraint requires at least one column",
        ));
      }
      validate_index_cols_supported(&embed.meta, &col_li)?;
      let default_base =
        default_col_constraint_name(embed.meta.name.as_str(), &embed.meta, &col_li, "key");
      let name = resolve_constraint_name(
        engine,
        auth,
        &embed.meta,
        explicit_name.as_deref(),
        &default_base,
        true,
      )?;
      let con_oid = engine
        .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let (index_id, index_pg_oid) =
        alloc_parent_index_id(engine, auth, &embed.meta, budget).await?;
      let mut new_index = IndexMeta::new(index_id, &name, index_pg_oid, col_li.clone());
      new_index.unique = true;
      new_index.nulls_not_distinct = attrs.nulls_not_distinct;

      let target_meta_li = collect_target_meta_li(engine, auth, &embed.meta, is_partitioned);
      if !explicit_txn {
        if *dirty {
          flush_alter_table_ext(engine, auth, embed, budget).await?;
          rollback.flushed_kv = true;
          let embed_name = embed.meta.name.to_string();
          engine.catalog.dir.borrow_mut().insert_table(
            auth.org_id,
            auth.db_id,
            embed_name,
            embed.clone(),
          );
          *dirty = false;
        }
        rollback.flushed_kv = true;
        if is_partitioned {
          for child in &target_meta_li {
            rollback.record_child_snapshot(engine, auth, child.table_id);
          }
        }
        let fallback_abort = AbortSource::new();
        let abort = bridge.map_or_else(|| fallback_abort.token(), |b| b.abort.clone());
        run_index_exec(IndexExecReq {
          engine,
          auth,
          budget,
          abort,
          table_meta: &embed.meta,
          target_meta_li: &target_meta_li,
          new_index: &new_index,
          index_name: &name,
          gin_cfg: TsConfig::English,
          gin_expression: false,
          gin_registrable: false,
          is_gin: false,
          is_hnsw: false,
          hnsw_metric: VectorMetric::L2,
          is_partitioned,
        })
        .await?;
        if let Some(updated) = engine
          .catalog
          .dir
          .borrow()
          .table_by_id(auth.org_id, auth.db_id, embed.meta.table_id)
          .cloned()
        {
          embed.meta = updated.meta;
        }
        rollback
          .created_index_li
          .push((embed.meta.table_id, new_index.index_id));
        if is_partitioned {
          for child_meta in &target_meta_li {
            if let Some(live_child) =
              engine
                .catalog
                .dir
                .borrow()
                .table_by_id(auth.org_id, auth.db_id, child_meta.table_id)
              && let Some(cidx) = live_child
                .meta
                .index_li
                .iter()
                .find(|idx| idx.name.as_str().eq_ignore_ascii_case(&name))
            {
              rollback
                .created_index_li
                .push((child_meta.table_id, cidx.index_id));
            }
          }
        }
      } else {
        backfill_unique_index_in_txn(UniqueBackfillReq {
          engine,
          auth,
          bridge,
          parent_meta: &embed.meta,
          target_meta_li: &target_meta_li,
          parent_index: &new_index,
          is_partitioned,
          rollback,
          budget,
        })
        .await?;
        new_index.state = IndexState::Public;
        embed.meta.index_li.push(new_index);
      }

      let con = ConstraintMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid: con_oid,
        kind: ConstraintKind::Unique,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li,
        expr_raw: None,
      };
      embed.meta.constraint_li.push(con.clone());
      *dirty = true;
      if is_partitioned {
        propagate_constraint_to_leaves(LeafPropagateReq {
          engine,
          auth,
          parent_meta: &embed.meta,
          con: &con,
          fk: None,
          rollback,
          budget,
        })
        .await?;
      }
      Ok(())
    }
    Constraint::PrimaryKey => {
      if attrs.not_valid {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "PRIMARY KEY constraints cannot be marked NOT VALID",
        ));
      }
      if attrs.not_enforced {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "NOT ENFORCED is not supported for PRIMARY KEY constraints",
        ));
      }
      if attrs.no_inherit {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "PRIMARY KEY constraints cannot be marked NO INHERIT",
        ));
      }
      if embed
        .meta
        .constraint_li
        .iter()
        .any(|c| c.kind == ConstraintKind::PrimaryKey)
      {
        return Err(pg_error(
          "42P16",
          format!(
            "multiple primary keys for table \"{}\" are not allowed",
            embed.meta.name.as_str()
          ),
        ));
      }
      let col_li = resolve_local_col_li(arena, &embed.meta, tc.column_li)?;
      if col_li.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "PRIMARY KEY constraint requires at least one column",
        ));
      }
      validate_index_cols_supported(&embed.meta, &col_li)?;
      // Rekeying moves HNSW graph nodes outside `SqlTxn`, so an explicit
      // transaction block could not roll the graph back; reject it up front.
      if explicit_txn
        && (engine.tier2.has_hnsw(embed.meta.table_id.get())
          || embed
            .meta
            .index_li
            .iter()
            .any(|idx| matches!(idx.kind, IndexKind::Hnsw { .. })))
      {
        return Err(pg_error(
          SQLSTATE_ACTIVE_SQL_TRANSACTION,
          "ADD PRIMARY KEY on a table with an HNSW index cannot run inside a transaction block",
        ));
      }
      let name = resolve_constraint_name(
        engine,
        auth,
        &embed.meta,
        explicit_name.as_deref(),
        &format!("{}_pkey", embed.meta.name.as_str()),
        true,
      )?;
      let target_meta_li = collect_target_meta_li(engine, auth, &embed.meta, is_partitioned);
      let mut scanned_targets: Vec<TargetScanRow> = Vec::new();
      for target_meta in &target_meta_li {
        let old_store =
          TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
        let full_proj = old_store.full_projection();
        let row_li = scan_rows_with_ctx(engine, bridge, &old_store, &full_proj, budget).await?;
        let child_col_li: Vec<ColId> = if target_meta.table_id == embed.meta.table_id {
          col_li.clone()
        } else {
          col_li
            .iter()
            .copied()
            .map(|pid| map_parent_col_id(&embed.meta, target_meta, pid))
            .collect()
        };
        for (_, val_li) in &row_li {
          for cid in &child_col_li {
            let is_null = val_li
              .iter()
              .find(|(id, _)| *id == *cid)
              .is_none_or(|(_, val)| val.is_null());
            if is_null {
              let col_name = target_meta.column(*cid).map_or("id", |c| c.name.as_str());
              return Err(Box::new(
                PgDiag::new(
                  SQLSTATE_NOT_NULL_VIOLATION,
                  format!(
                    "column \"{col_name}\" of relation \"{}\" contains null values",
                    target_meta.name.as_str()
                  ),
                )
                .with_table(target_meta.name.as_str())
                .with_column(col_name),
              ));
            }
          }
        }
        if !row_li.is_empty() {
          let mut synth_idx = IndexMeta::new(IndexId::new(0), &name, 0, child_col_li);
          synth_idx.unique = true;
          validate_unique_index_row_li(target_meta, &old_store, &synth_idx, &name, &row_li)?;
        }
        scanned_targets.push((target_meta.clone(), old_store, row_li));
      }

      let old_parent_meta = embed.meta.clone();
      for cid in &col_li {
        if let Some(col) = embed.meta.column_li.iter_mut().find(|c| c.col_id == *cid) {
          col.not_null = true;
        }
        let has_nn = embed
          .meta
          .constraint_li
          .iter()
          .any(|c| c.kind == ConstraintKind::NotNull && c.col_li == slice::from_ref(cid));
        if !has_nn {
          let col_name = embed
            .meta
            .column(*cid)
            .map_or("col", |c| c.name.as_str())
            .to_owned();
          let nn_name = resolve_constraint_name(
            engine,
            auth,
            &embed.meta,
            None,
            &format!("{}_{}_not_null", embed.meta.name.as_str(), col_name),
            false,
          )?;
          let nn_oid = engine
            .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
            .await
            .map_err(store_diag)?;
          embed.meta.constraint_li.push(ConstraintMeta {
            name: LocalHipStr::from(nn_name.as_str()),
            pg_oid: nn_oid,
            kind: ConstraintKind::NotNull,
            conenforced: true,
            conperiod: false,
            convalidated: true,
            col_li: vec![*cid],
            expr_raw: None,
          });
        }
      }
      let pk_oid = engine
        .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let pk_con = ConstraintMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid: pk_oid,
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: col_li.clone(),
        expr_raw: None,
      };
      embed.meta.constraint_li.push(pk_con.clone());
      *dirty = true;

      if is_partitioned {
        for (old_child_meta, old_child_store, child_row_li) in &scanned_targets {
          if old_child_meta.table_id == embed.meta.table_id {
            continue;
          }
          let Some(mut child_embed) = engine
            .catalog
            .dir
            .borrow()
            .table_by_id(auth.org_id, auth.db_id, old_child_meta.table_id)
            .cloned()
          else {
            continue;
          };
          rollback.record_child_snapshot(engine, auth, child_embed.meta.table_id);
          let child_pk_col_li: Vec<ColId> = col_li
            .iter()
            .copied()
            .map(|pid| map_parent_col_id(&old_parent_meta, &child_embed.meta, pid))
            .collect();
          apply_pk_to_child(ChildPkApplyReq {
            engine,
            auth,
            parent_meta: &old_parent_meta,
            child_embed: &mut child_embed,
            pk_con: &pk_con,
            child_pk_col_li: &child_pk_col_li,
            budget,
          })
          .await?;
          if !child_row_li.is_empty() {
            rekey_rows_with_ctx(RekeyRowsReq {
              engine,
              auth,
              bridge,
              old_meta: old_child_meta,
              old_store: old_child_store,
              new_meta: &child_embed.meta,
              pk_col_li: &child_pk_col_li,
              row_li: child_row_li,
              budget,
            })
            .await?;
            rollback
              .rekeyed_li
              .push((old_child_meta.clone(), child_embed.meta.clone()));
          }
          flush_alter_table_ext(engine, auth, &mut child_embed, budget).await?;
          rollback.flushed_kv = true;
          let child_name = child_embed.meta.name.to_string();
          engine.catalog.dir.borrow_mut().insert_table(
            auth.org_id,
            auth.db_id,
            child_name,
            child_embed.clone(),
          );
          engine.evict_table_store(&child_embed.meta);
        }
      } else if let Some((_, old_store, row_li)) = scanned_targets.first()
        && !row_li.is_empty()
      {
        rekey_rows_with_ctx(RekeyRowsReq {
          engine,
          auth,
          bridge,
          old_meta: &old_parent_meta,
          old_store,
          new_meta: &embed.meta,
          pk_col_li: &col_li,
          row_li,
          budget,
        })
        .await?;
        rollback
          .rekeyed_li
          .push((old_parent_meta, embed.meta.clone()));
      }
      Ok(())
    }
    Constraint::References {
      table: ref_tbl_node,
      column_li: ref_col_node_li,
      match_type,
      on_update,
      on_delete,
    } => {
      if attrs.no_inherit {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "FOREIGN KEY constraints cannot be marked NO INHERIT",
        ));
      }
      let match_type = checked_fk_match(*match_type)?;
      let on_update = fk_action(*on_update);
      let on_delete = fk_action(*on_delete);
      let col_li = resolve_local_col_li(arena, &embed.meta, tc.column_li)?;
      if col_li.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "FOREIGN KEY constraint requires at least one column",
        ));
      }
      let (ref_table, ref_schema) = parse_ref_target(arena, *ref_tbl_node)?;
      let ref_parts: Vec<String> = match &ref_schema {
        Some(schema_name) => vec![schema_name.to_string(), ref_table.to_string()],
        None => vec![ref_table.to_string()],
      };
      let ref_meta = resolve_ref_meta_for_ddl(engine, auth, &embed.meta, &ref_parts, search_li)?;
      let ref_col_name_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, *ref_col_node_li)
        .into_iter()
        .map(LocalHipStr::from)
        .collect();
      let ref_col_li = resolve_ref_col_li_for_ddl(&ref_meta, &ref_col_name_li)?;
      if col_li.len() != ref_col_li.len() {
        return Err(pg_error(
          "42830",
          "number of referencing and referenced columns for foreign key disagree",
        ));
      }
      for (child_cid, ref_cid) in col_li.iter().zip(&ref_col_li) {
        let Some(child_col) = embed.meta.column(*child_cid) else {
          continue;
        };
        let Some(ref_col) = ref_meta.column(*ref_cid) else {
          continue;
        };
        if !fk_types_compatible(child_col.pg_type, ref_col.pg_type) {
          return Err(pg_error(
            "42804",
            format!(
              "foreign key constraint cannot be implemented: incompatible types {} and {}",
              child_col.pg_type.name(),
              ref_col.pg_type.name()
            ),
          ));
        }
      }
      if !ref_has_matching_unique(&ref_meta, &ref_col_li) {
        return Err(pg_error(
          "42830",
          format!(
            "there is no unique constraint matching given keys for referenced table \"{}\"",
            ref_meta.name.as_str()
          ),
        ));
      }

      let default_base =
        default_col_constraint_name(embed.meta.name.as_str(), &embed.meta, &col_li, "fkey");
      let name = resolve_constraint_name(
        engine,
        auth,
        &embed.meta,
        explicit_name.as_deref(),
        &default_base,
        false,
      )?;
      let fk = ForeignKey {
        name: LocalHipStr::from(name.as_str()),
        col_li: col_li.clone(),
        ref_table: LocalHipStr::from(ref_meta.name.as_str()),
        ref_schema,
        ref_col_name_li,
        on_update,
        on_delete,
        match_type,
      };
      if !attrs.not_valid && !attrs.not_enforced {
        validate_fk_existing_rows_for_ddl(FkExistingReq {
          engine,
          auth,
          bridge,
          parent_meta: &embed.meta,
          fk: &fk,
          ref_meta: &ref_meta,
          ref_col_li: &ref_col_li,
          is_partitioned,
          budget,
        })
        .await?;
      }
      let con_oid = engine
        .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let con = ConstraintMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid: con_oid,
        kind: ConstraintKind::ForeignKey,
        conenforced: !attrs.not_enforced,
        conperiod: false,
        convalidated: !attrs.not_valid,
        col_li: col_li.clone(),
        expr_raw: None,
      };
      let fk_meta = ForeignKeyMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid: con_oid.get(),
        ref_schema_id: ref_meta.schema_id,
        ref_table_id: ref_meta.table_id,
        col_li,
        ref_col_li,
        on_delete,
        on_update,
        match_type,
        deferrable: attrs.deferrable,
        initially_deferred: attrs.initially_deferred,
      };
      embed.meta.constraint_li.push(con.clone());
      embed.meta.foreign_key_li.push(fk_meta.clone());
      embed.fk_li.push(fk.clone());
      *dirty = true;
      if is_partitioned {
        propagate_constraint_to_leaves(LeafPropagateReq {
          engine,
          auth,
          parent_meta: &embed.meta,
          con: &con,
          fk: Some((&fk, &fk_meta)),
          rollback,
          budget,
        })
        .await?;
      }
      Ok(())
    }
    Constraint::NotNull => {
      if attrs.not_valid {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "NOT NULL constraints cannot be marked NOT VALID",
        ));
      }
      let col_li = resolve_local_col_li(arena, &embed.meta, tc.column_li)?;
      let [cid] = col_li.as_slice() else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "NOT NULL constraint requires exactly one column",
        ));
      };
      let col_name = embed
        .meta
        .column(*cid)
        .map_or("col", |c| c.name.as_str())
        .to_owned();
      let name = resolve_constraint_name(
        engine,
        auth,
        &embed.meta,
        explicit_name.as_deref(),
        &format!("{}_{}_not_null", embed.meta.name.as_str(), col_name),
        false,
      )?;
      let target_meta_li = collect_target_meta_li(engine, auth, &embed.meta, is_partitioned);
      for target_meta in &target_meta_li {
        let store =
          TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
        let target_cid = if target_meta.table_id == embed.meta.table_id {
          *cid
        } else {
          map_parent_col_id(&embed.meta, target_meta, *cid)
        };
        let row_li = scan_rows_with_ctx(engine, bridge, &store, &[target_cid], budget).await?;
        for (_, val_li) in &row_li {
          if val_li
            .iter()
            .find(|(id, _)| *id == target_cid)
            .is_none_or(|(_, val)| val.is_null())
          {
            let target_col_name = target_meta
              .column(target_cid)
              .map_or(col_name.as_str(), |c| c.name.as_str());
            return Err(Box::new(
              PgDiag::new(
                SQLSTATE_NOT_NULL_VIOLATION,
                format!(
                  "column \"{target_col_name}\" of relation \"{}\" contains null values",
                  target_meta.name.as_str()
                ),
              )
              .with_table(target_meta.name.as_str())
              .with_column(target_col_name),
            ));
          }
        }
      }
      if let Some(col) = embed.meta.column_li.iter_mut().find(|c| c.col_id == *cid) {
        col.not_null = true;
      }
      let con_oid = engine
        .alloc_nonzero_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      let con = ConstraintMeta {
        name: LocalHipStr::from(name.as_str()),
        pg_oid: con_oid,
        kind: ConstraintKind::NotNull,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: vec![*cid],
        expr_raw: None,
      };
      embed.meta.constraint_li.push(con.clone());
      *dirty = true;
      if is_partitioned && !attrs.no_inherit {
        propagate_constraint_to_leaves(LeafPropagateReq {
          engine,
          auth,
          parent_meta: &embed.meta,
          con: &con,
          fk: None,
          rollback,
          budget,
        })
        .await?;
      }
      Ok(())
    }
    Constraint::Generated { .. }
    | Constraint::Default(_)
    | Constraint::Generic
    | Constraint::Null
    | Constraint::Identity { .. }
    | Constraint::Collate(_) => Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!(
        "unsupported constraint in ALTER TABLE ... ADD CONSTRAINT: {}",
        text.trim()
      ),
    )),
  }
}
