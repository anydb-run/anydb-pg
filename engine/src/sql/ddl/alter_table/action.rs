//! ALTER TABLE non-partition action handlers.

use anydb_base::DatabaseId;
use anydb_index::compile_expr;

use super::*;
use crate::{
  engine::OrgId,
  sql::ddl::{alter_col::sync_missing_val_for_type, alter_constraint::rekey_back_to_implicit},
};

/// Whether an index expression or partial predicate references `col_id`.
///
/// Stored index expressions address permanent column identifiers, so compile
/// the binary payload and inspect its referenced column list. Malformed
/// payloads are treated as dependent so a broken index is never left behind.
fn index_expr_refs_col(index: &IndexMeta, live_col_li: &[ColId], col_id: ColId) -> bool {
  [index.expr_raw.as_deref(), index.pred_raw.as_deref()]
    .into_iter()
    .flatten()
    .any(|raw| match compile_expr(raw, live_col_li.to_vec()) {
      Ok(plan) => plan.referenced_col_li().contains(&col_id),
      Err(_) => true,
    })
}

/// Returns the first child constraint name whose foreign key targets the
/// primary-key columns of `embed`.
fn pk_incoming_fk_child<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  embed: &EmbedTable,
  pk_col_li: &[ColId],
) -> Option<String> {
  let pk_name_li: Vec<&str> = pk_col_li
    .iter()
    .filter_map(|cid| embed.meta.column(*cid).map(|col| col.name.as_str()))
    .collect();
  let incoming = engine.catalog.dir.borrow().incoming_fk_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id,
  );
  incoming.into_iter().find_map(|item| {
    let fk = &item.fk;
    let targets_pk = fk.ref_col_name_li.is_empty()
      || (fk.ref_col_name_li.len() == pk_name_li.len()
        && fk.ref_col_name_li.iter().all(|name| {
          pk_name_li
            .iter()
            .any(|pk| name.as_str().eq_ignore_ascii_case(pk))
        }));
    if !targets_pk {
      return None;
    }
    // A self-referencing foreign key dropped earlier in the same ALTER TABLE
    // is no longer present in the local descriptor.
    if item.child.table_id == embed.meta.table_id
      && !embed
        .fk_li
        .iter()
        .any(|live| live.name.as_str().eq_ignore_ascii_case(fk.name.as_str()))
    {
      return None;
    }
    Some(item.child.name.to_string())
  })
}

pub(super) async fn apply_alter_action<
  B: KvStore + Clone + 'static,
  F: Fn(&[&str]) -> Option<u32>,
>(
  ctx: &DdlCtx<'_, '_, B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  target: ActionRef<'_>,
  state: ActionState<'_>,
  resolve_enum: &F,
) -> PgResult<ActionFlow> {
  let ActionRef {
    action,
    text,
    schema_id,
    table_name,
  } = target;
  let ActionState {
    embed,
    dirty,
    rollback,
    ext_index_drop_li,
    defer_publish,
    prepared_add,
  } = state;
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  match action.kind {
    AlterActionKind::RowLevelSecurity => {
      require_table_owner(
        auth,
        embed.meta.owner,
        table_name,
        "change row level security",
      )?;
      match action.detail {
        AlterActionDetail::RowLevelSecurity(RlsToggle::Disable) => embed.meta.rls = false,
        AlterActionDetail::RowLevelSecurity(RlsToggle::NoForce) => {
          embed.meta.force_rls = false;
        }
        AlterActionDetail::RowLevelSecurity(RlsToggle::Force) => embed.meta.force_rls = true,
        AlterActionDetail::RowLevelSecurity(RlsToggle::Enable) => embed.meta.rls = true,
        _ => {}
      }
      *dirty = true;
    }
    AlterActionKind::AlterColumn => {
      let col_name = node_list_name(arena, action.name).unwrap_or_default();
      if col_name.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "ALTER COLUMN requires a column name",
        ));
      }
      let Some(col_idx) = embed
        .meta
        .column_li
        .iter()
        .position(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!("column \"{col_name}\" of relation \"{table_name}\" does not exist"),
        ));
      };
      let old_col = embed.meta.column_li[col_idx].clone();
      let mut new_col = old_col.clone();
      let mut set_not_null = false;
      let mut type_changed = false;
      match &action.detail {
        AlterActionDetail::SetDefault(expr) => {
          let default_sql = arena.expr(*expr).span().slice(sql);
          new_col.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
        }
        AlterActionDetail::DropDefault => new_col.default_val = None,
        AlterActionDetail::SetNotNull => {
          if !old_col.not_null {
            new_col.not_null = true;
            set_not_null = true;
          }
        }
        AlterActionDetail::DropNotNull => {
          let in_pk = embed.meta.constraint_li.iter().any(|con| {
            con.kind == ConstraintKind::PrimaryKey && con.col_li.contains(&old_col.col_id)
          });
          if in_pk {
            return Err(pg_error(
              "42P16",
              format!("column \"{col_name}\" of relation \"{table_name}\" is in a primary key"),
            ));
          }
          new_col.not_null = false;
        }
        AlterActionDetail::None => {
          let resolved = if let Some(Node::Type(tn)) = action.definition.map(|id| arena.node(id)) {
            Some(resolve_column_type_node(engine, tn, arena, resolve_enum)?)
          } else if let Some(rest) = strip_kw_prefix(&action.tail, &["set", "data", "type"]) {
            let synth = format!("ALTER TABLE _t ALTER COLUMN _c TYPE {rest}");
            if let Ok(parsed_ty) = parse(&synth)
              && let Some(&stmt_id) = parsed_ty.stmt_li.first()
              && let Stmt::Alter(sub_alter) = parsed_ty.stmt(stmt_id)
              && let AlterObject::Table(sub_tbl) = &sub_alter.object
              && let Some(&sub_act_id) = parsed_ty.arena.list_slice(sub_tbl.action_li).first()
              && let Node::AlterAction(sub_act) = parsed_ty.arena.node(sub_act_id)
              && let Some(Node::Type(tn)) = sub_act.definition.map(|id| parsed_ty.arena.node(id))
            {
              Some(resolve_column_type_node(
                engine,
                tn,
                &parsed_ty.arena,
                resolve_enum,
              )?)
            } else {
              None
            }
          } else {
            None
          };
          if let Some((ty, elem, enum_type_oid, typmod)) = resolved {
            new_col.pg_type = ty;
            new_col.elem_type = elem;
            new_col.enum_type_oid = enum_type_oid;
            new_col.typmod = typmod;
            type_changed = new_col.pg_type != old_col.pg_type
              || new_col.elem_type != old_col.elem_type
              || new_col.enum_type_oid != old_col.enum_type_oid
              || new_col.typmod != old_col.typmod;
          }
        }
        _ => {}
      }
      if set_not_null || type_changed {
        exec_validate_column_rewrite(ColumnRewriteReq {
          engine,
          auth,
          bridge,
          scan_meta: &embed.meta,
          old_col: &old_col,
          target: &new_col,
          check_not_null: set_not_null,
          check_type: type_changed,
          budget,
        })
        .await?;
        if type_changed {
          sync_missing_val_for_type(&old_col, &mut new_col)?;
        }
      }
      embed.meta.column_li[col_idx] = new_col;
      *dirty = true;
    }
    AlterActionKind::AddColumn => {
      let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) else {
        return Ok(ActionFlow::Continue);
      };
      let col_name = col_def.name.as_str();
      let header = sql
        .get(action.span.start() as usize..col_def.span.start() as usize)
        .unwrap_or_default();
      let existing_col = embed
        .meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str() == col_name)
        .map(|col| (col.col_id, col.state));
      // `ADD COLUMN IF NOT EXISTS` is a no-op when a live column with the exact
      // normalized identifier already exists.
      if has_word_seq(header, &["if", "not", "exists"]) && existing_col.is_some() {
        return Ok(ActionFlow::Continue);
      }
      if !col_name.is_empty() {
        if *dirty && !defer_publish {
          flush_alter_table_ext(engine, auth, embed, budget).await?;
          rollback.kv_touched = true;
          *dirty = false;
        }
        let prepared = match prepared_add {
          Some(p) => p,
          None => {
            let next_col_id = ColId::new(
              embed
                .meta
                .column_li
                .iter()
                .map(|c| c.col_id.get())
                .max()
                .unwrap_or(0)
                .saturating_add(1),
            );
            let (ty, elem_type, enum_type_oid, typmod) = match arena.node(col_def.type_name) {
              Node::Type(tn) => resolve_column_type_node(engine, tn, arena, resolve_enum)?,
              _ => (SqlType::Text, None, None, -1),
            };
            let mut meta = ColumnMeta::new(next_col_id, col_name, ty);
            // Preserve the declared `bit(n)` / `varbit(n)` width so inserts and
            // index predicate evaluation keep the full bit string.
            meta.typmod = typmod;
            if let Some(elem) = elem_type {
              meta = meta.with_elem_type(elem);
            }
            meta.enum_type_oid = enum_type_oid;
            // Explicitly bind every inline column constraint (rejecting
            // unsupported clauses with `0A000` before any catalog write).
            let bound = bind_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta)?;
            prepare_add_column(
              AddColEnv {
                engine,
                auth,
                bridge,
                budget,
              },
              &embed.meta,
              meta,
              &bound.pending_li,
              search_li,
            )
            .await?
          }
        };
        let env = AddColEnv {
          engine,
          auth,
          bridge,
          budget,
        };
        let add_ctx = AddColCtx {
          embed,
          rollback,
          dirty,
        };
        if defer_publish {
          stage_and_apply_add_column(env, add_ctx, prepared).await?;
        } else {
          exec_add_column_online(env, add_ctx, prepared).await?;
        }
      }
    }
    AlterActionKind::DropColumn => {
      let col_name = node_list_name(arena, action.name).unwrap_or_default();
      // A generated column that reads the dropped column is a dependent
      // object, matching PostgreSQL's RESTRICT behaviour.
      let dropped_name = col_name.to_ascii_lowercase();
      for col in &embed.meta.column_li {
        if col.dropped
          || col.attgenerated == GeneratedKind::None
          || col.name.as_str().eq_ignore_ascii_case(&col_name)
        {
          continue;
        }
        if let Some(OwnedDatum::Text(expr)) = &col.default_val
          && ident_in_text(expr.as_str(), &dropped_name)
        {
          return Err(pg_error(
            "2BP01",
            format!("cannot drop column \"{col_name}\" because other objects depend on it"),
          ));
        }
      }
      let dropped_col = embed
        .meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
        .map(|col| col.col_id);
      if let Some(col_id) = dropped_col {
        if *dirty {
          flush_alter_table_ext(engine, auth, embed, budget).await?;
          rollback.kv_touched = true;
          *dirty = false;
        }
        // PostgreSQL drops every index and constraint that depends on the
        // dropped column; leaving them behind makes later inserts require a
        // value for a column that no longer exists, and leaving a primary key
        // constraint referencing a dropped column violates descriptor layout.
        let dropped_pk_con = embed
          .meta
          .constraint_li
          .iter()
          .find(|item| item.kind == ConstraintKind::PrimaryKey && item.col_li.contains(&col_id))
          .cloned();
        if let Some(pk_con) = &dropped_pk_con
          && let Some(child) = pk_incoming_fk_child(engine, auth, embed, &pk_con.col_li)
        {
          return Err(pg_error(
            "2BP01",
            format!("cannot drop column \"{col_name}\" because table \"{child}\" depends on it"),
          ));
        }
        let prev_constraint_len = embed.meta.constraint_li.len();
        let retained_constraint_li: Vec<_> = embed
          .meta
          .constraint_li
          .iter()
          .filter(|item| {
            if item.col_li.contains(&col_id) {
              return false;
            }
            // Table-level CHECK constraints carry no column list, so detect
            // references to the dropped column inside the stored expression.
            if item.kind == ConstraintKind::Check
              && let Some(raw) = item.expr_raw.as_deref()
              && let Ok(expr) = from_utf8(raw)
            {
              return !ident_in_text(expr, &dropped_name);
            }
            true
          })
          .cloned()
          .collect();
        let constraints_changed = retained_constraint_li.len() != prev_constraint_len;
        let prev_fk_len = embed.fk_li.len();
        let prev_fk_meta_len = embed.meta.foreign_key_li.len();
        let retained_foreign_key_li: Vec<_> = embed
          .meta
          .foreign_key_li
          .iter()
          .filter(|fk| !fk.col_li.contains(&col_id))
          .cloned()
          .collect();
        embed.fk_li.retain(|fk| !fk.col_li.contains(&col_id));
        let fk_changed =
          embed.fk_li.len() != prev_fk_len || retained_foreign_key_li.len() != prev_fk_meta_len;

        let live_col_li: Vec<ColId> = embed
          .meta
          .column_li
          .iter()
          .filter(|col| !col.dropped)
          .map(|col| col.col_id)
          .collect();
        let mut dropped_index_id_li = Vec::new();
        for index in &embed.meta.index_li {
          if index.key_col_li.contains(&col_id)
            || index.include_col_li.contains(&col_id)
            || index_expr_refs_col(index, &live_col_li, col_id)
          {
            dropped_index_id_li.push(index.index_id);
            if !index.is_btree() {
              ext_index_drop_li.push((
                index.name.to_string(),
                matches!(index.kind, IndexKind::Gin { .. }),
              ));
            }
          }
        }

        let executor = engine
          .ddl_executor()
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        let call = DdlCall {
          budget,
          abort: &abort,
        };
        for index_id in dropped_index_id_li {
          let report = executor
            .drop_index(&embed.meta, index_id, call)
            .await
            .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
          rollback.kv_touched = true;
          embed.meta = report.meta;
        }
        // If the dropped column belongs to the primary key, rekey rows back to
        // implicit handles before publishing the constraint removal so the
        // physical layout and descriptor stay aligned.
        if dropped_pk_con.is_some() {
          let pk_meta = embed.meta.clone();
          let mut implicit_meta = embed.meta.clone();
          implicit_meta.constraint_li = retained_constraint_li.clone();
          implicit_meta.foreign_key_li = retained_foreign_key_li.clone();
          rekey_back_to_implicit(engine, auth, bridge, &pk_meta, &implicit_meta, budget).await?;
          rollback.kv_touched = true;
          embed.meta = implicit_meta;
          flush_alter_table_ext(engine, auth, embed, budget).await?;
        } else if constraints_changed || fk_changed {
          embed.meta.constraint_li = retained_constraint_li;
          embed.meta.foreign_key_li = retained_foreign_key_li;
          flush_alter_table_ext(engine, auth, embed, budget).await?;
          rollback.kv_touched = true;
        }
        let report = executor
          .drop_column(&embed.meta, col_id, call)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        rollback.kv_touched = true;
        embed.meta = report.meta;
        engine.catalog.kv.cache().remove(TableKey::new(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          embed.meta.schema_id,
          embed.meta.table_id,
        ));
        engine
          .catalog
          .table_store
          .borrow_mut()
          .remove(&embed.meta.table_id);
        if embed.identity_col == Some(col_id) {
          embed.identity_col = None;
          embed.meta.identity_col = None;
          *dirty = true;
        }
        // A `SERIAL`/identity sequence owned by the dropped column is a
        // dependent object, so it must disappear with the column.
        drop_owned_sequence_li(engine, auth, embed.meta.table_id, col_id, budget).await?;
      } else if !has_word_seq(action_name_prefix(arena, sql, action), &["if", "exists"]) {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!("column \"{col_name}\" of relation \"{table_name}\" does not exist"),
        ));
      }
    }
    AlterActionKind::DropConstraint => {
      let cname = node_list_name(arena, action.name).unwrap_or_default();
      let Some(con_idx) = embed
        .meta
        .constraint_li
        .iter()
        .position(|c| c.name.as_str().eq_ignore_ascii_case(&cname))
      else {
        if has_word_seq(action_name_prefix(arena, sql, action), &["if", "exists"]) {
          return Ok(ActionFlow::Continue);
        }
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("constraint \"{cname}\" of relation \"{table_name}\" does not exist"),
        ));
      };
      let con = embed.meta.constraint_li[con_idx].clone();
      match con.kind {
        ConstraintKind::ForeignKey => {
          embed.meta.constraint_li.remove(con_idx);
          embed
            .meta
            .foreign_key_li
            .retain(|fk| !fk.name.as_str().eq_ignore_ascii_case(&cname));
          embed
            .fk_li
            .retain(|fk| !fk.name.as_str().eq_ignore_ascii_case(&cname));
          *dirty = true;
        }
        ConstraintKind::Unique => {
          let backing_index = embed
            .meta
            .index_li
            .iter()
            .find(|idx| idx.unique && idx.name.as_str().eq_ignore_ascii_case(&cname))
            .cloned();
          if let Some(index) = backing_index {
            if *dirty {
              flush_alter_table_ext(engine, auth, embed, budget).await?;
              rollback.kv_touched = true;
              *dirty = false;
            }
            let executor = engine
              .ddl_executor()
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            let report = executor
              .drop_index(&embed.meta, index.index_id, call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            rollback.kv_touched = true;
            embed.meta = report.meta;
            embed
              .meta
              .constraint_li
              .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
            if !index.is_btree() {
              ext_index_drop_li.push((
                index.name.to_string(),
                matches!(index.kind, IndexKind::Gin { .. }),
              ));
            }
            engine.evict_table_store(&embed.meta);
          } else {
            embed.meta.constraint_li.remove(con_idx);
          }
          *dirty = true;
        }
        ConstraintKind::PrimaryKey => {
          if let Some(child) = pk_incoming_fk_child(engine, auth, embed, &con.col_li) {
            return Err(pg_error(
              "2BP01",
              format!("cannot drop constraint \"{cname}\" because table \"{child}\" depends on it"),
            ));
          }
          if *dirty {
            flush_alter_table_ext(engine, auth, embed, budget).await?;
            rollback.kv_touched = true;
            *dirty = false;
          }
          let pk_meta = embed.meta.clone();
          let mut implicit_meta = embed.meta.clone();
          implicit_meta.constraint_li.remove(con_idx);
          rekey_back_to_implicit(engine, auth, bridge, &pk_meta, &implicit_meta, budget).await?;
          rollback.kv_touched = true;
          embed.meta = implicit_meta;
          *dirty = true;
        }
        _ => {
          embed.meta.constraint_li.remove(con_idx);
          *dirty = true;
        }
      }
    }
    AlterActionKind::Owner => {
      let AlterActionDetail::Owner(role_li) = &action.detail else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "OWNER TO requires a role name",
        ));
      };
      let owner_name = node_list_name(arena, *role_li)?;
      if *dirty {
        flush_alter_table_ext(engine, auth, embed, budget).await?;
        rollback.kv_touched = true;
        *dirty = false;
      }
      // `OWNER TO` commits directly to storage; refresh local owner & version
      // so later actions in the same statement CAS against the new version.
      exec_alter_table_owner(engine, auth, schema_id, table_name, &owner_name, budget).await?;
      rollback.kv_touched = true;
      if let Some((owner, table_version)) = engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          table_name,
        )
        .map(|entry| (entry.meta.owner, entry.meta.table_version))
      {
        embed.meta.owner = owner;
        embed.meta.table_version = table_version;
      }
    }
    AlterActionKind::Rename => {
      if let Some((old_n, new_n)) = rename_column_target(text) {
        for col in &mut embed.meta.column_li {
          if col.name.as_str().eq_ignore_ascii_case(&old_n) {
            col.name = LocalHipStr::from(new_n.as_str());
          }
        }
        *dirty = true;
      } else {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "unsupported RENAME clause",
        ));
      }
    }
    AlterActionKind::AttachPartition => {
      return super::attach::attach_partition(ctx, bridge, action, table_name, embed, dirty).await;
    }
    AlterActionKind::DetachPartition => {
      return super::detach::detach_partition(ctx, bridge, action, table_name, embed, dirty).await;
    }
    AlterActionKind::TriggerState => {
      let AlterActionDetail::TriggerState { enable, target } = &action.detail else {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!("unsupported ALTER TABLE action: {}", text.trim()),
        ));
      };
      if !action.tail.trim().is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          format!("syntax error at or near \"{}\"", action.tail.trim()),
        ));
      }
      if *dirty {
        flush_alter_table_ext(engine, auth, embed, budget).await?;
        rollback.kv_touched = true;
        *dirty = false;
      }
      let new_enable = match enable {
        ParserTriggerEnable::Origin => TriggerEnable::Origin,
        ParserTriggerEnable::Replica => TriggerEnable::Replica,
        ParserTriggerEnable::Always => TriggerEnable::Always,
        ParserTriggerEnable::Disabled => TriggerEnable::Disabled,
      };
      let target_name = match target {
        ParserTriggerTarget::Named => Some(node_list_name(arena, action.name)?),
        ParserTriggerTarget::All | ParserTriggerTarget::User => None,
      };
      exec_alter_trigger_state(
        engine,
        auth,
        AlterTriggerStateReq {
          schema_id,
          rel_id: embed.meta.table_id.get(),
          rel_name: table_name,
          target_name: target_name.as_deref(),
          new_enable,
        },
        budget,
      )
      .await?;
      rollback.kv_touched = true;
    }
    AlterActionKind::AddConstraint => {
      exec_add_constraint(AddConstraintReq {
        ctx,
        bridge,
        action,
        text,
        embed,
        dirty,
        rollback,
      })
      .await?;
    }
    AlterActionKind::ValidateConstraint => {
      exec_validate_constraint(ValidateConstraintReq {
        ctx,
        bridge,
        action,
        embed,
        dirty,
        rollback,
      })
      .await?;
    }
    _ => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("unsupported ALTER TABLE action: {}", text.trim()),
      ));
    }
  }
  Ok(ActionFlow::Continue)
}
