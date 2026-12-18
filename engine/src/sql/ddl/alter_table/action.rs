//! ALTER TABLE non-partition action handlers.

use super::*;

pub(super) async fn apply_alter_action<B: KvClient, F: Fn(&[&str]) -> Option<u32>>(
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
  } = state;
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li: _,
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
      let Some(col) = embed
        .meta
        .column_li
        .iter_mut()
        .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!("column \"{col_name}\" of relation \"{table_name}\" does not exist"),
        ));
      };
      let old_col = col.clone();
      let mut set_not_null = false;
      let mut type_changed = false;
      match &action.detail {
        AlterActionDetail::SetDefault(expr) => {
          let default_sql = arena.expr(*expr).span().slice(sql);
          col.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
        }
        AlterActionDetail::DropDefault => col.default_val = None,
        AlterActionDetail::SetNotNull => {
          if !old_col.not_null {
            col.not_null = true;
            set_not_null = true;
          }
        }
        AlterActionDetail::DropNotNull => col.not_null = false,
        AlterActionDetail::None => {
          if let Some(Node::Type(tn)) = action.definition.map(|id| arena.node(id)) {
            let (ty, elem, enum_type_oid, typmod) =
              resolve_column_type_node(engine, tn, arena, resolve_enum)?;
            col.pg_type = ty;
            col.elem_type = elem;
            col.enum_type_oid = enum_type_oid;
            col.typmod = typmod;
            type_changed = col.pg_type != old_col.pg_type
              || col.elem_type != old_col.elem_type
              || col.enum_type_oid != old_col.enum_type_oid;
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
              let (ty, elem, enum_type_oid, typmod) =
                resolve_column_type_node(engine, tn, &parsed_ty.arena, resolve_enum)?;
              col.pg_type = ty;
              col.elem_type = elem;
              col.enum_type_oid = enum_type_oid;
              col.typmod = typmod;
              type_changed = col.pg_type != old_col.pg_type
                || col.elem_type != old_col.elem_type
                || col.enum_type_oid != old_col.enum_type_oid;
            }
          }
        }
        _ => {}
      }
      let new_col = col.clone();
      if set_not_null || type_changed {
        let mut scan_meta = embed.meta.clone();
        if let Some(slot) = scan_meta
          .column_li
          .iter_mut()
          .find(|column| column.col_id == old_col.col_id)
        {
          *slot = old_col;
        }
        exec_validate_column_rewrite(ColumnRewriteReq {
          engine,
          bridge,
          scan_meta: &scan_meta,
          target: &new_col,
          check_not_null: set_not_null,
          check_type: type_changed,
          budget,
        })
        .await?;
      }
      *dirty = true;
    }
    AlterActionKind::AddColumn => {
      let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) else {
        return Ok(ActionFlow::Continue);
      };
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
      let col_name = col_def.name.as_str();
      let header = sql
        .get(action.span.start() as usize..col_def.span.start() as usize)
        .unwrap_or_default();
      // `ADD COLUMN IF NOT EXISTS` is a no-op when a live column already exists.
      if has_word_seq(header, &["if", "not", "exists"])
        && embed
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(col_name))
      {
        return Ok(ActionFlow::Continue);
      }
      if !col_name.is_empty() {
        if *dirty {
          flush_alter_table_ext(engine, auth, embed, budget).await?;
          *dirty = false;
        }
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
        // Column constraints of the new definition carry the default and
        // nullability that later inserts depend on.
        apply_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta);
        exec_add_column_online(engine, auth, bridge, embed, meta, budget).await?;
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
          *dirty = false;
        }
        // PostgreSQL drops every index and constraint that depends on the
        // dropped column; leaving them behind makes later inserts require a
        // value for a column that no longer exists.
        let prev_constraint_len = embed.meta.constraint_li.len();
        embed.meta.constraint_li.retain(|item| {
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
        });
        let constraints_changed = embed.meta.constraint_li.len() != prev_constraint_len;
        let retained_constraint_li = embed.meta.constraint_li.clone();

        let mut dropped_index_id_li = Vec::new();
        for index in &embed.meta.index_li {
          if index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id) {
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
          embed.meta = report.meta;
        }
        let report = executor
          .drop_column(&embed.meta, col_id, call)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        embed.meta = report.meta;
        engine.catalog.kv.cache().remove(TableKey::new(
          auth.org_id,
          auth.db_id,
          embed.meta.schema_id,
          embed.meta.table_id,
        ));
        engine
          .catalog
          .table_store
          .borrow_mut()
          .remove(&embed.meta.table_id);
        if constraints_changed {
          embed.meta.constraint_li = retained_constraint_li;
          *dirty = true;
        }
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
      let before = embed.meta.constraint_li.len();
      embed
        .meta
        .constraint_li
        .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
      if embed.meta.constraint_li.len() == before
        && !has_word_seq(action_name_prefix(arena, sql, action), &["if", "exists"])
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("constraint \"{cname}\" of relation \"{table_name}\" does not exist"),
        ));
      }
      *dirty = true;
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
        *dirty = false;
      }
      // `OWNER TO` commits directly to storage; refresh local owner & version
      // so later actions in the same statement CAS against the new version.
      exec_alter_table_owner(engine, auth, schema_id, table_name, &owner_name, budget).await?;
      if let Some((owner, table_version)) = engine
        .catalog
        .dir
        .borrow()
        .table_in(auth.org_id, auth.db_id, schema_id, table_name)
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
