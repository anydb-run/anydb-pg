//! ALTER TABLE column, constraint and partition actions.

use core::slice;

use anydb_base::{DatabaseId, tso_physical_ms};
use anydb_ddl::{DdlCall, HnswBuildCall, HnswBuildTarget, IndexBuildReq};
use anydb_partition::{
  Error as PartError, PartBound, PartValue, PartitionDirectory, PartitionHost,
};
use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_CHECK_VIOLATION, SQLSTATE_NOT_NULL_VIOLATION,
};
use anydb_pg_parser::{AlterAction, AlterActionDetail, RlsToggle, parse};
use anydb_spi_kv::KvStore;
use anydb_trigger::RowImage;

use super::{
  acl_owner_to::exec_alter_table_owner,
  alter_col::{
    AddColCtx, AddColEnv, ColumnRewriteReq, PreparedAddCol, exec_add_column_online,
    exec_validate_column_rewrite, flush_alter_table_ext, prepare_add_column,
    stage_and_apply_add_column,
  },
  alter_constraint::{
    AddConstraintReq, AlterRollbackState, ValidateConstraintReq, exec_add_constraint,
    exec_validate_constraint,
  },
  alter_object::{
    alloc_child_index_id, alter_table_rename, alter_table_set_schema, map_parent_col_id,
    remap_constraint_for_child, remap_index_for_child, rename_column_target, rename_to_target,
  },
  alter_table_util::bind_column_constraint_li,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  gin_host::{EmbedGinCfg, EmbedGinHost},
  index_build::{compile_index_spec, index_row_from_val_li},
  parse_table::{column_typmod, ident_in_text},
  parse_util::{column_type, node_list_name},
  partition_spec::part_bound_from_ast,
  policy_trigger::{exec_alter_trigger_state, resolve_trigger_relation},
  prelude::*,
  storage::drop_owned_sequence_li,
};
use crate::{
  engine::OrgId,
  sql::dml_host::{pl_diag_err, require_persistable_column_type, scan::scan_table_all},
  tier2::{GinDocAllocator, datum_to_part_value},
};

mod action;
mod attach;
mod attach_check;
mod detach;

use action::apply_alter_action;
pub(super) use attach_check::validate_unique_index_row_li;

/// Immutable references identifying one ALTER TABLE action.
pub(super) struct ActionRef<'a> {
  pub(super) action: &'a AlterAction,
  pub(super) text: &'a str,
  pub(super) schema_id: SchemaId,
  pub(super) table_name: &'a str,
}

/// Mutable state threaded through one ALTER TABLE action.
pub(super) struct ActionState<'a> {
  pub(super) embed: &'a mut EmbedTable,
  pub(super) dirty: &'a mut bool,
  pub(super) rollback: &'a mut AlterRollbackState,
  pub(super) ext_index_drop_li: &'a mut Vec<(String, bool)>,
  pub(super) defer_publish: bool,
  pub(super) prepared_add: Option<PreparedAddCol>,
}

/// Control flow returned by one ALTER TABLE action handler.
pub(super) enum ActionFlow {
  Continue,
  Stop,
}

pub(super) async fn exec_alter_table<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  tbl: &AlterTable,
  if_exists: bool,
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
  let table_parts = node_list_part_li(arena, tbl.name);
  let all_trigger_state = {
    let action_li = arena.list_slice(tbl.action_li);
    !action_li.is_empty()
      && action_li.iter().all(|id| {
        matches!(
          arena.node(*id),
          Node::AlterAction(action)
            if action.kind == AlterActionKind::TriggerState
              && matches!(action.detail, AlterActionDetail::TriggerState { .. })
        )
      })
  };
  let resolved_table =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
    });
  if resolved_table.is_none() && all_trigger_state {
    let target = resolve_trigger_relation(engine, auth, &table_parts, search_li)?;
    if target.is_materialized {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{}\" is a materialized view", target.name),
      ));
    }
    require_table_owner(auth, target.owner, &target.name, "alter table")?;
    for &action_id in arena.list_slice(tbl.action_li) {
      let Node::AlterAction(action) = arena.node(action_id) else {
        continue;
      };
      if !action.tail.trim().is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          format!("syntax error at or near \"{}\"", action.tail.trim()),
        ));
      }
      if let AlterActionDetail::TriggerState {
        enable,
        target: sel,
      } = &action.detail
      {
        let new_enable = match enable {
          ParserTriggerEnable::Origin => TriggerEnable::Origin,
          ParserTriggerEnable::Replica => TriggerEnable::Replica,
          ParserTriggerEnable::Always => TriggerEnable::Always,
          ParserTriggerEnable::Disabled => TriggerEnable::Disabled,
        };
        let target_name = match sel {
          ParserTriggerTarget::Named => Some(node_list_name(arena, action.name)?),
          ParserTriggerTarget::All | ParserTriggerTarget::User => None,
        };
        exec_alter_trigger_state(
          engine,
          auth,
          AlterTriggerStateReq {
            schema_id: target.schema_id,
            rel_id: target.rel_id,
            rel_name: &target.name,
            target_name: target_name.as_deref(),
            new_enable,
          },
          budget,
        )
        .await?;
      }
    }
    return Ok(());
  }
  let (schema_id, table_name) = match resolved_table {
    Some(resolved) => resolved,
    None if if_exists => return Ok(()),
    None => {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      ));
    }
  };
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Set {
      let text = action.span.slice(sql).trim();
      if text
        .get(..10)
        .is_some_and(|head| head.eq_ignore_ascii_case("set schema"))
      {
        let dest = text.get(10..).unwrap_or_default().trim().trim_matches('"');
        return alter_table_set_schema(engine, auth, schema_id, &table_name, dest, budget).await;
      }
    }
    if action.kind == AlterActionKind::Rename {
      let text = action.span.slice(sql);
      if arena.list_slice(tbl.action_li).len() == 1
        && let Some(new_name) = rename_to_target(text)
      {
        return alter_table_rename(engine, auth, schema_id, &table_name, &new_name, budget).await;
      }
    }
  }
  let (schema_lookup, enum_lookup) = {
    let dir = engine.catalog.dir.borrow();
    let schema_lookup: Vec<(String, SchemaId)> = dir
      .schema_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .map(|schema| (schema.name.as_str().to_owned(), schema.schema_id))
      .collect();
    let enum_lookup: Vec<(SchemaId, String, u32)> = dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .map(|item| (item.schema_id, item.name.as_str().to_owned(), item.pg_oid))
      .collect();
    (schema_lookup, enum_lookup)
  };
  let resolve_enum = |part_li: &[&str]| -> Option<u32> {
    let name = *part_li.last()?;
    let schema_id = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      schema_lookup
        .iter()
        .find(|(schema, _)| schema == schema_name)
        .map(|(_, id)| *id)?
    } else {
      let mut found = None;
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.principal_name.as_ref()
        } else {
          entry.as_str()
        };
        if let Some((_, id)) = schema_lookup.iter().find(|(schema, _)| schema == candidate)
          && enum_lookup
            .iter()
            .any(|(sid, type_name, _)| sid == id && type_name == name)
        {
          found = Some(*id);
          break;
        }
      }
      found?
    };
    enum_lookup
      .iter()
      .find(|(sid, type_name, _)| *sid == schema_id && type_name == name)
      .map(|(_, _, oid)| *oid)
  };

  // Mutate a clone so storage can commit before the directory is updated.
  let mut embed = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &table_name,
    )
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, embed.meta.owner, &table_name, "alter table")?;
  let action_slice = arena.list_slice(tbl.action_li);
  let defer_publish = action_slice.len() > 1;
  // Phase 1 (multi-action statements): validate every ADD COLUMN definition,
  // bind/evaluate non-volatile defaults, and pre-check inline constraints
  // before any catalog write or staging mutation runs.
  let mut prepared_add_li: Vec<Option<PreparedAddCol>> = Vec::with_capacity(action_slice.len());
  if defer_publish {
    let mut pre_next_col_id = embed
      .meta
      .column_li
      .iter()
      .map(|c| c.col_id.get())
      .max()
      .unwrap_or(0);
    let mut pre_names: Vec<String> = embed
      .meta
      .column_li
      .iter()
      .filter(|c| !c.dropped)
      .map(|c| c.name.to_string())
      .collect();
    let mut pre_has_pk = embed
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::PrimaryKey);
    for &action_id in action_slice {
      let Node::AlterAction(action) = arena.node(action_id) else {
        prepared_add_li.push(None);
        continue;
      };
      if action.kind == AlterActionKind::DropColumn {
        let drop_name = node_list_name(arena, action.name).unwrap_or_default();
        if !drop_name.is_empty() {
          pre_names.retain(|existing| !existing.eq_ignore_ascii_case(&drop_name));
        }
        prepared_add_li.push(None);
        continue;
      }
      if action.kind != AlterActionKind::AddColumn {
        match action.kind {
          AlterActionKind::RowLevelSecurity
          | AlterActionKind::AlterColumn
          | AlterActionKind::DropConstraint
          | AlterActionKind::Owner
          | AlterActionKind::AttachPartition
          | AlterActionKind::DetachPartition
          | AlterActionKind::AddConstraint
          | AlterActionKind::ValidateConstraint => {}
          AlterActionKind::Rename => {
            let text = action.span.slice(sql);
            if rename_column_target(text).is_none() {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                "unsupported RENAME clause",
              ));
            }
          }
          AlterActionKind::TriggerState => {
            if !matches!(action.detail, AlterActionDetail::TriggerState { .. }) {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!(
                  "unsupported ALTER TABLE action: {}",
                  action.span.slice(sql).trim()
                ),
              ));
            }
          }
          _ => {
            return Err(pg_error(
              SQLSTATE_FEATURE_NOT_SUPPORTED,
              format!(
                "unsupported ALTER TABLE action: {}",
                action.span.slice(sql).trim()
              ),
            ));
          }
        }
        prepared_add_li.push(None);
        continue;
      }
      let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) else {
        prepared_add_li.push(None);
        continue;
      };
      let col_name = col_def.name.as_str();
      if col_name.is_empty() {
        prepared_add_li.push(None);
        continue;
      }
      let header = sql
        .get(action.span.start() as usize..col_def.span.start() as usize)
        .unwrap_or_default();
      let exists = pre_names.iter().any(|existing| existing == col_name);
      if exists && has_word_seq(header, &["if", "not", "exists"]) {
        prepared_add_li.push(None);
        continue;
      }
      if exists {
        return Err(pg_error(
          SQLSTATE_DUPLICATE_COLUMN,
          format!("column \"{col_name}\" of relation \"{table_name}\" already exists"),
        ));
      }
      pre_next_col_id = pre_next_col_id.saturating_add(1);
      let (ty, elem_type, enum_type_oid, typmod) = match arena.node(col_def.type_name) {
        Node::Type(tn) => resolve_column_type_node(engine, tn, arena, &resolve_enum)?,
        _ => (SqlType::Text, None, None, -1),
      };
      let mut meta = ColumnMeta::new(ColId::new(pre_next_col_id), col_name, ty);
      meta.typmod = typmod;
      if let Some(elem) = elem_type {
        meta = meta.with_elem_type(elem);
      }
      meta.enum_type_oid = enum_type_oid;
      let bound = bind_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta)?;
      let adds_pk = bound.pending_li.iter().any(|c| {
        matches!(
          c,
          super::alter_table_util::PendingColConstraint::PrimaryKey { .. }
        )
      });
      if adds_pk && pre_has_pk {
        return Err(pg_error(
          "42P16",
          format!("multiple primary keys for table \"{table_name}\" are not allowed"),
        ));
      }
      if adds_pk {
        pre_has_pk = true;
      }
      let prepared = prepare_add_column(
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
      .await?;
      pre_names.push(col_name.to_owned());
      prepared_add_li.push(Some(prepared));
    }
  } else {
    prepared_add_li.resize_with(action_slice.len(), || None);
  }
  let mut dirty = false;
  let mut rollback = AlterRollbackState::new(embed.clone());
  // GIN and HNSW definitions live in the Tier-2 extension as well, so a
  // dependent column drop must evict them after the descriptor commits.
  let mut ext_index_drop_li: Vec<(String, bool)> = Vec::new();
  let loop_res: PgResult<()> = async {
    for (&action_id, prepared_add) in action_slice.iter().zip(prepared_add_li) {
      let Node::AlterAction(action) = arena.node(action_id) else {
        continue;
      };
      let text = action.span.slice(sql);
      match apply_alter_action(
        ctx,
        bridge,
        ActionRef {
          action,
          text,
          schema_id,
          table_name: &table_name,
        },
        ActionState {
          embed: &mut embed,
          dirty: &mut dirty,
          rollback: &mut rollback,
          ext_index_drop_li: &mut ext_index_drop_li,
          defer_publish,
          prepared_add,
        },
        &resolve_enum,
      )
      .await?
      {
        ActionFlow::Continue => {}
        ActionFlow::Stop => break,
      }
    }
    if dirty || !rollback.staged_add_job_li.is_empty() {
      let tid = embed.meta.table_id.get();
      let part_entry = engine.tier2.part_snapshot_for_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        tid,
      );
      let ext_li = catalog_store::encode_table_ext(
        embed.identity_col,
        &embed.fk_li,
        embed.temp_owner,
        part_entry.as_ref(),
      );
      let executor = engine
        .ddl_executor()
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      let abort_source = AbortSource::new();
      let abort = bridge.map_or_else(|| abort_source.token(), |b| b.abort.clone());
      let call = DdlCall {
        budget,
        abort: &abort,
      };
      embed.meta = executor
        .publish_alter_table_batch(&embed.meta, &ext_li, &rollback.staged_add_job_li, call)
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      rollback.staged_add_job_li.clear();
      engine.evict_table_store(&embed.meta);
    }
    Ok(())
  }
  .await;
  if let Err(err) = loop_res {
    rollback.rollback(engine, auth, bridge, budget).await;
    return Err(err);
  }
  let table_id = embed.meta.table_id.get();
  for (name, is_gin) in &ext_index_drop_li {
    if *is_gin {
      let _ = engine.tier2.drop_gin_by_name(name, |tid| tid == table_id);
    } else {
      let _ = engine.tier2.drop_hnsw_by_name(name, |tid| tid == table_id);
    }
  }
  engine.catalog.dir.borrow_mut().insert_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.name.to_string(),
    embed,
  );
  Ok(())
}

pub(super) type ResolvedColumnType = (SqlType, Option<SqlType>, Option<u32>, i32);

pub(super) fn resolve_column_type_node<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  tn: &TypeName,
  arena: &AstArena<'_>,
  resolve_enum: &impl Fn(&[&str]) -> Option<u32>,
) -> PgResult<ResolvedColumnType> {
  let enum_type_oid = if tn.builtin.is_none() {
    let part_li = node_list_part_li(arena, tn.name);
    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
    resolve_enum(&ref_li)
  } else {
    None
  };
  let (base, elem) = if enum_type_oid.is_some() {
    if tn.array_dim > 0 {
      (SqlType::AnyArray, Some(SqlType::Text))
    } else {
      (SqlType::Text, None)
    }
  } else {
    let plugin_reg = engine.plugin.reg.borrow();
    let (base, elem, _) = column_type(arena, tn, Some(&plugin_reg))?;
    (base, elem)
  };
  require_persistable_column_type(base, elem)?;
  Ok((base, elem, enum_type_oid, column_typmod(arena, tn, base)?))
}

pub(super) fn action_name_prefix<'a>(
  arena: &AstArena<'_>,
  sql: &'a str,
  action: &AlterAction,
) -> &'a str {
  let Some(&name_id) = arena.list_slice(action.name).first() else {
    return "";
  };
  let start = action.span.start() as usize;
  let end = arena.node(name_id).span().start() as usize;
  sql.get(start..end).unwrap_or_default()
}

pub(super) fn has_word_seq(text: &str, expected: &[&str]) -> bool {
  let words: Vec<&str> = text.split_whitespace().collect();
  words.windows(expected.len()).any(|window| {
    window
      .iter()
      .zip(expected)
      .all(|(word, want)| word.eq_ignore_ascii_case(want))
  })
}

pub(super) fn strip_kw_prefix<'a>(text: &'a str, kw_li: &[&str]) -> Option<&'a str> {
  let mut rest = text.trim_start();
  for kw in kw_li {
    if rest.len() < kw.len() || !rest[..kw.len()].eq_ignore_ascii_case(kw) {
      return None;
    }
    let after = &rest[kw.len()..];
    if !after.is_empty() && !after.as_bytes()[0].is_ascii_whitespace() {
      return None;
    }
    rest = after.trim_start();
  }
  (!rest.is_empty()).then_some(rest)
}

pub(super) type ChildRowPair = (Vec<u8>, Vec<(ColId, OwnedDatum)>);
