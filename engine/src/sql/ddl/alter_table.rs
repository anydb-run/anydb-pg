//! ALTER TABLE column, constraint and partition actions.

use core::slice;

use anydb_base::tso_physical_ms;
use anydb_ddl::{DdlCall, HnswBuildCall, HnswBuildTarget, IndexBuildReq};
use anydb_exec::encode_pk_handle_for_col_li;
use anydb_index::LOCAL_INCLUDE_TAG;
use anydb_kv::KvClient;
use anydb_partition::{
  Error as PartError, PartBound, PartValue, PartitionDirectory, PartitionHost,
};
use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_CHECK_VIOLATION, SQLSTATE_NOT_NULL_VIOLATION,
};
use anydb_pg_parser::{AlterAction, AlterActionDetail, RlsToggle, parse};
use anydb_trigger::RowImage;
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

use super::{
  acl_owner_to::exec_alter_table_owner,
  alter_col::{
    ColumnRewriteReq, exec_add_column_online, exec_validate_column_rewrite, flush_alter_table_ext,
  },
  alter_constraint::{
    AddConstraintReq, AlterRollbackState, ValidateConstraintReq, exec_add_constraint,
    exec_validate_constraint,
  },
  alter_object::{
    alloc_child_index_id, alter_table_rename, alter_table_set_schema, map_parent_col_id,
    remap_constraint_for_child, remap_index_for_child, rename_column_target, rename_to_target,
  },
  alter_table_util::apply_column_constraint_li,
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
  sql::dml_host::{pl_diag_err, scan::scan_table_all},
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
}

/// Control flow returned by one ALTER TABLE action handler.
pub(super) enum ActionFlow {
  Continue,
  Stop,
}

pub(super) async fn exec_alter_table<B: KvClient>(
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
        .table_in(auth.org_id, auth.db_id, schema_id, name)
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
      .schema_li(auth.org_id, auth.db_id)
      .map(|schema| (schema.name.as_str().to_owned(), schema.schema_id))
      .collect();
    let enum_lookup: Vec<(SchemaId, String, u32)> = dir
      .enum_li(auth.org_id, auth.db_id)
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
          auth.role_name.as_str()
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
    .table_in(auth.org_id, auth.db_id, schema_id, &table_name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, embed.meta.owner, &table_name, "alter table")?;
  let mut dirty = false;
  let mut rollback = AlterRollbackState::new(embed.clone());
  // GIN and HNSW definitions live in the Tier-2 extension as well, so a
  // dependent column drop must evict them after the descriptor commits.
  let mut ext_index_drop_li: Vec<(String, bool)> = Vec::new();
  let loop_res: PgResult<()> = async {
    for &action_id in arena.list_slice(tbl.action_li) {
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
        },
        &resolve_enum,
      )
      .await?
      {
        ActionFlow::Continue => {}
        ActionFlow::Stop => break,
      }
    }
    if dirty {
      flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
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
    auth.org_id,
    auth.db_id,
    embed.meta.name.to_string(),
    embed,
  );
  Ok(())
}

pub(super) type ResolvedColumnType = (SqlType, Option<SqlType>, Option<u32>, i32);

pub(super) fn resolve_column_type_node<B: KvClient>(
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
