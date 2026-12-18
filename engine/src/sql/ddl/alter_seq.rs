//! `ALTER SEQUENCE` execution and sequence option/ownership helpers.

use anydb_kv::KvClient;

use super::{
  acl_object::effective_obj_owner,
  acl_owner_to::{AlterObjOwnerTarget, exec_alter_obj_owner, require_object_owner},
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  parse_util::node_list_name,
  prelude::*,
};
use crate::engine::ObjAclKind;

/// Applies `ALTER SEQUENCE` options, `RESTART`, `OWNED BY`, and `OWNER TO`.
pub(super) async fn exec_alter_sequence<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &AlterTable,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let part_li = node_list_part_li(arena, def.name);
  let (schema_id, name) =
    resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .sequence_in(auth.org_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!(
          "sequence \"{}\" does not exist",
          part_li.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut entry) = engine
    .catalog
    .dir
    .borrow()
    .sequence_in(auth.org_id, auth.db_id, schema_id, &name)
    .cloned()
  else {
    return Ok(());
  };
  let seq_owner = effective_obj_owner(
    engine,
    auth.org_id,
    auth.db_id,
    ObjAclKind::Sequence,
    u64::from(entry.meta.pg_oid.get()),
    schema_id,
  )
  .ok_or_else(|| {
    PgDiag::new(
      "3F000",
      format!("schema of object \"{name}\" does not exist"),
    )
  })?;
  require_object_owner(auth, seq_owner, &name)?;
  let previous_owned_by = entry.owned_by;
  let previous_binds_column_auto_id = entry.binds_column_auto_id;
  let previous_increment_by = entry.meta.increment;
  let previous_min_value = entry.meta.min_value;
  let previous_max_value = entry.meta.max_value;
  let mut restart = None;
  for &action_id in arena.list_slice(def.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    match &action.detail {
      AlterActionDetail::Owner(role_li) => {
        let owner_name = node_list_name(arena, *role_li)?;
        exec_alter_obj_owner(
          engine,
          auth,
          AlterObjOwnerTarget {
            kind: ObjAclKind::Sequence,
            obj_id: u64::from(entry.meta.pg_oid.get()),
            schema_id,
            name: &name,
            backing_table: None,
          },
          &owner_name,
          budget,
        )
        .await?;
      }
      AlterActionDetail::SequenceOwnedBy(target) => {
        entry.owned_by = match target {
          Some(name_li) => {
            let part_li = node_list_part_li(arena, *name_li);
            if part_li.len() < 2 {
              return Err(pg_error(
                SQLSTATE_SYNTAX_ERROR,
                "OWNED BY requires a table.column target or NONE",
              ));
            }
            resolve_sequence_owner(engine, auth, &part_li, schema_id, search_li)?
          }
          None => None,
        };
      }
      AlterActionDetail::SequenceIncrement(expr) => {
        if let Some(value) = expr_i64(arena, *expr) {
          if value == 0 {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "INCREMENT must not be zero",
            ));
          }
          entry.meta.increment = value;
        }
      }
      AlterActionDetail::SequenceMinValue(expr) => {
        if let Some(value) = expr_i64(arena, *expr) {
          entry.meta.min_value = value;
        }
      }
      AlterActionDetail::SequenceNoMinValue => {
        entry.meta.min_value = i64::MIN;
      }
      AlterActionDetail::SequenceMaxValue(expr) => {
        if let Some(value) = expr_i64(arena, *expr) {
          entry.meta.max_value = value;
        }
      }
      AlterActionDetail::SequenceNoMaxValue => {
        entry.meta.max_value = i64::MAX;
      }
      AlterActionDetail::SequenceRestart(expr) => {
        restart = Some(
          expr
            .and_then(|expr| expr_i64(arena, expr))
            .unwrap_or(entry.meta.min_value),
        );
      }
      _ => {}
    }
  }
  if let Some(value) = restart {
    entry.current_val = value;
    entry.called = false;
  }
  let owned_changed = entry.owned_by != previous_owned_by;
  // Any option that changes how the next value is derived must drop the local
  // `AutoIdCache` window: a cached contiguous window was aligned for the old
  // increment or bounds and would otherwise keep serving old-step values.
  let options_changed = entry.meta.increment != previous_increment_by
    || entry.meta.min_value != previous_min_value
    || entry.meta.max_value != previous_max_value;
  // Rebinding a native `SERIAL`/identity sequence to another table or column,
  // or detaching it with `OWNED BY NONE`, severs the shared column watermark:
  // the sequence must allocate on its own `(0, pg_oid)` key and never rebase
  // the new owner's counter.
  if owned_changed {
    entry.binds_column_auto_id = false;
  }
  // Persist the updated options before mutating in-memory sequence state.
  catalog_store::persist_sequence_row(&engine.catalog.kv, auth.org_id, auth.db_id, &entry, budget)
    .await
    .map_err(engine_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_sequence(auth.org_id, auth.db_id, entry.clone());
  let need_rebase = restart.is_some()
    || options_changed
    || (owned_changed && previous_binds_column_auto_id && (entry.called || entry.current_val != 0));
  if need_rebase {
    let (key, kind) = engine
      .sequence_auto_key(auth.org_id, auth.db_id, schema_id, &name, entry.meta.pg_oid)
      .map_err(engine_diag)?;
    let base_val = if entry.called {
      entry
        .current_val
        .saturating_add(entry.meta.increment.saturating_sub(1))
    } else {
      entry.current_val.saturating_sub(1)
    };
    let exact =
      restart.is_some() || (options_changed && entry.called && !entry.binds_column_auto_id);
    let watermark = if exact {
      engine
        .catalog
        .auto_id
        .0
        .reset_budget(key, kind, base_val, budget)
        .await
    } else {
      engine
        .catalog
        .auto_id
        .0
        .force_rebase_budget(key, kind, base_val, budget)
        .await
    };
    watermark.map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine
      .catalog
      .sequence
      .borrow_mut()
      .invalidate_seq(auth.org_id, auth.db_id, schema_id, &name);
  }
  Ok(())
}

/// Extracts one integer numeric expression from the AST.
fn expr_i64(arena: &AstArena<'_>, id: ExprAstId) -> Option<i64> {
  match arena.expr(id) {
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => text.parse::<i64>().ok(),
    Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    } => {
      let Expr::Literal {
        lit: Literal::Number { text, .. },
        ..
      } = arena.expr(*expr)
      else {
        return None;
      };
      text.parse::<i64>().ok()?.checked_neg()
    }
    Expr::Unary {
      op: UnaryOp::Plus,
      expr,
      ..
    } => expr_i64(arena, *expr),
    _ => None,
  }
}

/// Resolves one `OWNED BY` target after validating the column and its owner.
fn resolve_sequence_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target_parts: &[String],
  seq_schema_id: SchemaId,
  search_li: &[String],
) -> PgResult<Option<(TableId, ColId)>> {
  let Some((col_name, table_parts)) = target_parts.split_last() else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "OWNED BY requires a table.column target or NONE",
    ));
  };
  if table_parts.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "OWNED BY requires a table.column target or NONE",
    ));
  }
  let resolved = resolve_object_schema(engine, auth, table_parts, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.org_id, auth.db_id, schema_id, name)
      .is_some()
  })
  .ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" does not exist",
        table_parts.last().map(String::as_str).unwrap_or_default()
      ),
    )
  })?;
  let (schema_id, table_name) = resolved;
  let table = engine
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
  require_table_owner(auth, table.meta.owner, &table_name, "change sequence owner")?;
  if table.meta.schema_id != seq_schema_id {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("sequence and table \"{table_name}\" must belong to the same schema for OWNED BY"),
    ));
  }
  let col_id = table
    .meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(col_name))
    .map(|col| col.col_id)
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_COLUMN,
        format!("column \"{col_name}\" does not exist"),
      )
    })?;
  Ok(Some((table.meta.table_id, col_id)))
}
