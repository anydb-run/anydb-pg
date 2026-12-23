//! `ALTER SEQUENCE` execution and sequence option/ownership helpers.

use anydb_base::DatabaseId;
use anydb_pg_parser::SequenceSpec;
use anydb_spi_kv::KvStore;

use super::{
  acl_object::effective_obj_owner,
  acl_owner_to::{AlterObjOwnerTarget, exec_alter_obj_owner, require_object_owner},
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  parse_util::node_list_name,
  prelude::*,
};
use crate::engine::{ObjAclKind, OrgId};

/// Applies `ALTER SEQUENCE` options, `RESTART`, `OWNED BY`, and `OWNER TO`.
pub(super) async fn exec_alter_sequence<B: KvStore + Clone + 'static>(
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
        .sequence_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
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
    .sequence_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &name,
    )
    .cloned()
  else {
    return Ok(());
  };
  let seq_owner = effective_obj_owner(
    engine,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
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
  let base = SequenceParam::from_entry(&entry);
  let mut option = SequenceOptionInput::default();
  let mut restart_opt: Option<Option<i64>> = None;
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
        option.increment = Some(require_seq_i64(arena, *expr, "INCREMENT")?);
      }
      AlterActionDetail::SequenceMinValue(expr) => {
        option.min_value = Some(Some(require_seq_i64(arena, *expr, "MINVALUE")?));
      }
      AlterActionDetail::SequenceNoMinValue => {
        option.min_value = Some(None);
      }
      AlterActionDetail::SequenceMaxValue(expr) => {
        option.max_value = Some(Some(require_seq_i64(arena, *expr, "MAXVALUE")?));
      }
      AlterActionDetail::SequenceNoMaxValue => {
        option.max_value = Some(None);
      }
      AlterActionDetail::SequenceStart(expr) => {
        option.start = Some(require_seq_i64(arena, *expr, "START")?);
      }
      AlterActionDetail::SequenceCache(expr) => {
        option.cache = Some(require_seq_i64(arena, *expr, "CACHE")?);
      }
      AlterActionDetail::SequenceCycle(cycle) => {
        option.cycle = Some(*cycle);
      }
      AlterActionDetail::SequenceRestart(expr) => {
        let value = match expr {
          Some(expr) => Some(require_seq_i64(arena, *expr, "RESTART")?),
          None => None,
        };
        restart_opt = Some(value);
      }
      // `AS type` is parsed as a placeholder detail and has no effect here.
      AlterActionDetail::None => {}
      _ => {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "unsupported ALTER SEQUENCE action",
        ));
      }
    }
  }
  let param = resolve_sequence_option(option, base, false)?;
  let restart = restart_opt
    .map(|value| {
      let value = value.unwrap_or(param.start);
      if value < param.min_value {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "RESTART value ({value}) cannot be less than MINVALUE ({})",
            param.min_value
          ),
        ));
      }
      if value > param.max_value {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "RESTART value ({value}) cannot be greater than MAXVALUE ({})",
            param.max_value
          ),
        ));
      }
      Ok(value)
    })
    .transpose()?;
  entry.meta.increment = param.increment;
  entry.meta.min_value = param.min_value;
  entry.meta.max_value = param.max_value;
  entry.meta.start = param.start;
  entry.meta.cycle = param.cycle;
  if let Some(value) = restart {
    entry.current_val = value;
    entry.called = false;
  }
  let owned_changed = entry.owned_by != previous_owned_by;
  // Any option that changes how the next value is derived must drop the local
  // `AutoIdCache` window: a cached contiguous window was aligned for the old
  // increment or bounds and would otherwise keep serving old-step values.
  let options_changed = param != base;
  // Rebinding a native `SERIAL`/identity sequence to another table or column,
  // or detaching it with `OWNED BY NONE`, severs the shared column watermark:
  // the sequence must allocate on its own `(0, pg_oid)` key and never rebase
  // the new owner's counter.
  if owned_changed {
    entry.binds_column_auto_id = false;
  }
  // Persist the updated options before mutating in-memory sequence state.
  entry.revision = entry.revision.saturating_add(1);
  catalog_store::persist_sequence_row(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &entry,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine.catalog.dir.borrow_mut().insert_sequence(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    entry.clone(),
  );
  let owned_rebase =
    owned_changed && previous_binds_column_auto_id && (entry.called || entry.current_val != 0);
  if restart.is_some() || owned_rebase || options_changed {
    let (key, kind) = engine
      .sequence_auto_key(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &name,
        entry.meta.pg_oid,
      )
      .map_err(engine_diag)?;
    if restart.is_some() || owned_rebase {
      let base_val = if entry.called {
        entry
          .current_val
          .saturating_add(entry.meta.increment.saturating_sub(1))
      } else {
        entry.current_val.saturating_sub(1)
      };
      // Only an explicit RESTART rewrites the watermark downward; a plain
      // option change may only advance it monotonically.
      let watermark = if restart.is_some() {
        engine
          .catalog
          .auto_id
          .0
          .reset_budget(key, kind, base_val, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        engine
          .catalog
          .auto_id
          .0
          .invalidate_cluster_budget(key, budget)
          .await
      } else {
        engine
          .catalog
          .auto_id
          .0
          .force_rebase_budget(key, kind, base_val, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        engine
          .catalog
          .auto_id
          .0
          .invalidate_cluster_budget(key, budget)
          .await
      };
      watermark.map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    } else {
      // Every peer core must abandon windows reserved under the old options,
      // so the change writes a reset marker in addition to evicting locally.
      engine
        .catalog
        .auto_id
        .0
        .invalidate_cluster_budget(key, budget)
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    }
    engine.catalog.sequence.borrow_mut().invalidate_seq(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &name,
    );
  }
  Ok(())
}

/// Unresolved sequence options parsed from `CREATE SEQUENCE` or `ALTER SEQUENCE`.
#[derive(Default)]
pub(super) struct SequenceOptionInput {
  pub increment: Option<i64>,
  pub min_value: Option<Option<i64>>,
  pub max_value: Option<Option<i64>>,
  pub start: Option<i64>,
  pub cycle: Option<bool>,
  pub cache: Option<i64>,
}

/// Resolved and validated sequence parameters shared by `CREATE` and `ALTER`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct SequenceParam {
  pub increment: i64,
  pub min_value: i64,
  pub max_value: i64,
  pub start: i64,
  pub cycle: bool,
}

impl SequenceParam {
  /// Defaults of a new ascending sequence.
  pub(super) const fn create_default() -> Self {
    Self {
      increment: 1,
      min_value: 1,
      max_value: i64::MAX,
      start: 1,
      cycle: false,
    }
  }

  /// Existing options of one resident sequence entry.
  pub(super) const fn from_entry(entry: &SequenceEntry) -> Self {
    Self {
      increment: entry.meta.increment,
      min_value: entry.meta.min_value,
      max_value: entry.meta.max_value,
      start: entry.meta.start,
      cycle: entry.meta.cycle,
    }
  }
}

/// Parses the structured options of one `CREATE SEQUENCE` statement.
pub(super) fn sequence_option_from_spec(
  arena: &AstArena<'_>,
  spec: &SequenceSpec,
) -> PgResult<SequenceOptionInput> {
  let increment = spec
    .increment
    .map(|id| require_seq_i64(arena, id, "INCREMENT"))
    .transpose()?;
  let start = spec
    .start
    .map(|id| require_seq_i64(arena, id, "START"))
    .transpose()?;
  let cache = spec
    .cache
    .map(|id| require_seq_i64(arena, id, "CACHE"))
    .transpose()?;
  let min_value = if spec.no_min_value {
    Some(None)
  } else {
    spec
      .min_value
      .map(|id| require_seq_i64(arena, id, "MINVALUE").map(Some))
      .transpose()?
  };
  let max_value = if spec.no_max_value {
    Some(None)
  } else {
    spec
      .max_value
      .map(|id| require_seq_i64(arena, id, "MAXVALUE").map(Some))
      .transpose()?
  };
  Ok(SequenceOptionInput {
    increment,
    min_value,
    max_value,
    start,
    cycle: spec.cycle,
    cache,
  })
}

/// Applies defaults and validates one set of sequence options.
///
/// `start_from_min` selects the `CREATE` default (`START` defaults to the
/// effective `MINVALUE`); `ALTER` keeps the previous start unless it is set.
pub(super) fn resolve_sequence_option(
  option: SequenceOptionInput,
  base: SequenceParam,
  start_from_min: bool,
) -> PgResult<SequenceParam> {
  let increment = option.increment.unwrap_or(base.increment);
  if increment == 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "INCREMENT must not be zero",
    ));
  }
  if increment < 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "negative INCREMENT is not supported",
    ));
  }
  // Only ascending sequences are supported; their default bounds are fixed.
  let min_value = match option.min_value {
    Some(Some(value)) => value,
    Some(None) => 1,
    None => base.min_value,
  };
  let max_value = match option.max_value {
    Some(Some(value)) => value,
    Some(None) => i64::MAX,
    None => base.max_value,
  };
  if min_value >= max_value {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("MINVALUE ({min_value}) must be less than MAXVALUE ({max_value})"),
    ));
  }
  if min_value <= 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "negative sequence values are not supported",
    ));
  }
  let start = match option.start {
    Some(value) => {
      if value < min_value {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("START value ({value}) cannot be less than MINVALUE ({min_value})"),
        ));
      }
      if value > max_value {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("START value ({value}) cannot be greater than MAXVALUE ({max_value})"),
        ));
      }
      value
    }
    None if start_from_min => min_value,
    None => base.start,
  };
  if let Some(cache) = option.cache
    && cache <= 0
  {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("CACHE ({cache}) must be greater than zero"),
    ));
  }
  Ok(SequenceParam {
    increment,
    min_value,
    max_value,
    start,
    cycle: option.cycle.unwrap_or(base.cycle),
  })
}

/// Extracts one required integer expression for a sequence option.
fn require_seq_i64(arena: &AstArena<'_>, id: ExprAstId, option: &str) -> PgResult<i64> {
  expr_i64(arena, id).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("{option} requires an integer value"),
    )
  })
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
fn resolve_sequence_owner<B: KvStore + Clone + 'static>(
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
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        name,
      )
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
