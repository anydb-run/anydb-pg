//! Bound-expression volatility classification for `ADD COLUMN DEFAULT`.
//!
//! Uses `anydb_pg_binder::bind_sql` to resolve every function call, overload,
//! and schema qualifier, then walks the entire bound `PlanIr` expression tree
//! without name guessing or bare-identifier lists.

use anydb_base::DatabaseId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::bind_sql;
use anydb_pg_parser::parse_expression;
use anydb_pg_plpgsql::Volatility;
use anydb_plan::{BindContext, PlanIr, PlanNode, PlanRef, RoleContext};
use anydb_plugin_core::PluginVolatility;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_sql_dialect::PgDialect;
use ihash::HashSetExt;

use crate::{sql::ddl::prelude::*, tier2::RoutineKind};

/// Result of binding and checking a column default expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DefaultExprInfo {
  /// Whether any reachable sub-expression may change per row.
  pub(super) volatile: bool,
}

/// Binds `expr_sql` with the session's `search_path` and `timezone`, and
/// determines whether any reachable bound function call is volatile.
///
/// Missing function metadata, unresolved overloads, subqueries, and column
/// references are rejected before any catalog mutation begins.
pub(super) fn classify_default_expr<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  bridge: &BridgeCtx<'_, B>,
  expr_sql: &str,
) -> PgResult<DefaultExprInfo> {
  let Some(catalog) = bridge.catalog.as_ref() else {
    return Err(internal("catalog snapshot unavailable for default binding"));
  };
  let search_li = effective_search_path(Some(bridge.guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = bridge.guc.get("timezone").map_or("UTC", String::as_str);
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let bind_ctx = BindContext::new(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz);
  let role_ctx = RoleContext {
    role_id,
    is_superuser: auth.is_superuser,
    bypass_rls: bridge.bypass_rls,
    cap_mask: if auth.is_superuser {
      CapMask::ALL
    } else {
      CapMask::from_raw(0)
    },
  };
  // A bare SQL `NULL` literal has no indeterminate function call and always
  // evaluates non-volatilely under the target column's type.
  if let Ok((arena, root)) = parse_expression(expr_sql)
    && matches!(
      arena.expr(root),
      Expr::Literal {
        lit: Literal::Null,
        ..
      }
    )
  {
    return Ok(DefaultExprInfo { volatile: false });
  }
  let select_sql = format!("SELECT ({expr_sql})");
  let plan = bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &select_sql)
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let plan_ref = PlanIr::as_ref(&plan);
  let root_expr_li = collect_root_exprs(&plan_ref)?;
  let volatile = any_expr_volatile(engine, auth, &plan_ref, &root_expr_li)?;
  Ok(DefaultExprInfo { volatile })
}

/// Validates that a bound default plan is a pure scalar expression tree and
/// returns its root expression identifiers.
fn collect_root_exprs(plan: &PlanRef<'_>) -> PgResult<Vec<ExprId>> {
  let mut expr_li = Vec::new();
  let mut node_li = vec![plan.root];
  while let Some(node_id) = node_li.pop() {
    let Some(node) = plan.node(node_id) else {
      return Err(internal("bound default expression plan is empty"));
    };
    match node {
      PlanNode::SingleRow => {}
      PlanNode::Project { input, item_li } => {
        let range = item_li.start as usize..item_li.end as usize;
        let items = plan
          .project_item_li
          .get(range)
          .ok_or_else(|| internal("bound default projection slice out of bounds"))?;
        expr_li.extend(items.iter().map(|item| item.expr));
        node_li.push(*input);
      }
      PlanNode::Values(values) => {
        let range = values.item_li.start as usize..values.item_li.end as usize;
        let items = plan
          .expr_ref_li
          .get(range)
          .ok_or_else(|| internal("bound default values slice out of bounds"))?;
        expr_li.extend_from_slice(items);
      }
      PlanNode::Filter { input, pred } => {
        expr_li.push(*pred);
        node_li.push(*input);
      }
      PlanNode::CteRef(inner) => node_li.push(*inner),
      _ => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "cannot use subquery in default expression",
        ));
      }
    }
  }
  Ok(expr_li)
}

/// Iteratively checks every expression node reachable from `roots`.
fn any_expr_volatile<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plan: &PlanRef<'_>,
  roots: &[ExprId],
) -> PgResult<bool> {
  let mut stack: Vec<ExprId> = roots.to_vec();
  let mut seen: HashSet<u32> = HashSet::new();
  let mut volatile = false;
  while let Some(expr_id) = stack.pop() {
    if !seen.insert(expr_id.0) {
      continue;
    }
    let Some(node) = plan.expr.node(expr_id) else {
      return Err(internal("bound default expression node missing"));
    };
    match node {
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_) => {}
      ExprNode::Column(_) => {
        // Internal projection slot referencing an ephemeral `Values` node;
        // user column references are already rejected by `bind_sql` with 42703.
      }
      ExprNode::Param(_) => {}
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(args) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Coalesce(range) => {
        if let Some(args) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::FuncCall { id, arg_li } => {
        let arg_slice = plan.expr.arg_slice(arg_li.clone()).unwrap_or_default();
        stack.extend_from_slice(arg_slice);
        if call_is_volatile(engine, auth, plan, expr_id, *id, arg_slice.len())? {
          volatile = true;
        }
      }
      ExprNode::SqlUdf(_) => {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_FUNCTION,
          "missing routine metadata for bound SQL function in default expression",
        ));
      }
    }
  }
  let _ = PgDialect;
  Ok(volatile)
}

/// Checks volatility strictly from the binder-resolved function identity.
fn call_is_volatile<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plan: &PlanRef<'_>,
  expr_id: ExprId,
  func_id: FuncId,
  arg_cnt: usize,
) -> PgResult<bool> {
  if func_id != FuncId::ExtFunc {
    if matches!(func_id, FuncId::SqlUdf(_)) {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        "missing metadata for bound function in default expression",
      ));
    }
    return Ok(func_id.is_volatile());
  }
  let Some(bound_name) = plan.func_name(expr_id) else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_FUNCTION,
      "missing function metadata for default expression call",
    ));
  };
  if let Some(sig_text) = bound_name.strip_prefix("__sql_udf:") {
    return routine_sig_is_volatile(engine, auth, sig_text);
  }
  let bare_pg = match bound_name.split_once('.') {
    Some((schema, fn_name)) if schema.eq_ignore_ascii_case("pg_catalog") => Some(fn_name),
    Some(_) => None,
    None => Some(bound_name),
  };
  if let Some(bare) = bare_pg
    && let Some(is_vol) = pg_sys_func_volatile(bare)
  {
    return Ok(is_vol);
  }
  let reg = engine.plugin.reg.borrow();
  if let Some(def) = reg.resolve_func(bound_name, arg_cnt) {
    return Ok(def.volatility == PluginVolatility::Volatile);
  }
  if let Some(bare) = bare_pg
    && let Some(def) = reg.resolve_func(bare, arg_cnt)
  {
    return Ok(def.volatility == PluginVolatility::Volatile);
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_FUNCTION,
    format!("missing metadata for function \"{bound_name}\" in default expression"),
  ))
}

/// Looks up one bound user SQL/PL routine by exact canonical overload signature.
fn routine_sig_is_volatile<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
) -> PgResult<bool> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let catalog = engine.tier2.func_map.borrow();
  let matched = catalog
    .sig_li(org_id, DatabaseId::new(auth.db_id.get()))
    .into_iter()
    .find(|key| key.sig_text() == sig_text);
  let Some(key) = matched else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("missing metadata for routine \"{sig_text}\" in default expression"),
    ));
  };
  let Some(entry) = catalog.entry(org_id, DatabaseId::new(auth.db_id.get()), &key) else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("missing metadata for routine \"{sig_text}\" in default expression"),
    ));
  };
  Ok(match &entry.kind {
    RoutineKind::Sql(routine) => routine.volatile == 'v',
    RoutineKind::Pl(func) => func.volatility == Volatility::Volatile,
  })
}

/// Exact volatility of every PostgreSQL system function emitted by `PgSysFunc`.
///
/// Returns `None` when `name` is not a `PgSysFunc`, so callers fall through to
/// plugin lookup and fail explicitly if metadata is absent.
fn pg_sys_func_volatile(name: &str) -> Option<bool> {
  let lower = name.to_ascii_lowercase();
  Some(match lower.as_str() {
    "nextval"
    | "setval"
    | "set_config"
    | "pg_advisory_lock"
    | "pg_try_advisory_lock"
    | "pg_advisory_unlock"
    | "pg_advisory_unlock_all"
    | "pg_advisory_xact_lock"
    | "pg_try_advisory_xact_lock"
    | "pg_advisory_lock_shared"
    | "pg_try_advisory_lock_shared"
    | "pg_advisory_unlock_shared"
    | "pg_advisory_xact_lock_shared"
    | "pg_try_advisory_xact_lock_shared"
    | "pg_cancel_backend"
    | "pg_terminate_backend"
    | "pg_blocking_pids"
    | "pg_is_in_recovery"
    | "pg_is_wal_replay_paused"
    | "pg_listening_channels"
    | "pg_relation_size"
    | "pg_table_size"
    | "pg_total_relation_size"
    | "pg_database_size"
    | "pg_tablespace_size"
    | "pg_relation_is_updatable"
    | "pg_relation_is_publishable" => true,
    "version"
    | "current_database"
    | "current_catalog"
    | "current_schema"
    | "current_schemas"
    | "current_user"
    | "user"
    | "session_user"
    | "current_role"
    | "current_org"
    | "current_setting"
    | "pg_backend_pid"
    | "pg_is_other_temp_schema"
    | "pg_encoding_to_char"
    | "pg_tablespace_location"
    | "format"
    | "format_type"
    | "pg_typeof"
    | "to_regclass"
    | "pg_get_expr"
    | "pg_get_indexdef"
    | "pg_get_constraintdef"
    | "pg_get_triggerdef"
    | "pg_get_ruledef"
    | "pg_get_partkeydef"
    | "pg_get_partbounddef"
    | "pg_get_functiondef"
    | "pg_get_function_arguments"
    | "pg_get_function_identity_arguments"
    | "pg_get_function_result"
    | "pg_get_viewdef"
    | "pg_get_userbyid"
    | "quote_ident"
    | "quote_literal"
    | "obj_description"
    | "shobj_description"
    | "col_description"
    | "pg_size_pretty"
    | "has_table_privilege"
    | "has_any_column_privilege"
    | "has_database_privilege"
    | "has_schema_privilege"
    | "has_function_privilege"
    | "has_sequence_privilege"
    | "pg_has_role"
    | "has_parameter_privilege"
    | "parse_ident"
    | "hashtext"
    | "hashtextextended"
    | "aclexplode" => false,
    _ => return None,
  })
}
