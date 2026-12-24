//! Row-expression evaluation and typed host operations.

use core::{cell::RefCell, mem::size_of};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlArray, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_exec::{Error as ExecError, EvalEnv, SlotValue, dialect_policy, eval_expr_env};
use anydb_pg_binder::bind_sql;
use anydb_pg_plpgsql::{Error as PlError, Result as PlResult};
use anydb_pg_sysview::SequenceState;
use anydb_plan::{BindContext, PlanId, PlanIr, PlanNode, PlanRef, RoleContext};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::HostOp;
use anydb_tenant::CAP_TENANT_ADMIN;
use anydb_trigger::RowImage;
use byte_wild::Fold;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, hash64};
use wsieve::WSieve;

use super::{EmbedRoutineHost, SqlUdfEval, SqlUdfReq, UdfHook};
use crate::{
  engine::{EmbedCatalog, EngineCtx},
  sql::{
    exec_bridge::{
      GucUpdateLi, PartSysHostReq, PgHost, PgHostProvider, build_sys_host_for_part,
      check_billing_privilege,
    },
    util::effective_search_path,
  },
};

/// Bound row expression plan paired with its row values and parameter slots.
type BoundRowExpr = (Rc<CachedRowExpr>, Vec<OwnedDatum>, SlotValue);

/// Cache entry cap of the per-host row-expression bind cache.
const ROW_EXPR_CACHE_CAP: usize = 256;
/// Byte budget of the per-host row-expression bind cache (2 MiB).
const ROW_EXPR_CACHE_BYTE_CAP: usize = 2 * 1024 * 1024;

/// Image selector of one cached alias: `IMG_OLD` mounts `OLD`, `IMG_NEW` mounts `NEW`.
const IMG_OLD: u8 = 0;
/// Image selector mounting `NEW`.
const IMG_NEW: u8 = 1;
/// Cache shape of the table-name alias retry after a `new` alias bind failure.
const RETRY_SHAPE: u8 = 4;

/// Cache key of one row expression: table, expression hash and image shape.
type RowExprKey = (u64, u64, u8);
/// Bounded SIEVE cache storing compiled row-expression plans.
type RowExprBindCache = WSieve<RowExprKey, Rc<CachedRowExpr>>;

/// One row expression bound once per host and reused for every row.
///
/// The rendered SQL and its plan depend only on the expression text, the
/// mounted image shape and the table descriptor, so a bulk `INSERT` with
/// defaults, checks or row triggers binds each expression a single time and
/// only refills the parameter slots per row.
struct CachedRowExpr {
  /// Expression text that produced the plan (collision guard for the digest).
  expr_sql: String,
  /// Per alias: mounted image selector plus the non-dropped column positions.
  alias_li: Vec<(u8, Vec<usize>)>,
  plan: Rc<PlanIr>,
}

impl CachedRowExpr {
  /// Rebuilds the ordered parameter values of one row from the template.
  fn value_li(&self, old: Option<&RowImage>, new: Option<&RowImage>) -> Vec<OwnedDatum> {
    let mut out = Vec::new();
    for &(img_sel, ref pos_li) in &self.alias_li {
      let img = match img_sel {
        IMG_OLD => old,
        _ => new,
      };
      let Some(img) = img else {
        continue;
      };
      for &pos in pos_li {
        out.push(img.val_li.get(pos).cloned().unwrap_or(OwnedDatum::Null));
      }
    }
    out
  }
}

/// Evaluation inputs shared by every row expression of one host.
pub(crate) struct RowEvalHost<B: KvStore + Clone + 'static> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: SessionIdentity,
  /// Row-security bypass of the owning session, honored at bind time.
  pub(crate) bypass_rls: bool,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) guc: HashMap<String, String>,
  /// Session sink of staged GUC writes, when a live statement owns the host.
  pub(crate) guc_update_li: Option<GucUpdateLi>,
  pub(crate) listening_channel_li: Vec<String>,
  pub(crate) backend_pid: i32,
  pub(crate) now_micro: i64,
  /// Statement deadline carried by the owning routine host, when known.
  pub(crate) budget: TimeoutBudget,
  /// Cancellation token carried by the owning routine host, when known.
  pub(crate) abort: Option<AbortToken>,
}

/// Synchronous row-expression evaluator bound to one session catalog.
pub(crate) struct EmbedRowEval<B: KvStore + Clone + 'static> {
  catalog: Rc<EmbedCatalog>,
  auth: SessionIdentity,
  bind_ctx: BindContext<PgDialect>,
  role_ctx: RoleContext,
  sys_host: Rc<PgHost<B>>,
  now_micro: i64,
  /// Row expressions bound once per host, keyed by table, digest and shape.
  bind_cache: RefCell<Option<RowExprBindCache>>,
}

impl<B: KvStore + Clone + 'static> EmbedRowEval<B> {
  /// Builds the evaluator and its system-function host.
  pub(crate) fn new(req: RowEvalHost<B>) -> Self {
    let search_li = effective_search_path(Some(&req.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = req.guc.get("timezone").map_or("UTC", String::as_str);
    let bind_ctx = BindContext::new(
      OrgId::new(req.auth.tenant_id.get()),
      DatabaseId::new(req.auth.db_id.get()),
      req.auth.db_name.as_ref(),
      req.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(tz);
    let role_ctx = RoleContext {
      role_id: RoleId::new(req.auth.principal_id.get()),
      is_superuser: req.auth.is_superuser,
      bypass_rls: req.bypass_rls,
      cap_mask: if req.auth.is_superuser || req.auth.is_system {
        CapMask::from_raw(CAP_TENANT_ADMIN)
      } else {
        CapMask::from_raw(0)
      },
    };
    let udf_eval = SqlUdfEval::new(SqlUdfReq {
      engine: Rc::clone(&req.engine),
      auth: &req.auth,
      bypass_rls: req.bypass_rls,
      catalog: Rc::clone(&req.catalog),
      sequence: &req.sequence,
      guc: &req.guc,
      guc_update_li: req.guc_update_li.clone(),
      listening_channel_li: &req.listening_channel_li,
      backend_pid: req.backend_pid,
      now_micro: req.now_micro,
      abort: req.abort.clone(),
    });
    udf_eval.set_budget(req.budget);
    let sys_host = build_sys_host_for_part(PartSysHostReq {
      engine: req.engine.as_ref(),
      auth: &req.auth,
      catalog: req.catalog.as_ref(),
      sequence: &req.sequence,
      guc: &req.guc,
      guc_update_li: req.guc_update_li.clone(),
      backend_pid: req.backend_pid,
      listening_channel_li: &req.listening_channel_li,
      udf_eval: UdfHook::Strong(&udf_eval),
      abort: req.abort,
    });
    sys_host.set_budget(req.budget);
    Self {
      catalog: req.catalog,
      auth: req.auth,
      bind_ctx,
      role_ctx,
      sys_host,
      now_micro: req.now_micro,
      bind_cache: RefCell::new(None),
    }
  }

  /// Evaluates one `CHECK`, `DEFAULT`, `GENERATED` or trigger `WHEN` expression.
  pub(crate) fn eval(
    &self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> PlResult<OwnedDatum> {
    let (entry, row, slot) = self.bind_row_expr(meta, expr_sql, old, new)?;
    let plan_ref = PlanIr::as_ref(&entry.plan);
    let env = EvalEnv {
      host: Some(self.sys_host.as_ref()),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: self.sys_host.effect(),
    };
    let val_li = self.eval_row_plan(&plan_ref, entry.plan.root(), &row, &slot, env)?;
    Ok(val_li.into_iter().next().unwrap_or(OwnedDatum::Null))
  }

  fn eval_row_plan(
    &self,
    plan: &PlanRef<'_>,
    id: PlanId,
    row: &[OwnedDatum],
    slot: &SlotValue,
    env: EvalEnv<'_, PgHostProvider<B>>,
  ) -> PlResult<Vec<OwnedDatum>> {
    let Some(node) = plan.node(id) else {
      return Err(PlError::raise("XX000", "row expression plan is empty"));
    };
    match node {
      PlanNode::SingleRow => Ok(row.to_vec()),
      PlanNode::Values(values) => {
        let range = values.item_li.start as usize..values.item_li.end as usize;
        let expr_li = plan.expr_ref_li.get(range).unwrap_or_default();
        let mut out = Vec::with_capacity(expr_li.len());
        for &expr in expr_li {
          out.push(eval_expr_env(plan, expr, &[], slot, env).map_err(row_expr_err)?);
        }
        Ok(out)
      }
      PlanNode::Join(join) => {
        let mut combined = self.eval_row_plan(plan, join.left, row, slot, env)?;
        combined.extend(self.eval_row_plan(plan, join.right, row, slot, env)?);
        Ok(combined)
      }
      PlanNode::Project { input, item_li } => {
        let input_row = self.eval_row_plan(plan, *input, row, slot, env)?;
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "row expression projection is empty"))?;
        let mut out = Vec::with_capacity(slice.len());
        for item in slice {
          out.push(eval_expr_env(plan, item.expr, &input_row, slot, env).map_err(row_expr_err)?);
        }
        Ok(out)
      }
      PlanNode::Filter { input, .. } | PlanNode::CteRef(input) => {
        self.eval_row_plan(plan, *input, row, slot, env)
      }
      _ => Err(PlError::raise(
        "0A000",
        "row expression reached an unsupported plan shape",
      )),
    }
  }

  /// Binds `expr_sql` against ephemeral `OLD`/`NEW` row relations.
  fn bind_row_expr(
    &self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> PlResult<BoundRowExpr> {
    let row = values_row(meta, old, new);
    let shape = u8::from(old.is_some()) | (u8::from(new.is_some()) << 1);
    if let Some(entry) = self.cached_expr(meta, expr_sql, shape) {
      let value_li = entry.value_li(old, new);
      let slot = SlotValue {
        param_li: value_li,
        ..SlotValue::default()
      };
      return Ok((entry, row, slot));
    }
    if shape == 0 {
      let sql = format!("SELECT ({expr_sql})");
      let entry = self.bind_entry(meta, expr_sql, shape, sql, Vec::new())?;
      return Ok((entry, row, SlotValue::default()));
    }
    let mut sql = format!("SELECT ({expr_sql}) FROM ");
    let mut alias_li = Vec::new();
    for (img_sel, alias) in [(IMG_OLD, "old"), (IMG_NEW, "new")] {
      let img = match img_sel {
        IMG_OLD => old,
        _ => new,
      };
      let Some(img) = img else {
        continue;
      };
      if !alias_li.is_empty() {
        sql.push_str(" CROSS JOIN ");
      }
      let mut value_li = Vec::new();
      let relation = self.row_relation(alias, meta, img, &mut value_li)?;
      sql.push_str(&relation);
      alias_li.push((img_sel, row_pos_li(meta)));
    }
    let entry = match self.bind_entry(meta, expr_sql, shape, sql, alias_li) {
      Ok(entry) => entry,
      Err(err) => {
        // CHECK and generated expressions may qualify columns with the table
        // name instead of `new`, so retry with that alias before failing.
        if old.is_some() || meta.name.as_str().eq_ignore_ascii_case("new") {
          return Err(err);
        }
        let Some(img) = new else {
          return Err(err);
        };
        if let Some(entry) = self.cached_expr(meta, expr_sql, RETRY_SHAPE) {
          let value_li = entry.value_li(old, new);
          let slot = SlotValue {
            param_li: value_li,
            ..SlotValue::default()
          };
          return Ok((entry, row, slot));
        }
        let mut value_li = Vec::new();
        let relation = self.row_relation(meta.name.as_str(), meta, img, &mut value_li)?;
        let sql = format!("SELECT ({expr_sql}) FROM {relation}");
        let alias_li = vec![(IMG_NEW, row_pos_li(meta))];
        self.bind_entry(meta, expr_sql, RETRY_SHAPE, sql, alias_li)?
      }
    };
    let value_li = entry.value_li(old, new);
    let slot = SlotValue {
      param_li: value_li,
      ..SlotValue::default()
    };
    Ok((entry, row, slot))
  }

  /// Returns the cached binding of `(table, expr, shape)` when resident.
  fn cached_expr(&self, meta: &TableMeta, expr_sql: &str, shape: u8) -> Option<Rc<CachedRowExpr>> {
    let key = (meta.table_id.get(), hash64(expr_sql.as_bytes()), shape);
    let mut cache = self.bind_cache.borrow_mut();
    cache
      .as_mut()?
      .get(&key)
      .filter(|entry| entry.expr_sql == expr_sql)
      .cloned()
  }

  /// Binds one row expression, storing the entry in the per-host cache.
  fn bind_entry(
    &self,
    meta: &TableMeta,
    expr_sql: &str,
    shape: u8,
    sql: String,
    alias_li: Vec<(u8, Vec<usize>)>,
  ) -> PlResult<Rc<CachedRowExpr>> {
    let plan = Rc::new(self.bind(&sql)?);
    let alias_bytes: usize = alias_li
      .iter()
      .map(|(_, pos_li)| {
        size_of::<(u8, Vec<usize>)>()
          .saturating_add(pos_li.len().saturating_mul(size_of::<usize>()))
      })
      .sum();
    let weight = size_of::<RowExprKey>()
      .saturating_add(size_of::<Rc<CachedRowExpr>>())
      .saturating_add(size_of::<CachedRowExpr>())
      .saturating_add(expr_sql.len())
      .saturating_add(plan.node_li.len().saturating_mul(size_of::<PlanNode>()))
      .saturating_add(alias_bytes);
    let entry = Rc::new(CachedRowExpr {
      expr_sql: String::from(expr_sql),
      alias_li,
      plan,
    });
    let key = (meta.table_id.get(), hash64(expr_sql.as_bytes()), shape);
    let mut slot = self.bind_cache.borrow_mut();
    let cache = match slot.as_mut() {
      Some(cache) => cache,
      None => {
        let Ok(created) = WSieve::try_new(ROW_EXPR_CACHE_CAP, ROW_EXPR_CACHE_BYTE_CAP) else {
          return Ok(entry);
        };
        slot.insert(created)
      }
    };
    if weight > cache.max_weight() {
      cache.remove(&key);
      return Ok(entry);
    }
    let _ = cache.insert_on_evict(key, Rc::clone(&entry), weight, |_, _, _| {});
    Ok(entry)
  }

  fn bind(&self, sql: &str) -> PlResult<PlanIr> {
    let plan = bind_sql(
      self.catalog.as_ref(),
      self.bind_ctx.clone(),
      self.role_ctx,
      sql,
    )
    .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?;
    check_billing_privilege(&plan, &self.auth)
      .map_err(|diag| PlError::raise(diag.sqlstate, diag.message.to_string()))?;
    Ok(plan)
  }

  /// Renders one ephemeral relation exposing `img` under `alias`.
  fn row_relation(
    &self,
    alias: &str,
    meta: &TableMeta,
    img: &RowImage,
    value_li: &mut Vec<OwnedDatum>,
  ) -> PlResult<String> {
    let mut item_li = Vec::new();
    let mut name_li = Vec::new();
    for (idx, col) in meta.column_li.iter().enumerate() {
      if col.dropped {
        continue;
      }
      let value = img.val_li.get(idx).cloned().unwrap_or(OwnedDatum::Null);
      value_li.push(value);
      let param = value_li.len();
      item_li.push(format!("${param}::{}", type_spelling(col)));
      name_li.push(format!("\"{}\"", col.name.replace('"', "\"\"")));
    }
    if item_li.is_empty() {
      item_li.push(String::from("NULL::int4"));
    }
    Ok(format!(
      "(VALUES ({})) AS \"{}\" ({})",
      item_li.join(", "),
      alias.replace('"', "\"\""),
      name_li.join(", ")
    ))
  }
}

/// Non-dropped column positions read from one row image.
fn row_pos_li(meta: &TableMeta) -> Vec<usize> {
  meta
    .column_li
    .iter()
    .enumerate()
    .filter(|(_, col)| !col.dropped)
    .map(|(idx, _)| idx)
    .collect()
}

/// Builds the concatenated active-column values of the bound row images.
fn values_row(meta: &TableMeta, old: Option<&RowImage>, new: Option<&RowImage>) -> Vec<OwnedDatum> {
  let mut out = Vec::new();
  for img in [old, new].into_iter().flatten() {
    for (idx, col) in meta.column_li.iter().enumerate() {
      if col.dropped {
        continue;
      }
      out.push(img.val_li.get(idx).cloned().unwrap_or(OwnedDatum::Null));
    }
  }
  out
}

/// SQL type spelling with the column modifier when one exists.
fn type_spelling(col: &ColumnMeta) -> String {
  match col.pg_type {
    SqlType::Bit if col.typmod > 0 => format!("bit({})", col.typmod),
    SqlType::VarBit if col.typmod > 0 => format!("varbit({})", col.typmod),
    other => sql_type_keyword(other).to_owned(),
  }
}

const fn sql_type_keyword(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Bool => "bool",
    SqlType::Int2 => "int2",
    SqlType::Int4 => "int4",
    SqlType::Int8 => "int8",
    SqlType::Float4 => "float4",
    SqlType::Float8 => "float8",
    SqlType::Numeric => "numeric",
    SqlType::Bit => "bit",
    SqlType::VarBit => "varbit",
    SqlType::Date => "date",
    SqlType::Time => "time",
    SqlType::Timestamp => "timestamp",
    SqlType::TimestampTz => "timestamptz",
    SqlType::Interval => "interval",
    SqlType::Uuid => "uuid",
    SqlType::Jsonb => "jsonb",
    SqlType::Json => "json",
    SqlType::Bytea => "bytea",
    _ => "text",
  }
}

/// Executes one typed host operation for the live routine host.
pub(crate) async fn eval_host_op<B: KvStore + Clone + 'static>(
  host: &mut EmbedRoutineHost<B>,
  op: &HostOp,
  arg_li: &[OwnedDatum],
) -> PlResult<OwnedDatum> {
  match op {
    HostOp::Sql(sql) => {
      let wrapped = format!("SELECT ({sql})");
      let outcome = host.execute_sql(&wrapped, arg_li).await?;
      Ok(outcome.first_datum())
    }
    HostOp::Like {
      case_insensitive,
      negated,
    } => eval_like(*case_insensitive, *negated, arg_li),
    HostOp::Concat => eval_concat(arg_li),
    HostOp::Format => eval_format(arg_li),
    HostOp::CollectionGet => eval_array_get(arg_li),
    HostOp::CollectionSet => eval_array_set(arg_li),
    HostOp::CollectionCount => Ok(OwnedDatum::Int4(match arg_li.first() {
      Some(OwnedDatum::Array(array)) => i32::try_from(array.as_ref().len()).unwrap_or(i32::MAX),
      Some(OwnedDatum::Null) | None => 0,
      Some(_) => {
        return Err(PlError::raise("42804", "cannot count a non-array value"));
      }
    })),
    HostOp::CollectionAppend => eval_array_append(arg_li),
    HostOp::RecordGet(field) => {
      if let Some(OwnedDatum::Bool(true)) = arg_li.first() {
        Ok(arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null))
      } else {
        Err(PlError::raise(
          "42703",
          format!("record variable is not assigned: {field}"),
        ))
      }
    }
    _ => Err(PlError::raise(
      "XX000",
      format!("unsupported host operation: {op:?}"),
    )),
  }
}

/// Expands the `%` placeholders of one runtime `RAISE` format.
fn eval_format(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let template = match arg_li.first() {
    Some(OwnedDatum::Text(text)) => text.as_str().to_owned(),
    _ => String::from("raised condition"),
  };
  let value_li = arg_li.get(1..).unwrap_or(&[]);
  let mut out = String::new();
  let mut rest = template.as_str();
  let mut index = 0usize;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push('%');
      rest = tail;
    } else if let Some(value) = value_li.get(index) {
      if value.is_null() {
        out.push_str("<NULL>");
      } else {
        out.push_str(&anydb_pg_plpgsql::format_datum(value));
      }
      index += 1;
      rest = tail;
    } else {
      out.push('%');
      rest = tail;
    }
  }
  out.push_str(rest);
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

/// Upper bound on one PL/pgSQL array subscript.
const ARRAY_ELEM_CAP: usize = 1_048_576;

/// Reads one one-based array element, returning `NULL` outside the bounds.
fn eval_array_get(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  if arg_li.len() == 1 {
    return match array {
      OwnedDatum::Null => Ok(OwnedDatum::Int4(0)),
      OwnedDatum::Array(array) => Ok(OwnedDatum::Int4(
        i32::try_from(array.as_ref().len()).unwrap_or(i32::MAX),
      )),
      _ => Err(PlError::raise(
        "42804",
        "cannot iterate over non-array value",
      )),
    };
  }
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if array.is_null() || index.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Array(array) = array else {
    return Err(PlError::raise(
      "42804",
      "cannot subscript a non-array value",
    ));
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(PlError::raise(
      "42804",
      "array subscript must be an integer",
    ));
  };
  if position < 1 {
    return Ok(OwnedDatum::Null);
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Ok(OwnedDatum::Null);
  };
  Ok(
    array
      .as_ref()
      .get_owned(position)
      .unwrap_or(OwnedDatum::Null),
  )
}

/// Rebuilds one array with a single element replaced, extending with `NULL`s.
fn eval_array_set(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  let value = arg_li.get(2).cloned().unwrap_or(OwnedDatum::Null);
  let (mut item_li, elem_ty) = array_items(&array, &value)?;
  let Some(position) = scalar_i64(&index) else {
    return Err(PlError::raise(
      "42804",
      "array subscript must be an integer",
    ));
  };
  if position < 1 {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  };
  if position >= ARRAY_ELEM_CAP {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  }
  if item_li.len() <= position {
    item_li.resize(position + 1, OwnedDatum::Null);
  }
  item_li[position] = value;
  SqlArray::from_owned_slice(elem_ty, &item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| PlError::raise("42804", "cannot build array value"))
}

/// Appends one value to an array value.
fn eval_array_append(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let value = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  let (mut item_li, elem_ty) = array_items(&array, &value)?;
  item_li.push(value);
  SqlArray::from_owned_slice(elem_ty, &item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| PlError::raise("42804", "cannot build array value"))
}

/// Extracts the element list and element type of one array or `NULL` value.
fn array_items(array: &OwnedDatum, fallback: &OwnedDatum) -> PlResult<(Vec<OwnedDatum>, SqlType)> {
  match array {
    OwnedDatum::Null => Ok((Vec::new(), fallback.sql_type().unwrap_or(SqlType::Text))),
    OwnedDatum::Array(array) => {
      let reader = array.as_ref();
      let item_li = (0..reader.len())
        .map(|idx| reader.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect();
      Ok((item_li, reader.elem_type()))
    }
    _ => Err(PlError::raise(
      "42804",
      "cannot subscript a non-array value",
    )),
  }
}

/// Converts one integer datum into an `i64` subscript.
fn scalar_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int8(inner) => Some(*inner),
    OwnedDatum::Uint1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint8(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Int128(inner) => i64::try_from(inner.get()).ok(),
    OwnedDatum::Uint128(inner) => i64::try_from(inner.get()).ok(),
    _ => None,
  }
}

fn eval_concat(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let left = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let right = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if left.is_null() || right.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let array = matches!(left, OwnedDatum::Array(_)) || matches!(right, OwnedDatum::Array(_));
  let text = matches!(left, OwnedDatum::Text(_)) || matches!(right, OwnedDatum::Text(_));
  if array || !text {
    return Err(PlError::raise("42804", "cannot concatenate these types"));
  }
  let mut out = anydb_pg_plpgsql::format_datum(&left);
  out.push_str(&anydb_pg_plpgsql::format_datum(&right));
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

/// Maps one executor failure while preserving its SQLSTATE diagnostic.
fn row_expr_err(err: ExecError) -> PlError {
  match err {
    ExecError::SequenceRefill => PlError::SequenceRefill,
    other => PlError::raise(other.sqlstate(), other.to_string()),
  }
}

fn eval_like(case_insensitive: bool, negated: bool, arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let value = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let pattern = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if value.is_null() || pattern.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let text = anydb_pg_plpgsql::format_datum(&value);
  let pattern = anydb_pg_plpgsql::format_datum(&pattern);
  let fold = if case_insensitive {
    Fold::Ascii
  } else {
    Fold::None
  };
  let matched = byte_wild::like_match_with(&pattern, &text, Some('\\'), fold)
    .map_err(|_| PlError::raise("22023", "LIKE pattern must not end with escape character"))?;
  Ok(OwnedDatum::Bool(matched != negated))
}
