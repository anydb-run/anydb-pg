//! Shared mock host and blocking driver for the integration tests.

use std::{collections::VecDeque, future::Future};

use anydb_base::{OwnedDatum, SqlArray, SqlType};
use anydb_pg_plpgsql::{
  CallCfg, CallResult, CompiledFunction, Error, NoticeLevel, Result, TriggerCtx, compile_create,
  format_datum, invoke_async, invoke_do_async, invoke_trigger_async, notice_level,
};
use anydb_sql_vm::{
  Diagnostic, Error as AnydbSqlVmError, HostOp, Result as VmResult, RoutineCursorSpi,
  RoutineHostSpi,
};
use byte_wild::Fold;
use hio::MockRuntime;
use hipstr::LocalHipStr;

/// Blocks on one `!Send` routine future using the mock reactor.
pub fn block_on<F: Future>(future: F) -> F::Output {
  MockRuntime::new()
    .expect("mock runtime starts")
    .block_on(future)
}

/// Synchronous test facade over the async entrypoints.
pub fn invoke<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
) -> Result<CallResult> {
  block_on(invoke_async(func, host, arg_li, cfg))
}

/// Synchronous test facade over [`invoke_trigger_async`].
pub fn invoke_trigger<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
  old: Option<anydb_pg_plpgsql::Record>,
  new: Option<anydb_pg_plpgsql::Record>,
  cfg: CallCfg,
) -> Result<CallResult> {
  invoke_trigger_with_ctx(func, host, &TriggerCtx::default(), old, new, cfg)
}

/// Synchronous test facade over [`invoke_trigger_async`] with an explicit context.
pub fn invoke_trigger_with_ctx<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
  ctx: &TriggerCtx,
  old: Option<anydb_pg_plpgsql::Record>,
  new: Option<anydb_pg_plpgsql::Record>,
  cfg: CallCfg,
) -> Result<CallResult> {
  block_on(invoke_trigger_async(func, host, ctx, old, new, cfg))
}

/// Synchronous test facade over [`invoke_do_async`].
pub fn invoke_do<H: RoutineHostSpi>(func: &CompiledFunction, host: &mut H) -> Result<CallResult> {
  block_on(invoke_do_async(func, host))
}

/// One queued execution result.
#[derive(Debug, Clone, Default)]
pub struct Outcome {
  /// Command tag such as `UPDATE 3`.
  pub tag: String,
  /// Result column names.
  pub col_name_li: Vec<String>,
  /// Materialized rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
}

impl Outcome {
  /// Builds an outcome carrying only a command tag.
  pub fn tagged(tag: impl Into<String>) -> Self {
    Self {
      tag: tag.into(),
      ..Self::default()
    }
  }

  /// Builds a result set from column names and rows.
  pub fn result(col_name_li: Vec<String>, row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      tag: format!("SELECT {}", row_li.len()),
      col_name_li,
      row_li,
    }
  }

  /// Rows affected or returned.
  fn row_count(&self) -> u64 {
    for token in self.tag.split_ascii_whitespace().rev() {
      if let Ok(value) = token.parse::<u64>() {
        return value;
      }
    }
    u64::try_from(self.row_li.len()).unwrap_or(u64::MAX)
  }
}

/// Cursor over one queued outcome.
pub struct MockCursor {
  col_li: Vec<LocalHipStr<'static>>,
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for MockCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &self.col_li
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    u64::try_from(self.index).unwrap_or(u64::MAX)
  }
}

/// Host that records every call and replays queued results.
#[derive(Default)]
pub struct MockHost {
  /// Current implicit savepoint depth.
  pub depth: u32,
  /// Deepest savepoint depth observed.
  pub max_depth: u32,
  /// `push_savepoint` calls.
  pub push_cnt: u32,
  /// `release_savepoint` calls.
  pub release_cnt: u32,
  /// `rollback_savepoint` calls.
  pub rollback_cnt: u32,
  /// `commit` calls.
  pub commit_cnt: u32,
  /// `rollback` calls.
  pub rollback_txn_cnt: u32,
  /// Prepared SQL texts, indexed by plan id.
  pub plan_li: Vec<String>,
  /// `prepare` calls, including cache hits.
  pub prepare_cnt: u32,
  /// Executions in order: SQL text plus bound parameters.
  pub call_li: Vec<(String, Vec<OwnedDatum>)>,
  /// Queued outcomes consumed by execution.
  pub pending_li: VecDeque<Outcome>,
  /// Non-fatal notices.
  pub notice_li: Vec<(NoticeLevel, String)>,
  /// Expressions delegated to the host.
  pub eval_li: Vec<(String, Vec<OwnedDatum>)>,
}

impl MockHost {
  /// Creates an empty host.
  pub fn new() -> Self {
    Self::default()
  }

  /// Queues one execution result.
  pub fn push_result(&mut self, outcome: Outcome) {
    self.pending_li.push_back(outcome);
  }

  /// Queues one execution result and returns the host.
  pub fn with_result(mut self, outcome: Outcome) -> Self {
    self.push_result(outcome);
    self
  }

  /// SQL texts executed in order.
  pub fn sql_li(&self) -> Vec<&str> {
    self.call_li.iter().map(|(sql, _)| sql.as_str()).collect()
  }

  /// Parameters of the last execution.
  pub fn last_param_li(&self) -> Vec<OwnedDatum> {
    self
      .call_li
      .last()
      .map(|(_, param_li)| param_li.clone())
      .unwrap_or_default()
  }

  fn record(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Outcome {
    self.call_li.push((sql.to_owned(), param_li.to_vec()));
    self
      .pending_li
      .pop_front()
      .unwrap_or_else(|| Outcome::tagged("OK"))
  }

  fn open(&mut self, sql: &str, param_li: &[OwnedDatum]) -> MockCursor {
    let outcome = self.record(sql, param_li);
    MockCursor {
      col_li: outcome
        .col_name_li
        .iter()
        .map(|name| LocalHipStr::from(name.clone()))
        .collect(),
      row_li: outcome.row_li,
      index: 0,
    }
  }

  fn eval_sql(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.eval_li.push((sql.to_owned(), param_li.to_vec()));
    if sql == "SELECT 1 / 0" {
      return Err(Error::raise("22012", "division by zero"));
    }
    if sql == "now()" {
      return Ok(OwnedDatum::Text("2026-01-01 00:00:00+00".into()));
    }
    if sql == "abs($1)"
      && let Some(OwnedDatum::Int4(value)) = param_li.first()
    {
      return Ok(OwnedDatum::Int4(value.abs()));
    }
    if sql == "upper($1)"
      && let Some(OwnedDatum::Text(value)) = param_li.first()
    {
      return Ok(OwnedDatum::Text(value.to_uppercase()));
    }
    if let Some(type_name) = sql.strip_prefix("$1::") {
      let Some(value) = param_li.first() else {
        return Ok(OwnedDatum::Null);
      };
      return cast(value, type_name);
    }
    Ok(OwnedDatum::Null)
  }
}

impl RoutineHostSpi for MockHost {
  type Cursor = MockCursor;
  type Plan = u32;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.prepare_cnt += 1;
    if let Some(idx) = self.plan_li.iter().position(|cached| cached == sql) {
      return Ok(idx as u32);
    }
    let id = self.plan_li.len() as u32;
    self.plan_li.push(sql.to_owned());
    Ok(id)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    let sql = self
      .plan_li
      .get(*plan as usize)
      .cloned()
      .ok_or_else(|| vm_error(Error::raise("XX000", "unknown plan")))?;
    Ok(self.record(&sql, arg_li).row_count())
  }

  async fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> VmResult<Self::Cursor> {
    let sql = self
      .plan_li
      .get(plan as usize)
      .cloned()
      .ok_or_else(|| vm_error(Error::raise("XX000", "unknown plan")))?;
    Ok(self.open(&sql, arg_li))
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    // A raw statement is prepared and executed, mirroring the old host seam.
    self.prepare(sql, arg_li).await?;
    Ok(self.record(sql, arg_li).row_count())
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    self.prepare(sql, arg_li).await?;
    Ok(self.open(sql, arg_li))
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    match op {
      HostOp::Sql(sql) => self.eval_sql(sql.as_str(), arg_li).map_err(vm_error),
      HostOp::Like {
        case_insensitive,
        negated,
      } => {
        let value = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
        let pattern = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
        if value.is_null() || pattern.is_null() {
          return Ok(OwnedDatum::Null);
        }
        let fold = if *case_insensitive {
          Fold::Ascii
        } else {
          Fold::None
        };
        let matched = byte_wild::like_match_with(
          &format_datum(&pattern),
          &format_datum(&value),
          Some('\\'),
          fold,
        )
        .map_err(|_| {
          vm_error(Error::raise(
            "22023",
            "LIKE pattern must not end with escape character",
          ))
        })?;
        Ok(OwnedDatum::Bool(matched != *negated))
      }
      HostOp::Concat => {
        let left = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
        let right = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
        if left.is_null() || right.is_null() {
          return Ok(OwnedDatum::Null);
        }
        let mut out = format_datum(&left);
        out.push_str(&format_datum(&right));
        Ok(OwnedDatum::Text(LocalHipStr::from(out)))
      }
      HostOp::Format => Ok(eval_format(arg_li)),
      HostOp::RecordGet(field) => {
        if let Some(OwnedDatum::Bool(true)) = arg_li.first() {
          Ok(arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null))
        } else {
          Err(vm_error(Error::raise(
            "42703",
            format!("record variable is not assigned: {field}"),
          )))
        }
      }
      HostOp::CollectionGet => eval_array_get(arg_li).map_err(vm_error),
      HostOp::CollectionSet => eval_array_set(arg_li).map_err(vm_error),
      other => Err(vm_error(Error::raise(
        "XX000",
        format!("unsupported host operation: {other:?}"),
      ))),
    }
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.push_cnt += 1;
    self.depth += 1;
    self.max_depth = self.max_depth.max(self.depth);
    Ok(())
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.release_cnt += 1;
    self.depth = self.depth.saturating_sub(1);
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.rollback_cnt += 1;
    self.depth = self.depth.saturating_sub(1);
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    usize::try_from(self.depth).unwrap_or(usize::MAX)
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.rollback_txn_cnt += 1;
    Ok(())
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    self.notice_li.push((
      notice_level(diagnostic.sqlstate.to_string().as_str()),
      diagnostic.message.as_str().to_owned(),
    ));
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    Ok(())
  }
}

/// Upper bound on one PL/pgSQL array subscript.
const ARRAY_ELEM_CAP: usize = 1_048_576;

/// Expands the `%` placeholders of one runtime `RAISE` format.
fn eval_format(arg_li: &[OwnedDatum]) -> OwnedDatum {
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
        out.push_str(&format_datum(value));
      }
      index += 1;
      rest = tail;
    } else {
      out.push('%');
      rest = tail;
    }
  }
  out.push_str(rest);
  OwnedDatum::Text(LocalHipStr::from(out))
}

/// Reads one one-based array element, returning `NULL` outside the bounds.
fn eval_array_get(arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  if arg_li.len() == 1 {
    return match array {
      OwnedDatum::Null => Ok(OwnedDatum::Int4(0)),
      OwnedDatum::Array(array) => Ok(OwnedDatum::Int4(
        i32::try_from(array.as_ref().len()).unwrap_or(i32::MAX),
      )),
      _ => Err(Error::raise("42804", "cannot iterate over non-array value")),
    };
  }
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if array.is_null() || index.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Array(array) = array else {
    return Err(Error::raise("42804", "cannot subscript a non-array value"));
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(Error::raise("42804", "array subscript must be an integer"));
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
fn eval_array_set(arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  let value = arg_li.get(2).cloned().unwrap_or(OwnedDatum::Null);
  let (mut item_li, elem_ty) = match &array {
    OwnedDatum::Null => (Vec::new(), value.sql_type().unwrap_or(SqlType::Text)),
    OwnedDatum::Array(array) => {
      let reader = array.as_ref();
      let item_li = (0..reader.len())
        .map(|idx| reader.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect();
      (item_li, reader.elem_type())
    }
    _ => {
      return Err(Error::raise("42804", "cannot subscript a non-array value"));
    }
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(Error::raise("42804", "array subscript must be an integer"));
  };
  if position < 1 {
    return Err(Error::raise("2202E", "array subscript out of range"));
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Err(Error::raise("2202E", "array subscript out of range"));
  };
  if position >= ARRAY_ELEM_CAP {
    return Err(Error::raise("2202E", "array subscript out of range"));
  }
  if item_li.len() <= position {
    item_li.resize(position + 1, OwnedDatum::Null);
  }
  item_li[position] = value;
  SqlArray::from_owned_slice(elem_ty, &item_li)
    .map(OwnedDatum::Array)
    .map_err(|err| Error::raise("42804", format!("cannot build array value: {err}")))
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

/// Maps one crate error into the procedural VM failure shape.
fn vm_error(error: Error) -> anydb_sql_vm::Error {
  let code = error.sqlstate();
  AnydbSqlVmError::raised(
    Diagnostic::from_code(&code, LocalHipStr::from(error.to_string()))
      .expect("valid SQLSTATE from a plpgsql error"),
  )
}

fn cast(value: &OwnedDatum, type_name: &str) -> Result<OwnedDatum> {
  match type_name.to_ascii_lowercase().as_str() {
    "int" | "int4" | "integer" => match value {
      OwnedDatum::Text(text) => text
        .parse::<i32>()
        .map(OwnedDatum::Int4)
        .map_err(|_| Error::raise("22P02", "invalid input syntax for integer")),
      OwnedDatum::Int4(value) => Ok(OwnedDatum::Int4(*value)),
      OwnedDatum::Int8(value) => Ok(OwnedDatum::Int4(*value as i32)),
      _ => Err(Error::raise("42846", "cannot cast")),
    },
    "text" => Ok(OwnedDatum::Text(datum_text(value).into())),
    _ => Ok(value.clone()),
  }
}

fn datum_text(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => String::new(),
    OwnedDatum::Bool(value) => value.to_string(),
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    other => format!("{other:?}"),
  }
}

/// Builds an outcome with named columns and rows.
pub fn outcome(name_li: &[&str], row_li: Vec<Vec<OwnedDatum>>) -> Outcome {
  Outcome::result(
    name_li.iter().map(|name| (*name).to_owned()).collect(),
    row_li,
  )
}

/// Compiles a `CREATE FUNCTION` statement, panicking on syntax errors.
pub fn compile(src: &str) -> CompiledFunction {
  compile_create(src).expect("function compiles")
}
