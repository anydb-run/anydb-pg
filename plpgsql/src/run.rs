//! Asynchronous invocation of a lowered routine on the shared procedural VM.
//!
//! The host contract is [`RoutineHostSpi`]: every storage-touching method is a
//! `!Send` RPITIT future driven by the caller's `hio` reactor. The VM owns
//! control flow, scoping and exception dispatch, so this module only binds the
//! routine arguments and projects the VM output back into [`CallResult`].

use std::rc::Rc;

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlType};
use anydb_pg_err::OidMap;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_sql_vm::{
  Diagnostic, Error as VmError, HostOp, RecordValue, Result as VmResult, RoutineHostSpi,
  RoutineOutput, RoutineVm, SqlState, VarValue,
};
use hipstr::LocalHipStr;

use crate::{
  ast::{FunctionKind, ParamMode},
  call::{CallCfg, CallResult, Record, TriggerCtx},
  compile::{ARG_CNT_VAR, TXN_ALLOWED_VAR},
  error::{Error, Result},
  ir::{CompiledFunction, RetKind},
};

/// Borrowing adapter so the caller keeps ownership of its async host.
pub(crate) struct HostBorrow<'a, H>(pub(crate) &'a mut H);

impl<H: RoutineHostSpi> RoutineHostSpi for HostBorrow<'_, H> {
  type Cursor = H::Cursor;
  type Plan = H::Plan;

  async fn prepare(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.0.prepare(sql, arg_li).await
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> VmResult<u64> {
    self.0.exec_plan(plan).await
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> VmResult<Self::Cursor> {
    self.0.open_cursor_plan(plan).await
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    self.0.exec_sql(sql, arg_li).await
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    self.0.open_cursor(sql, arg_li).await
  }

  async fn close_cursor(&mut self, cursor: Self::Cursor) -> VmResult<()> {
    self.0.close_cursor(cursor).await
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    self.0.eval_host_op(op, arg_li).await
  }

  async fn exec_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> VmResult<Vec<OwnedDatum>> {
    self.0.exec_host_op(op, arg_li).await
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.0.push_savepoint().await
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.0.release_savepoint().await
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.0.rollback_savepoint().await
  }

  fn savepoint_depth(&self) -> usize {
    self.0.savepoint_depth()
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.0.commit().await
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.0.rollback().await
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    self.0.emit_notice(diagnostic).await
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    self.0.checkpoint().await
  }
}

/// Runs one routine through the shared VM.
pub async fn invoke_async<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
) -> Result<CallResult> {
  check_arg_cnt(func, arg_li)?;
  let mut vm = build_vm(func, host, arg_li, cfg, None)?;
  let output = vm.run(&func.block).await.map_err(map_vm_error)?;
  Ok(finish(func, &vm, output))
}

/// Invokes a compiled `RETURNS trigger` routine with optional `OLD` and `NEW`.
pub async fn invoke_trigger_async<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
  ctx: &TriggerCtx,
  old: Option<Record>,
  new: Option<Record>,
  cfg: CallCfg,
) -> Result<CallResult> {
  let mut vm = build_vm(
    func,
    host,
    &[],
    cfg,
    Some(TriggerBind {
      ctx,
      old: old.as_ref(),
      new: new.as_ref(),
    }),
  )?;
  let output = vm.run(&func.block).await.map_err(map_vm_error)?;
  Ok(finish(func, &vm, output))
}

/// Invokes an anonymous `DO` block.
pub async fn invoke_do_async<H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &mut H,
) -> Result<CallResult> {
  invoke_async(func, host, &[], CallCfg::default()).await
}

fn check_arg_cnt(func: &CompiledFunction, arg_li: &[OwnedDatum]) -> Result<()> {
  let variadic = func
    .param_li
    .iter()
    .any(|param| param.mode == ParamMode::Variadic);
  let mut input_cnt = 0usize;
  let mut required_missing = None;
  let mut supplied = 0usize;
  for param in &func.param_li {
    if !param.mode.is_input() {
      continue;
    }
    input_cnt += 1;
    if param.mode == ParamMode::Variadic {
      break;
    }
    if supplied >= arg_li.len() {
      if !param.has_default && required_missing.is_none() {
        required_missing = Some(());
      }
    } else {
      supplied += 1;
    }
  }
  if required_missing.is_some() {
    return Err(Error::InvalidParam(format!(
      "too few arguments for function \"{}\"",
      func.name
    )));
  }
  if !variadic && arg_li.len() > input_cnt {
    return Err(Error::InvalidParam(format!(
      "too many arguments for function \"{}\"",
      func.name
    )));
  }
  Ok(())
}

/// Trigger frame bound into one VM instance.
struct TriggerBind<'a> {
  ctx: &'a TriggerCtx,
  old: Option<&'a Record>,
  new: Option<&'a Record>,
}

fn build_vm<'h, H: RoutineHostSpi>(
  func: &CompiledFunction,
  host: &'h mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
  trigger: Option<TriggerBind<'_>>,
) -> Result<RoutineVm<HostBorrow<'h, H>, PgDialect>> {
  let mut vm = RoutineVm::<HostBorrow<'h, H>, PgDialect>::with_dialect(HostBorrow(host));
  let argc = i32::try_from(arg_li.len()).unwrap_or(i32::MAX);
  declare(
    &mut vm,
    ARG_CNT_VAR,
    VarValue::Scalar(OwnedDatum::Int4(argc)),
  )?;
  let txn_allowed = cfg.top_level
    && !cfg.explicit_txn
    && !cfg.trigger
    && matches!(func.kind, FunctionKind::Procedure | FunctionKind::Do)
    && !func.security_definer
    && !func.set_guc;
  declare(
    &mut vm,
    TXN_ALLOWED_VAR,
    VarValue::Scalar(OwnedDatum::Bool(txn_allowed)),
  )?;
  let mut arg_idx = 0usize;
  for param in &func.param_li {
    let value = match param.mode {
      ParamMode::Variadic => {
        let rest = arg_li.get(arg_idx..).unwrap_or(&[]);
        arg_idx = arg_li.len();
        let elem_ty = array_elem_type(&param.type_name, rest);
        VarValue::Scalar(pack_array(elem_ty, rest)?)
      }
      ParamMode::In | ParamMode::InOut => {
        let value = match arg_li.get(arg_idx) {
          Some(value) => {
            arg_idx += 1;
            value.clone()
          }
          None => OwnedDatum::Null,
        };
        VarValue::Scalar(value)
      }
      ParamMode::Out => VarValue::Scalar(OwnedDatum::Null),
    };
    declare(&mut vm, param.var.as_str(), value)?;
  }
  for col in &func.out_col_li {
    if vm.scope().contains(col.var.as_str()) {
      continue;
    }
    declare(
      &mut vm,
      col.var.as_str(),
      VarValue::Scalar(OwnedDatum::Null),
    )?;
  }
  if func.ret == RetKind::Trigger {
    let ctx = trigger
      .as_ref()
      .map_or_else(TriggerCtx::default, |bind| bind.ctx.clone());
    let old = trigger.as_ref().and_then(|bind| bind.old);
    let new = trigger.as_ref().and_then(|bind| bind.new);
    declare(&mut vm, "new", record_var(new))?;
    declare(&mut vm, "old", record_var(old))?;
    declare(
      &mut vm,
      "tg_name",
      VarValue::scalar(OwnedDatum::Text(ctx.name.into())),
    )?;
    declare(
      &mut vm,
      "tg_when",
      VarValue::scalar(OwnedDatum::Text(ctx.when.into())),
    )?;
    declare(
      &mut vm,
      "tg_level",
      VarValue::scalar(OwnedDatum::Text(ctx.level.into())),
    )?;
    declare(
      &mut vm,
      "tg_op",
      VarValue::scalar(OwnedDatum::Text(ctx.op.into())),
    )?;
    declare(
      &mut vm,
      "tg_relid",
      VarValue::scalar(OwnedDatum::Uint4(ctx.relid)),
    )?;
    declare(
      &mut vm,
      "tg_table_name",
      VarValue::scalar(OwnedDatum::Text(ctx.table_name.into())),
    )?;
    declare(
      &mut vm,
      "tg_table_schema",
      VarValue::scalar(OwnedDatum::Text(ctx.table_schema.into())),
    )?;
    let nargs = i32::try_from(ctx.arg_li.len()).unwrap_or(i32::MAX);
    declare(
      &mut vm,
      "tg_nargs",
      VarValue::scalar(OwnedDatum::Int4(nargs)),
    )?;
    declare(
      &mut vm,
      "tg_argv",
      VarValue::scalar(pack_trigger_args(&ctx.arg_li)?),
    )?;
  }
  Ok(vm)
}

fn declare<H: RoutineHostSpi, D: SqlDialect>(
  vm: &mut RoutineVm<H, D>,
  name: &str,
  value: VarValue,
) -> Result<()> {
  vm.scope_mut()
    .declare(LocalHipStr::from(name.to_owned()), value, false, false)
    .map(|_| ())
    .map_err(|err| {
      Error::Internal(match err {
        VmError::DuplicateVar(_) => "duplicate routine binding",
        _ => "cannot bind routine variable",
      })
    })
}

/// Packs `TG_ARGV` into a zero-based text array matching PostgreSQL.
fn pack_trigger_args(arg_li: &[String]) -> Result<OwnedDatum> {
  if arg_li.is_empty() {
    return SqlArray::from_owned_slice(SqlType::Text, &[])
      .map(OwnedDatum::Array)
      .map_err(|_| Error::raise("42804", "cannot build array value"));
  }
  let len = i32::try_from(arg_li.len()).unwrap_or(i32::MAX);
  let mut builder = SqlArrayBuilder::with_dim_li(SqlType::Text, &[len], &[0], false, 0)
    .map_err(|_| Error::raise("42804", "cannot build array value"))?;
  for raw in arg_li {
    let datum = Datum::Text(raw.as_str());
    builder
      .push_datum(datum)
      .map_err(|_| Error::raise("42804", "cannot build array value"))?;
  }
  builder
    .finish()
    .map(OwnedDatum::Array)
    .map_err(|_| Error::raise("42804", "cannot build array value"))
}

/// Packs routine array elements into the engine's flat array representation.
fn pack_array(elem_ty: SqlType, item_li: &[OwnedDatum]) -> Result<OwnedDatum> {
  SqlArray::from_owned_slice(elem_ty, item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| Error::raise("42804", "cannot build array value"))
}

/// Projects the declared `VARIADIC` type text onto an element type.
fn array_elem_type(type_name: &str, item_li: &[OwnedDatum]) -> SqlType {
  let base = type_name
    .trim()
    .trim_end_matches("[]")
    .trim_end_matches("array")
    .trim()
    .to_ascii_lowercase();
  match OidMap::sql_type_from_name(&base) {
    Some(SqlType::Char | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Cstring) => {
      SqlType::Text
    }
    Some(ty) => ty.array_element().unwrap_or(ty),
    None => item_li
      .iter()
      .find_map(OwnedDatum::sql_type)
      .unwrap_or(SqlType::Text),
  }
}

fn record_var(record: Option<&Record>) -> VarValue {
  let Some(record) = record else {
    return VarValue::Record(RecordValue {
      name_li: Vec::new(),
      item_li: Vec::new(),
    });
  };
  VarValue::Record(RecordValue {
    name_li: record
      .col_li
      .iter()
      .map(|name| LocalHipStr::from(name.clone()))
      .collect(),
    item_li: record.val_li.clone(),
  })
}

fn finish<H: RoutineHostSpi, D: SqlDialect>(
  func: &CompiledFunction,
  vm: &RoutineVm<H, D>,
  output: RoutineOutput,
) -> CallResult {
  if func.ret == RetKind::Trigger {
    let record = match output {
      RoutineOutput::TriggerNew => trigger_record(vm, "new"),
      RoutineOutput::TriggerOld => trigger_record(vm, "old"),
      _ => None,
    };
    return CallResult {
      record,
      ..CallResult::default()
    };
  }
  let out_row = if func.out_col_li.is_empty() {
    None
  } else {
    Some(
      func
        .out_col_li
        .iter()
        .map(|col| scalar_of(vm, col.var.as_str()))
        .collect::<Vec<_>>(),
    )
  };
  let mut col_li = func
    .out_col_li
    .iter()
    .map(|col| col.name.clone())
    .collect::<Vec<_>>();
  let mut scalar = None;
  let mut row_li = Vec::new();
  match output {
    RoutineOutput::Void => {}
    RoutineOutput::Scalar(value) => scalar = Some(value),
    RoutineOutput::Record(value_li) => row_li.push(value_li),
    RoutineOutput::Set(mut set_li) => {
      if func.ret == RetKind::SetOfScalar {
        for row in &mut set_li {
          let first = row.first().cloned().unwrap_or(OwnedDatum::Null);
          *row = vec![first];
        }
        if col_li.is_empty() {
          col_li.push(String::from("?column?"));
        }
      }
      row_li = set_li;
    }
    RoutineOutput::TriggerNew | RoutineOutput::TriggerOld => {}
  }
  match func.ret {
    RetKind::Void => {
      if let Some(row) = out_row {
        row_li.push(row);
      }
    }
    RetKind::Scalar => {
      if scalar.is_none()
        && let Some(row) = out_row
      {
        scalar = row.into_iter().next();
      }
    }
    RetKind::Record => {
      if row_li.is_empty()
        && let Some(row) = out_row
      {
        row_li.push(row);
      }
    }
    RetKind::SetOfScalar => {
      if col_li.is_empty() {
        col_li.push(String::from("?column?"));
      }
    }
    RetKind::Table | RetKind::Trigger => {}
  }
  CallResult {
    scalar,
    record: None,
    row_li,
    col_li,
  }
}

fn trigger_record<H: RoutineHostSpi, D: SqlDialect>(
  vm: &RoutineVm<H, D>,
  name: &str,
) -> Option<Record> {
  match vm.scope().lookup(name) {
    Some(VarValue::Record(record)) => Some(Record {
      col_li: Rc::new(
        record
          .name_li
          .iter()
          .map(|name| name.as_str().to_owned())
          .collect(),
      ),
      val_li: record.item_li.clone(),
    }),
    _ => None,
  }
}

fn scalar_of<H: RoutineHostSpi, D: SqlDialect>(vm: &RoutineVm<H, D>, name: &str) -> OwnedDatum {
  match vm.scope().lookup(name) {
    Some(VarValue::Scalar(value)) => value.clone(),
    Some(VarValue::Null) | None => OwnedDatum::Null,
    Some(VarValue::Array(item_li)) => {
      let elem_ty = item_li
        .iter()
        .find_map(OwnedDatum::sql_type)
        .unwrap_or(SqlType::Text);
      SqlArray::from_owned_slice(elem_ty, item_li)
        .map(OwnedDatum::Array)
        .unwrap_or(OwnedDatum::Null)
    }
    Some(VarValue::Record(_)) => OwnedDatum::Null,
  }
}

/// Maps one procedural VM failure onto the crate error.
pub(crate) fn map_vm_error(error: VmError) -> Error {
  match error {
    VmError::Raised(diag) | VmError::Host(diag) => {
      let code = diag.sqlstate.to_string();
      if code == "25P04" && diag.message.as_str() == "sequence refill required" {
        return Error::SequenceRefill;
      }
      if code == "XX000" && diag.message.as_str() == "no stacked diagnostic to re-raise" {
        return Error::raise("P0001", "no exception to re-raise");
      }
      Error::from_diag(*diag)
    }
    other => {
      let code = other.sqlstate().unwrap_or(SqlState::UNKNOWN).to_string();
      Error::raise(code, other.to_string())
    }
  }
}
