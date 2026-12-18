//! Lowers the PL/pgSQL syntax tree onto `anydb_sql_vm` routine blocks.
//!
//! The compiler resolves names to variable bindings, infers a schema for every
//! record local, emits parameter prologue statements and then lowers each
//! statement to the shared VM's control-flow model. Record fields are folded to
//! lower case because the VM addresses them by exact name.

mod decl;
mod dml;
mod expr;
mod for_loop;
mod raise;
mod scope;
mod sql;
mod stmt;

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  AssignStmt, CompareOp, DeclareStmt, Diagnostic, HandlerKind, HostOp, IfBranch, IfStmt, LogicalOp,
  RaiseStmt, RoutineBlock, RoutineExpr, RoutinePlace, RoutineStmt, SqlState, VarKind,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use self::{
  decl::BlockLayer,
  expr::host_expr,
  scope::{
    ScopeFrame, Ty, VarBind, add_query_field_li, is_record_type, record_field_li_map,
    record_name_set, vm_name,
  },
};
use crate::{
  ast::{BlockAst, FunctionAst, FunctionKind, ParamMode, ReturnAst, Stmt},
  error::{Error, Result},
  ir::{CompiledFunction, MAX_RECURSION_DEPTH, OutCol, ParamDef, RetKind},
};

/// Root variable holding the number of caller-supplied input arguments.
pub(super) const ARG_CNT_VAR: &str = "__argc";

/// Root variable telling transaction control whether this call may commit.
pub(super) const TXN_ALLOWED_VAR: &str = "__txn_allowed";

/// One compiled routine under construction.
pub(super) struct Compiler {
  pub(super) kind: FunctionKind,
  pub(super) ret: RetKind,
  pub(super) scope_li: Vec<ScopeFrame>,
  pub(super) record_field_li: HashMap<String, Vec<String>>,
  pub(super) record_flag_li: HashMap<String, LocalHipStr<'static>>,
  pub(super) out_col_li: Vec<OutCol>,
  pub(super) param_li: Vec<ParamDef>,
  pub(super) input_var_li: Vec<LocalHipStr<'static>>,
  pub(super) input_ty_li: Vec<Ty>,
  pub(super) cursor_cnt: u16,
  pub(super) temp_cnt: u16,
  pub(super) depth: u16,
  pub(super) txn_forbidden: u16,
  pub(super) security_definer: bool,
  pub(super) set_guc: bool,
  pub(super) name: String,
}

/// Compiles one parsed function header and body into a VM routine.
pub fn compile_function(ast: &FunctionAst, source: &str) -> Result<CompiledFunction> {
  let ret = ret_kind(ast);
  let mut compiler = Compiler {
    kind: ast.kind,
    ret,
    scope_li: vec![ScopeFrame::default()],
    record_field_li: HashMap::new(),
    record_flag_li: HashMap::new(),
    out_col_li: Vec::new(),
    param_li: Vec::new(),
    input_var_li: Vec::new(),
    input_ty_li: Vec::new(),
    cursor_cnt: 0,
    temp_cnt: 0,
    depth: 0,
    txn_forbidden: 0,
    security_definer: ast.security_definer,
    set_guc: ast.set_guc,
    name: ast.name.clone(),
  };
  compiler.prepare(ast)?;
  let block = compiler.compile_top(ast)?;
  Ok(CompiledFunction {
    name: ast.name.clone(),
    kind: ast.kind,
    volatility: ast.volatility,
    strict: ast.strict,
    security_definer: ast.security_definer,
    set_guc: ast.set_guc,
    param_li: compiler.param_li,
    ret: compiler.ret,
    out_col_li: compiler.out_col_li,
    block,
    source: source.to_owned(),
    body_src: ast.body_src.clone(),
  })
}

impl Compiler {
  // --------------------------------------------------------------- preparation

  fn prepare(&mut self, ast: &FunctionAst) -> Result<()> {
    let last = ast.param_li.len().saturating_sub(1);
    for (idx, param) in ast.param_li.iter().enumerate() {
      if param.mode == ParamMode::Variadic && idx != last {
        return Err(Error::InvalidParam(
          "VARIADIC parameter must be last".to_owned(),
        ));
      }
    }
    let mut input_idx = 0u16;
    for param in &ast.param_li {
      if param.mode.is_input() {
        input_idx = input_idx.saturating_add(1);
      }
      let var = match &param.name {
        Some(name) => vm_name(name),
        None if param.mode.is_input() => vm_name(&format!("__arg{input_idx}")),
        None => vm_name(&format!("__out{}", self.out_col_li.len() + 1)),
      };
      let ty = if param.mode == ParamMode::Variadic {
        Ty::Array
      } else if is_record_type(&param.type_name) {
        Ty::Record
      } else {
        Ty::from_type_name(&param.type_name)
      };
      if param.mode.is_input() {
        self.input_var_li.push(var.clone());
        self.input_ty_li.push(ty);
      }
      if let Some(name) = &param.name {
        self.bind(name, var.clone(), ty, false)?;
      }
      if param.mode.is_output() {
        self.out_col_li.push(OutCol {
          name: param
            .name
            .clone()
            .unwrap_or_else(|| format!("column{}", self.out_col_li.len() + 1)),
          var: var.clone(),
        });
      }
      self.param_li.push(ParamDef {
        name: param.name.clone(),
        var,
        mode: param.mode,
        type_name: param.type_name.clone(),
        has_default: param.default.is_some(),
      });
    }
    if let ReturnAst::Table(col_li) = &ast.ret {
      for col in col_li {
        let var = vm_name(&col.name);
        let ty = Ty::from_type_name(&col.type_name);
        self.bind(&col.name, var.clone(), ty, false)?;
        self.out_col_li.push(OutCol {
          name: col.name.clone(),
          var,
        });
      }
    }
    if self.ret == RetKind::Trigger {
      self.bind("new", vm_name("new"), Ty::Record, false)?;
      self.bind("old", vm_name("old"), Ty::Record, false)?;
      for (name, ty) in [
        ("tg_name", Ty::Text),
        ("tg_when", Ty::Text),
        ("tg_level", Ty::Text),
        ("tg_op", Ty::Text),
        ("tg_relid", Ty::Numeric),
        ("tg_table_name", Ty::Text),
        ("tg_table_schema", Ty::Text),
        ("tg_nargs", Ty::Numeric),
        ("tg_argv", Ty::Array),
      ] {
        self.bind(name, vm_name(name), ty, true)?;
      }
    }
    let record_set = record_name_set(&ast.body);
    let mut map = record_field_li_map(&ast.body);
    add_query_field_li(&ast.body, &record_set, &mut map);
    self.record_field_li = map;
    Ok(())
  }

  fn compile_top(&mut self, ast: &FunctionAst) -> Result<RoutineBlock> {
    let mut body = Vec::new();
    self.emit_prologue(ast, &mut body)?;
    let inner = self.lower_block_ast(&ast.body)?;
    body.push(RoutineStmt::Block(Box::new(inner)));
    self.emit_terminal(&mut body);
    Ok(RoutineBlock {
      label: None,
      decl_li: Vec::new(),
      body_li: body,
      handler_li: Vec::new(),
    })
  }

  fn emit_prologue(&mut self, ast: &FunctionAst, body: &mut Vec<RoutineStmt>) -> Result<()> {
    let mut input_idx = 0u16;
    for (idx, param) in ast.param_li.iter().enumerate() {
      if !param.mode.is_input() {
        continue;
      }
      input_idx = input_idx.saturating_add(1);
      let Some(default) = &param.default else {
        continue;
      };
      let Some(def) = self.param_li.get(idx) else {
        continue;
      };
      let var = def.var.clone();
      let condition = RoutineExpr::Compare {
        op: CompareOp::Lt,
        left: Box::new(RoutineExpr::Variable(vm_name(ARG_CNT_VAR))),
        right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(i32::from(
          input_idx,
        )))),
      };
      let mut branch_body = Vec::new();
      let mut branch_temp_li = Vec::new();
      let value = self.lower_expr(default, &mut branch_body, &mut branch_temp_li)?;
      branch_body.push(RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable(var),
        value,
      })));
      body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition,
          body: Box::new(RoutineBlock {
            label: None,
            decl_li: branch_temp_li,
            body_li: branch_body,
            handler_li: Vec::new(),
          }),
        }],
        else_block: None,
      })));
    }
    self.emit_strict_guard(ast, body);
    Ok(())
  }

  fn emit_strict_guard(&mut self, ast: &FunctionAst, body: &mut Vec<RoutineStmt>) {
    if !ast.strict {
      return;
    }
    let mut null_expr = None;
    for (idx, param) in ast.param_li.iter().enumerate() {
      if !param.mode.is_input() || param.mode == ParamMode::Variadic {
        continue;
      }
      let Some(def) = self.param_li.get(idx) else {
        continue;
      };
      let test = RoutineExpr::IsNull {
        expr: Box::new(RoutineExpr::Variable(def.var.clone())),
        negated: false,
      };
      null_expr = Some(match null_expr {
        Some(prev) => RoutineExpr::Logical {
          op: LogicalOp::Or,
          left: Box::new(prev),
          right: Box::new(test),
        },
        None => test,
      });
    }
    let Some(condition) = null_expr else {
      return;
    };
    let ret = match self.ret {
      RetKind::Scalar => {
        RoutineStmt::Return(Some(Box::new(RoutineExpr::Constant(OwnedDatum::Null))))
      }
      _ => RoutineStmt::Return(None),
    };
    body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![ret],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
  }

  fn emit_terminal(&self, body: &mut Vec<RoutineStmt>) {
    if self.kind != FunctionKind::Function
      || !matches!(self.ret, RetKind::Scalar | RetKind::Trigger)
      || !self.out_col_li.is_empty()
    {
      return;
    }
    body.push(RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(
        SqlState::ROUTINE_END_WITHOUT_RETURN,
        "control reached end of function without RETURN",
      ),
    ))));
  }

  // ------------------------------------------------------------------- scopes

  pub(super) fn push_scope(&mut self) {
    self.scope_li.push(ScopeFrame::default());
  }

  pub(super) fn pop_scope(&mut self) {
    let Some(frame) = self.scope_li.pop() else {
      return;
    };
    for (key, previous) in frame.record_flag_saved_li.into_iter().rev() {
      match previous {
        Some(flag) => {
          self.record_flag_li.insert(key, flag);
        }
        None => {
          self.record_flag_li.remove(&key);
        }
      }
    }
  }

  /// Installs a record-assignment marker that this scope restores on exit.
  pub(super) fn set_record_flag(&mut self, key: String, flag: LocalHipStr<'static>) -> Result<()> {
    let previous = self.record_flag_li.insert(key.clone(), flag);
    let frame = self
      .scope_li
      .last_mut()
      .ok_or(Error::Internal("missing compile scope"))?;
    frame.record_flag_saved_li.push((key, previous));
    Ok(())
  }

  pub(super) fn bind(
    &mut self,
    name: &str,
    var: LocalHipStr<'static>,
    ty: Ty,
    constant: bool,
  ) -> Result<()> {
    let frame = self
      .scope_li
      .last_mut()
      .ok_or(Error::Internal("missing compile scope"))?;
    if frame
      .bind_li
      .iter()
      .any(|bind| bind.name.eq_ignore_ascii_case(name))
    {
      return Err(Error::DuplicateVar(name.to_owned()));
    }
    frame.bind_li.push(VarBind {
      name: name.to_owned(),
      vm_name: var,
      ty,
      constant,
    });
    Ok(())
  }

  pub(super) fn lookup(&self, name: &str) -> Option<&VarBind> {
    for scope in self.scope_li.iter().rev() {
      for bind in scope.bind_li.iter().rev() {
        if bind.name.eq_ignore_ascii_case(name) {
          return Some(bind);
        }
      }
    }
    None
  }

  pub(super) fn param_var(&self, index: u16) -> LocalHipStr<'static> {
    let idx = usize::from(index.saturating_sub(1));
    self
      .input_var_li
      .get(idx)
      .cloned()
      .unwrap_or_else(|| vm_name(&format!("__arg{index}")))
  }

  /// Static category of one positional input parameter.
  pub(super) fn param_ty(&self, index: u16) -> Ty {
    let idx = usize::from(index.saturating_sub(1));
    self.input_ty_li.get(idx).copied().unwrap_or(Ty::Unknown)
  }

  /// Builds a record field read, failing while the record is unassigned.
  pub(super) fn record_field_expr(
    &mut self,
    vm_name: LocalHipStr<'static>,
    field: &str,
    _body: &mut Vec<RoutineStmt>,
    _temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    let field_expr = RoutineExpr::Field {
      base: Box::new(RoutineExpr::Variable(vm_name.clone())),
      field: LocalHipStr::from(field.to_ascii_lowercase()),
    };
    match self.record_flag_li.get(vm_name.as_str()).cloned() {
      Some(flag) => Ok(host_expr(
        HostOp::RecordGet(LocalHipStr::from(field.to_ascii_lowercase())),
        vec![RoutineExpr::Variable(flag), field_expr],
      )),
      None => Ok(field_expr),
    }
  }

  pub(super) fn record_decl_field_li(&self, name: &str) -> Vec<LocalHipStr<'static>> {
    self
      .record_field_li
      .get(&name.to_ascii_lowercase())
      .map(|field_li| {
        field_li
          .iter()
          .map(|field| LocalHipStr::from(field.to_ascii_lowercase()))
          .collect()
      })
      .unwrap_or_default()
  }

  pub(super) fn guard<T>(&mut self, body: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.depth = self.depth.saturating_add(1);
    if self.depth > MAX_RECURSION_DEPTH {
      self.depth -= 1;
      return Err(Error::DepthLimit);
    }
    let out = body(&mut *self);
    self.depth -= 1;
    out
  }

  pub(super) fn fresh_temp(&mut self, temp_li: &mut Vec<DeclareStmt>) -> LocalHipStr<'static> {
    self.temp_cnt = self.temp_cnt.saturating_add(1);
    let name = vm_name(&format!("__t{}", self.temp_cnt));
    temp_li.push(DeclareStmt {
      name: name.clone(),
      kind: VarKind::Scalar,
      value: None,
      constant: false,
      not_null: false,
    });
    name
  }

  /// Declares one scalar temporary initialized with a boolean.
  pub(super) fn fresh_flag(
    &mut self,
    temp_li: &mut Vec<DeclareStmt>,
    value: bool,
  ) -> LocalHipStr<'static> {
    self.temp_cnt = self.temp_cnt.saturating_add(1);
    let name = vm_name(&format!("__t{}", self.temp_cnt));
    temp_li.push(DeclareStmt {
      name: name.clone(),
      kind: VarKind::Scalar,
      value: Some(RoutineExpr::Constant(OwnedDatum::Bool(value))),
      constant: false,
      not_null: false,
    });
    name
  }

  pub(super) fn fresh_cursor(&mut self) -> LocalHipStr<'static> {
    self.cursor_cnt = self.cursor_cnt.saturating_add(1);
    vm_name(&format!("__c{}", self.cursor_cnt))
  }

  pub(super) fn fresh_label(&mut self) -> LocalHipStr<'static> {
    self.cursor_cnt = self.cursor_cnt.saturating_add(1);
    vm_name(&format!("__l{}", self.cursor_cnt))
  }

  // ---------------------------------------------------------------- blocks

  pub(super) fn lower_block_ast(&mut self, block: &BlockAst) -> Result<RoutineBlock> {
    self.guard(|compiler| compiler.lower_block_inner(block))
  }

  fn lower_block_inner(&mut self, block: &BlockAst) -> Result<RoutineBlock> {
    self.push_scope();
    // Each staged initializer opens a nested handler-free layer, so it runs
    // before the block's own exception savepoint and in declaration order.
    let mut layer_li = vec![BlockLayer::default()];
    for decl in &block.decl_li {
      self.lower_decl(decl, &mut layer_li)?;
    }
    let real_handler = !block.handler_li.is_empty();
    if real_handler {
      self.txn_forbidden = self.txn_forbidden.saturating_add(1);
    }
    {
      let layer = layer_li
        .last_mut()
        .ok_or(Error::Internal("missing block layer"))?;
      for stmt in &block.stmt_li {
        self.lower_stmt(stmt, &mut layer.body_li, &mut layer.decl_li)?;
      }
    }
    if real_handler {
      self.txn_forbidden = self.txn_forbidden.saturating_sub(1);
    }
    let mut handler_li = Vec::with_capacity(block.handler_li.len());
    for handler in &block.handler_li {
      let when = self.handler_when(&handler.cond_li)?;
      self.txn_forbidden = self.txn_forbidden.saturating_add(1);
      let mut handler_body = Vec::new();
      let mut handler_temp_li = Vec::new();
      for stmt in &handler.body {
        self.lower_stmt(stmt, &mut handler_body, &mut handler_temp_li)?;
      }
      self.txn_forbidden = self.txn_forbidden.saturating_sub(1);
      handler_li.push(anydb_sql_vm::ExceptionHandler {
        kind: HandlerKind::Exit,
        when,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: handler_temp_li,
          body_li: handler_body,
          handler_li: Vec::new(),
        }),
      });
    }
    self.pop_scope();
    let mut inner = {
      let layer = layer_li
        .pop()
        .ok_or(Error::Internal("missing block layer"))?;
      RoutineBlock {
        label: block.label.as_deref().map(LocalHipStr::from),
        decl_li: layer.decl_li,
        body_li: layer.body_li,
        handler_li,
      }
    };
    while let Some(layer) = layer_li.pop() {
      let mut body_li = layer.body_li;
      body_li.push(RoutineStmt::Block(Box::new(inner)));
      inner = RoutineBlock {
        label: None,
        decl_li: layer.decl_li,
        body_li,
        handler_li: Vec::new(),
      };
    }
    Ok(inner)
  }

  /// Binds a non-trivial simple-`CASE` operand once, so no `WHEN` arm can
  /// re-evaluate it.
  pub(super) fn bind_operand_once(
    &mut self,
    operand: Option<RoutineExpr>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Option<RoutineExpr> {
    let value = operand?;
    if matches!(value, RoutineExpr::Constant(_) | RoutineExpr::Variable(_)) {
      return Some(value);
    }
    let temp = self.fresh_temp(temp_li);
    assign(body, &temp, value);
    Some(RoutineExpr::Variable(temp))
  }

  /// Lowers a statement list into a fresh nested block with its own temporaries.
  pub(super) fn lower_stmt_li_block(
    &mut self,
    stmt_li: &[Stmt],
    label: Option<&str>,
  ) -> Result<RoutineBlock> {
    let mut body = Vec::new();
    let mut temp_li = Vec::new();
    for stmt in stmt_li {
      self.lower_stmt(stmt, &mut body, &mut temp_li)?;
    }
    Ok(RoutineBlock {
      label: label.map(LocalHipStr::from),
      decl_li: temp_li,
      body_li: body,
      handler_li: Vec::new(),
    })
  }
}

/// Maps a declared return shape to the runtime result form.
pub(super) fn ret_kind(ast: &FunctionAst) -> RetKind {
  if ast.kind != FunctionKind::Function {
    return RetKind::Void;
  }
  match &ast.ret {
    ReturnAst::Void => RetKind::Void,
    ReturnAst::One(type_name) => {
      if type_name.trim().eq_ignore_ascii_case("trigger") {
        RetKind::Trigger
      } else if is_record_type(type_name) {
        RetKind::Record
      } else {
        RetKind::Scalar
      }
    }
    ReturnAst::SetOf(type_name) => {
      if is_record_type(type_name) || ast.param_li.iter().any(|param| param.mode.is_output()) {
        RetKind::Table
      } else {
        RetKind::SetOfScalar
      }
    }
    ReturnAst::Table(_) => RetKind::Table,
  }
}

/// Builds `<name>($1, $2, ...)` for a host-evaluated call.
pub(super) fn host_call_sql(name: &str, arg_cnt: usize) -> String {
  let mut sql = String::with_capacity(name.len() + arg_cnt * 3 + 2);
  sql.push_str(name);
  sql.push('(');
  for index in 1..=arg_cnt {
    if index != 1 {
      sql.push(',');
    }
    sql.push('$');
    sql.push_str(&index.to_string());
  }
  sql.push(')');
  sql
}

/// Appends SQL text with one separating space.
pub(super) fn append_sql(text: &mut String, raw: &str) {
  if raw.is_empty() {
    return;
  }
  if !text.is_empty() {
    text.push(' ');
  }
  text.push_str(raw);
}

/// Builds an equality test used by `CASE` and `IN` lowering.
pub(super) fn equal_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Eq,
    left: Box::new(left),
    right: Box::new(right),
  }
}

/// Builds a three-valued `AND`.
pub(super) fn and_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(left),
    right: Box::new(right),
  }
}

/// Pushes a variable assignment statement.
pub(super) fn assign(
  body: &mut Vec<RoutineStmt>,
  target: &LocalHipStr<'static>,
  value: RoutineExpr,
) {
  body.push(assign_stmt(target, value));
}

/// Builds a variable assignment statement.
pub(super) fn assign_stmt(target: &LocalHipStr<'static>, value: RoutineExpr) -> RoutineStmt {
  RoutineStmt::Assign(Box::new(AssignStmt {
    place: RoutinePlace::Variable(target.clone()),
    value,
  }))
}

/// Builds a raise statement carrying one diagnostic.
pub(super) fn raise_diag(
  sqlstate: SqlState,
  message: impl Into<LocalHipStr<'static>>,
) -> RoutineStmt {
  RoutineStmt::Raise(Box::new(RaiseStmt::exception(Diagnostic::new(
    sqlstate, message,
  ))))
}
