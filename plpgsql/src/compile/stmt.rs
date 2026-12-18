//! Statement lowering onto the shared VM control-flow model.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  AssignStmt, DeclareStmt, Diagnostic, ExceptionWhen, ExecuteStmt, HostOp, IfBranch, IfStmt,
  LogicalOp, LoopStmt, RaiseFormat, RaiseLevel, RaiseOption, RaiseStmt, ReturnNextStmt,
  ReturnQueryStmt, RoutineBlock, RoutineExpr, RoutineStmt, SqlClass, SqlSource, SqlState,
  TriggerImage, TruthValue,
};
use hipstr::LocalHipStr;

use super::{
  Compiler, assign_stmt,
  dml::IntoSpec,
  equal_expr,
  expr::{StagedExpr, host_expr},
  for_loop::{ForQuerySpec, ForRangeSpec},
  raise::{map_errcode, static_raise_message},
  raise_diag,
  scope::Ty,
};
use crate::{
  ast::{
    CaseBranch, ExprAst, ExprKind, FunctionKind, QueryAst, RaiseAst, RaiseLevel as AstRaiseLevel,
    RaiseOption as AstRaiseOption, Stmt, Target,
  },
  error::{Error, Result, condition_sqlstate},
  parse::infer_dynamic_out_col_li,
};

type IfBranchAst<'a> = &'a [(ExprAst, Vec<Stmt>)];

impl Compiler {
  /// Lowers one statement into `body`.
  pub(super) fn lower_stmt(
    &mut self,
    stmt: &Stmt,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    self.guard(|compiler| compiler.lower_stmt_inner(stmt, body, temp_li))
  }

  fn lower_stmt_inner(
    &mut self,
    stmt: &Stmt,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    match stmt {
      Stmt::Assign { target, expr } => {
        if let Target::Index { base, index } = &**target
          && let Some(bind) = self.lookup(base)
          && bind.ty == Ty::Array
        {
          // Arrays live in scalar storage, so a write rebuilds the array in
          // the host adapter and assigns the result back as one value.
          self.check_writable(bind, base)?;
          let vm_name = bind.vm_name.clone();
          let index = self.lower_expr(index, body, temp_li)?;
          let value = self.lower_expr(expr, body, temp_li)?;
          let updated = host_expr(
            HostOp::CollectionSet,
            vec![RoutineExpr::Variable(vm_name.clone()), index, value],
          );
          body.push(assign_stmt(&vm_name, updated));
          return Ok(());
        }
        let place = self.lower_place(target, body, temp_li)?;
        let value = self.lower_expr(expr, body, temp_li)?;
        body.push(RoutineStmt::Assign(Box::new(AssignStmt { place, value })));
        Ok(())
      }
      Stmt::Block(block) => {
        let block = self.lower_block_ast(block)?;
        body.push(RoutineStmt::Block(Box::new(block)));
        Ok(())
      }
      Stmt::If { branch_li, else_li } => self.lower_if(branch_li, else_li, body, temp_li),
      Stmt::Case {
        operand,
        when_li,
        else_li,
      } => self.lower_case_stmt(operand.as_deref(), when_li, else_li, body, temp_li),
      Stmt::Loop {
        label,
        body: stmt_li,
      } => {
        let block = self.lower_stmt_li_block(stmt_li, None)?;
        body.push(RoutineStmt::Loop(Box::new(LoopStmt {
          label: label.as_deref().map(LocalHipStr::from),
          body: Box::new(block),
        })));
        Ok(())
      }
      Stmt::While {
        label,
        cond,
        body: stmt_li,
      } => self.lower_while(
        label.as_deref().map(String::as_str),
        cond,
        stmt_li,
        body,
        temp_li,
      ),
      Stmt::ForRange {
        label,
        var,
        reverse,
        lo,
        hi,
        step,
        body: stmt_li,
      } => self.lower_for_range(
        ForRangeSpec {
          label: label.as_deref().map(String::as_str),
          var: var.as_str(),
          reverse: *reverse,
          lo,
          hi,
          step: step.as_deref(),
          stmt_li,
        },
        body,
      ),
      Stmt::ForQuery {
        label,
        rec,
        query,
        using_li,
        body: stmt_li,
      } => self.lower_for_query(
        ForQuerySpec {
          label: label.as_deref().map(String::as_str),
          rec: rec.as_str(),
          query,
          using_li,
          stmt_li,
        },
        body,
      ),
      Stmt::Foreach {
        label,
        var,
        array,
        body: stmt_li,
      } => self.lower_foreach(
        label.as_deref().map(String::as_str),
        var.as_str(),
        array,
        stmt_li,
        body,
      ),
      Stmt::Exit { label, when } => {
        self.lower_control(label.as_deref(), when.as_deref(), true, body, temp_li)
      }
      Stmt::Continue { label, when } => {
        self.lower_control(label.as_deref(), when.as_deref(), false, body, temp_li)
      }
      Stmt::Return(expr) => self.lower_return(expr.as_deref(), body, temp_li),
      Stmt::ReturnNext(expr) => self.lower_return_next(expr.as_deref(), body, temp_li),
      Stmt::ReturnQuery(query) => self.lower_return_query(query, body, temp_li),
      Stmt::ReturnQueryExecute { sql, using_li } => {
        self.ensure_set("RETURN QUERY EXECUTE")?;
        let sql = self.lower_expr(sql, body, temp_li)?;
        let arg_li = self.lower_expr_li(using_li, body, temp_li)?;
        body.push(RoutineStmt::ReturnQuery(Box::new(ReturnQueryStmt {
          source: SqlSource::Dynamic(Box::new(sql)),
          arg_li,
        })));
        Ok(())
      }
      Stmt::Raise(raise) => self.lower_raise(raise, body, temp_li),
      Stmt::Execute {
        sql,
        into,
        using_li,
      } => {
        let inferred = match &sql.kind {
          ExprKind::Const(OwnedDatum::Text(text)) => {
            infer_dynamic_out_col_li(text.as_str()).unwrap_or_default()
          }
          _ => Vec::new(),
        };
        let sql = self.lower_expr(sql, body, temp_li)?;
        let arg_li = self.lower_expr_li(using_li, body, temp_li)?;
        let source = SqlSource::Dynamic(Box::new(sql));
        match &into {
          Some(into) => self.lower_into(
            IntoSpec {
              source,
              arg_li,
              out_col_li: &inferred,
              into,
            },
            body,
            temp_li,
          ),
          None => {
            body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
              source,
              arg_li,
              into_li: Vec::new(),
              strict: false,
            })));
            Ok(())
          }
        }
      }
      Stmt::GetDiag { stacked, assign_li } => {
        self.lower_get_diag(*stacked, assign_li, body, temp_li)
      }
      Stmt::Commit => self.lower_txn(true, body),
      Stmt::Rollback => self.lower_txn(false, body),
      Stmt::Perform(query) => {
        if query.sql.is_some() {
          return Err(Error::Unsupported("dynamic query in PERFORM"));
        }
        let (text, arg_li) = self.sql_spec(&query.stmt, body, temp_li)?;
        body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
          source: SqlSource::Static(text),
          arg_li,
          into_li: Vec::new(),
          strict: false,
        })));
        Ok(())
      }
      Stmt::Sql(sql) => self.lower_sql_stmt(sql, body, temp_li),
      Stmt::Null => Ok(()),
    }
  }

  // -------------------------------------------------------------- statements

  fn lower_if(
    &mut self,
    branch_li: IfBranchAst<'_>,
    else_li: &[Stmt],
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let mut arm_li = Vec::with_capacity(branch_li.len());
    for (cond, stmt_li) in branch_li {
      // Stage each condition so an `ELSIF` guard only runs after every earlier
      // arm failed.
      let mut cond_body = Vec::new();
      let mut cond_temp_li = Vec::new();
      let condition = self.lower_expr(cond, &mut cond_body, &mut cond_temp_li)?;
      let arm_body = self.lower_stmt_li_block(stmt_li, None)?;
      arm_li.push(GuardedArm {
        condition,
        cond_body,
        cond_temp_li,
        body: arm_body,
      });
    }
    let mut tail = if else_li.is_empty() {
      None
    } else {
      Some(Box::new(self.lower_stmt_li_block(else_li, None)?))
    };
    for arm in arm_li.into_iter().rev() {
      let mut wrapper_body = arm.cond_body;
      wrapper_body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: arm.condition,
          body: Box::new(arm.body),
        }],
        else_block: tail,
      })));
      tail = Some(Box::new(RoutineBlock {
        label: None,
        decl_li: arm.cond_temp_li,
        body_li: wrapper_body,
        handler_li: Vec::new(),
      }));
    }
    if let Some(tail) = tail {
      body.extend(tail.body_li);
      temp_li.extend(tail.decl_li);
    }
    Ok(())
  }

  fn lower_case_stmt(
    &mut self,
    operand: Option<&ExprAst>,
    when_li: &[CaseBranch],
    else_li: &[Stmt],
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let operand = match operand {
      Some(operand) => Some(self.lower_expr(operand, body, temp_li)?),
      None => None,
    };
    let operand = self.bind_operand_once(operand, body, temp_li);
    let mut arm_li = Vec::with_capacity(when_li.len());
    for (cond_li, stmt_li) in when_li {
      let mut condition = None;
      let mut cond_body = Vec::new();
      let mut cond_temp_li = Vec::new();
      for cond in cond_li {
        let mut item_body = Vec::new();
        let mut item_temp_li = Vec::new();
        let item = self.lower_expr(cond, &mut item_body, &mut item_temp_li)?;
        let test = match &operand {
          Some(value) => equal_expr(value.clone(), item),
          None => item,
        };
        condition = Some(match condition {
          None => {
            cond_body.extend(item_body);
            cond_temp_li.extend(item_temp_li);
            test
          }
          Some(prev) => self.lower_logical_value(
            LogicalOp::Or,
            prev,
            StagedExpr {
              value: test,
              body: item_body,
              temp_li: item_temp_li,
            },
            &mut cond_body,
            &mut cond_temp_li,
          )?,
        });
      }
      let Some(condition) = condition else {
        continue;
      };
      let arm_body = self.lower_stmt_li_block(stmt_li, None)?;
      arm_li.push(GuardedArm {
        condition,
        cond_body,
        cond_temp_li,
        body: arm_body,
      });
    }
    let mut tail = Some(Box::new(if else_li.is_empty() {
      RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![raise_diag(
          SqlState::CASE_NOT_FOUND,
          LocalHipStr::from("case not found"),
        )],
        handler_li: Vec::new(),
      }
    } else {
      self.lower_stmt_li_block(else_li, None)?
    }));
    for arm in arm_li.into_iter().rev() {
      let mut wrapper_body = arm.cond_body;
      wrapper_body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: arm.condition,
          body: Box::new(arm.body),
        }],
        else_block: tail,
      })));
      tail = Some(Box::new(RoutineBlock {
        label: None,
        decl_li: arm.cond_temp_li,
        body_li: wrapper_body,
        handler_li: Vec::new(),
      }));
    }
    if let Some(tail) = tail {
      body.extend(tail.body_li);
      temp_li.extend(tail.decl_li);
    }
    Ok(())
  }

  fn lower_while(
    &mut self,
    label: Option<&str>,
    cond: &ExprAst,
    stmt_li: &[Stmt],
    body: &mut Vec<RoutineStmt>,
    _temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let mut loop_body = Vec::new();
    let mut loop_temp_li = Vec::new();
    let condition = self.lower_expr(cond, &mut loop_body, &mut loop_temp_li)?;
    let exit_when = RoutineExpr::IsTruth {
      expr: Box::new(condition),
      expected: TruthValue::True,
      negated: true,
    };
    loop_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: exit_when,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![RoutineStmt::Exit { label: None }],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    for stmt in stmt_li {
      self.lower_stmt(stmt, &mut loop_body, &mut loop_temp_li)?;
    }
    body.push(RoutineStmt::Loop(Box::new(LoopStmt {
      label: label.map(LocalHipStr::from),
      body: Box::new(RoutineBlock {
        label: None,
        decl_li: loop_temp_li,
        body_li: loop_body,
        handler_li: Vec::new(),
      }),
    })));
    Ok(())
  }

  fn lower_control(
    &mut self,
    label: Option<&str>,
    when: Option<&ExprAst>,
    is_exit: bool,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let stmt = if is_exit {
      RoutineStmt::Exit {
        label: label.map(LocalHipStr::from),
      }
    } else {
      RoutineStmt::Continue {
        label: label.map(LocalHipStr::from),
      }
    };
    match when {
      Some(when) => {
        let condition = self.lower_expr(when, body, temp_li)?;
        body.push(RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![IfBranch {
            condition,
            body: Box::new(RoutineBlock {
              label: None,
              decl_li: Vec::new(),
              body_li: vec![stmt],
              handler_li: Vec::new(),
            }),
          }],
          else_block: None,
        })));
      }
      None => body.push(stmt),
    }
    Ok(())
  }

  fn lower_return(
    &mut self,
    expr: Option<&ExprAst>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    if self.kind == FunctionKind::Function && self.ret == super::RetKind::Trigger {
      return match expr {
        Some(expr) => match &expr.kind {
          ExprKind::Const(OwnedDatum::Null) => {
            body.push(RoutineStmt::Return(Some(Box::new(RoutineExpr::Constant(
              OwnedDatum::Null,
            )))));
            Ok(())
          }
          ExprKind::Var(name) if name.eq_ignore_ascii_case("new") => {
            body.push(RoutineStmt::ReturnTrigger(TriggerImage::New));
            Ok(())
          }
          ExprKind::Var(name) if name.eq_ignore_ascii_case("old") => {
            body.push(RoutineStmt::ReturnTrigger(TriggerImage::Old));
            Ok(())
          }
          _ => Err(Error::raise(
            "42804",
            "RETURN must specify a record or NULL in a trigger function",
          )),
        },
        None => Err(Error::raise(
          "42804",
          "RETURN cannot have no expression in a trigger function",
        )),
      };
    }
    match expr {
      Some(expr) => {
        if self.kind != FunctionKind::Function || self.ret != super::RetKind::Scalar {
          return Err(Error::raise(
            "42804",
            "RETURN cannot have a parameter in this function",
          ));
        }
        let value = self.lower_expr(expr, body, temp_li)?;
        body.push(RoutineStmt::Return(Some(Box::new(value))));
      }
      None => body.push(RoutineStmt::Return(None)),
    }
    Ok(())
  }

  fn lower_return_next(
    &mut self,
    expr: Option<&ExprAst>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    self.ensure_set("RETURN NEXT")?;
    let field_li = match (self.ret, expr) {
      (super::RetKind::SetOfScalar, Some(expr)) => vec![self.lower_expr(expr, body, temp_li)?],
      (super::RetKind::Table | super::RetKind::Record, None) => self
        .out_col_li
        .iter()
        .map(|col| RoutineExpr::Variable(col.var.clone()))
        .collect(),
      (super::RetKind::SetOfScalar, None) => {
        return Err(Error::raise("42804", "RETURN NEXT requires a value"));
      }
      (super::RetKind::Table | super::RetKind::Record, Some(_)) => {
        return Err(Error::raise(
          "42804",
          "RETURN NEXT cannot specify a value in this function",
        ));
      }
      _ => {
        return Err(Error::raise(
          "42804",
          "RETURN NEXT cannot be used in this function",
        ));
      }
    };
    body.push(RoutineStmt::ReturnNext(Box::new(ReturnNextStmt {
      field_li,
    })));
    Ok(())
  }

  fn lower_return_query(
    &mut self,
    query: &QueryAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    self.ensure_set("RETURN QUERY")?;
    if query.sql.is_some() {
      return Err(Error::Internal("dynamic RETURN QUERY not lowered"));
    }
    let (text, arg_li) = self.sql_spec(&query.stmt, body, temp_li)?;
    body.push(RoutineStmt::ReturnQuery(Box::new(ReturnQueryStmt {
      source: SqlSource::Static(text),
      arg_li,
    })));
    Ok(())
  }

  fn ensure_set(&self, what: &str) -> Result<()> {
    if matches!(
      self.ret,
      super::RetKind::SetOfScalar | super::RetKind::Table | super::RetKind::Record
    ) {
      Ok(())
    } else {
      Err(Error::raise(
        "42804",
        format!("{what} cannot be used in a non-set-returning function"),
      ))
    }
  }

  fn lower_raise(
    &mut self,
    raise: &RaiseAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    if let Some(sqlstate) = &raise.sqlstate
      && (sqlstate.len() != 5 || !sqlstate.bytes().all(|byte| byte.is_ascii_alphanumeric()))
    {
      return Err(Error::InvalidParam(format!(
        "invalid SQLSTATE \"{sqlstate}\""
      )));
    }
    if raise.rethrow {
      body.push(RoutineStmt::Rethrow);
      return Ok(());
    }
    let level = raise_level(raise.level);
    let using_li = self.lower_raise_option_li(raise, body, temp_li)?;
    if raise.level == AstRaiseLevel::Exception {
      if let Some(message) = static_raise_message(&raise.format, &raise.arg_li) {
        let sqlstate = raise
          .sqlstate
          .clone()
          .map_or(Ok(SqlState::RAISE_EXCEPTION), |code| {
            SqlState::new(&code)
              .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{code}\"")))
          })?;
        let context = format!("PL/pgSQL function {}", self.display_name());
        let condition = Diagnostic::new(sqlstate, message).with_context(context);
        body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
          level,
          format: RaiseFormat::Condition,
          condition: Some(condition),
          message: None,
          arg_li: Vec::new(),
          using_li,
        })));
        return Ok(());
      }
      // A runtime format cannot be folded, so expand it through the host
      // adapter and keep the condition's context line.
      let format_expr = match &raise.format {
        Some(format) => self.lower_expr(format, body, temp_li)?,
        None => RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from("raised condition"))),
      };
      let mut marker_arg_li = Vec::with_capacity(raise.arg_li.len().saturating_add(1));
      marker_arg_li.push(format_expr);
      marker_arg_li.extend(self.lower_expr_li(&raise.arg_li, body, temp_li)?);
      let message = host_expr(HostOp::Format, marker_arg_li);
      let sqlstate = raise
        .sqlstate
        .clone()
        .map_or(Ok(SqlState::RAISE_EXCEPTION), |code| {
          SqlState::new(&code)
            .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{code}\"")))
        })?;
      let context = format!("PL/pgSQL function {}", self.display_name());
      let condition = Diagnostic::new(sqlstate, "raised condition").with_context(context);
      let mut using_li = using_li;
      // `USING MESSAGE` still wins because it is applied after this entry.
      using_li.insert(0, (RaiseOption::Message, message));
      body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
        level,
        format: RaiseFormat::Condition,
        condition: Some(condition),
        message: None,
        arg_li: Vec::new(),
        using_li,
      })));
      return Ok(());
    }
    let message = match &raise.format {
      Some(format) => Some(self.lower_expr(format, body, temp_li)?),
      None => None,
    };
    let arg_li = self.lower_expr_li(&raise.arg_li, body, temp_li)?;
    let mut using_li = using_li;
    using_li.push((
      RaiseOption::Errcode,
      RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from(level_code(raise.level)))),
    ));
    body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
      level,
      format: RaiseFormat::Message,
      condition: None,
      message,
      arg_li,
      using_li,
    })));
    Ok(())
  }

  fn lower_raise_option_li(
    &mut self,
    raise: &RaiseAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<Vec<(RaiseOption, RoutineExpr)>> {
    let mut option_li = Vec::with_capacity(raise.option_li.len());
    for (option, expr) in &raise.option_li {
      let value = self.lower_expr(expr, body, temp_li)?;
      let value = if *option == AstRaiseOption::Errcode {
        map_errcode(value)
      } else {
        value
      };
      option_li.push((raise_option(*option), value));
    }
    Ok(option_li)
  }

  fn display_name(&self) -> &str {
    if self.name.is_empty() {
      "DO block"
    } else {
      self.name.as_str()
    }
  }

  pub(super) fn lower_expr_li(
    &mut self,
    expr_li: &[ExprAst],
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<Vec<RoutineExpr>> {
    let mut out = Vec::with_capacity(expr_li.len());
    for expr in expr_li {
      out.push(self.lower_expr(expr, body, temp_li)?);
    }
    Ok(out)
  }

  pub(super) fn handler_when(&self, cond_li: &[String]) -> Result<ExceptionWhen> {
    if cond_li.is_empty() {
      return Ok(ExceptionWhen::CatchAll);
    }
    let mut when_li = Vec::with_capacity(cond_li.len());
    for name in cond_li {
      when_li.push(handler_cond(name)?);
    }
    Ok(ExceptionWhen::any_of(when_li))
  }
}

/// One staged `IF` / `CASE` arm.
struct GuardedArm {
  condition: RoutineExpr,
  cond_body: Vec<RoutineStmt>,
  cond_temp_li: Vec<DeclareStmt>,
  body: RoutineBlock,
}

fn handler_cond(name: &str) -> Result<ExceptionWhen> {
  if name.eq_ignore_ascii_case("others") {
    return Ok(ExceptionWhen::CatchAll);
  }
  let upper = name.to_ascii_uppercase();
  if upper.len() == 5 && upper.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    return SqlState::new(&upper)
      .map(ExceptionWhen::SqlState)
      .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{upper}\"")));
  }
  if upper.len() == 2 && upper.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    return SqlClass::new(&upper)
      .map(ExceptionWhen::Class)
      .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE class \"{upper}\"")));
  }
  match condition_sqlstate(name) {
    Some(sqlstate) => SqlState::new(sqlstate)
      .map(ExceptionWhen::SqlState)
      .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{sqlstate}\""))),
    None => Err(Error::raise(
      "42704",
      format!("unrecognized exception condition \"{name}\""),
    )),
  }
}

fn raise_level(level: AstRaiseLevel) -> RaiseLevel {
  match level {
    AstRaiseLevel::Debug => RaiseLevel::Debug,
    AstRaiseLevel::Log => RaiseLevel::Log,
    AstRaiseLevel::Info => RaiseLevel::Info,
    AstRaiseLevel::Notice => RaiseLevel::Notice,
    AstRaiseLevel::Warning => RaiseLevel::Warning,
    AstRaiseLevel::Exception => RaiseLevel::Exception,
  }
}

fn level_code(level: AstRaiseLevel) -> &'static str {
  match level {
    AstRaiseLevel::Debug => "D0001",
    AstRaiseLevel::Log => "L0001",
    AstRaiseLevel::Info => "I0001",
    AstRaiseLevel::Notice => "N0001",
    AstRaiseLevel::Warning => "W0001",
    AstRaiseLevel::Exception => "P0001",
  }
}

fn raise_option(option: AstRaiseOption) -> RaiseOption {
  match option {
    AstRaiseOption::Message => RaiseOption::Message,
    AstRaiseOption::Detail => RaiseOption::Detail,
    AstRaiseOption::Hint => RaiseOption::Hint,
    AstRaiseOption::Errcode => RaiseOption::Errcode,
    AstRaiseOption::Column => RaiseOption::Column,
    AstRaiseOption::Constraint => RaiseOption::Constraint,
    AstRaiseOption::Datatype => RaiseOption::Datatype,
    AstRaiseOption::Table => RaiseOption::Table,
    AstRaiseOption::Schema => RaiseOption::Schema,
  }
}
