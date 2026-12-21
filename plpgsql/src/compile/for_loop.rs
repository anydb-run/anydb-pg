//! Integer and query `FOR` loop lowering.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  CompareOp, DeclareStmt, FetchCursorStmt, ForStmt, HostExpr, HostOp, IfBranch, IfStmt, LogicalOp,
  LoopStmt, OpenCursorStmt, RoutineBlock, RoutineExpr, RoutinePlace, RoutineStmt, SqlSource,
  SqlState, VarKind,
};
use hipstr::LocalHipStr;

use super::{Compiler, assign, assign_stmt, raise_diag, scope::Ty};
use crate::{
  ast::{ExprAst, QueryAst, Stmt},
  error::{Error, Result},
};

/// One integer `FOR` loop awaiting lowering.
pub(super) struct ForRangeSpec<'a> {
  /// Optional loop label.
  pub(super) label: Option<&'a str>,
  /// Loop variable.
  pub(super) var: &'a str,
  /// `REVERSE`.
  pub(super) reverse: bool,
  /// Lower bound.
  pub(super) lo: &'a ExprAst,
  /// Upper bound.
  pub(super) hi: &'a ExprAst,
  /// `BY` step.
  pub(super) step: Option<&'a ExprAst>,
  /// Loop body.
  pub(super) stmt_li: &'a [Stmt],
}

/// One query `FOR` loop awaiting lowering.
pub(super) struct ForQuerySpec<'a> {
  /// Optional loop label.
  pub(super) label: Option<&'a str>,
  /// Loop record variable.
  pub(super) rec: &'a str,
  /// Query or dynamic `EXECUTE`.
  pub(super) query: &'a QueryAst,
  /// `USING` arguments.
  pub(super) using_li: &'a [ExprAst],
  /// Loop body.
  pub(super) stmt_li: &'a [Stmt],
}

impl Compiler {
  pub(super) fn lower_for_range(
    &mut self,
    spec: ForRangeSpec<'_>,
    body: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    let ForRangeSpec {
      label,
      var,
      reverse,
      lo,
      hi,
      step,
      stmt_li,
    } = spec;
    self.push_scope();
    let mut temp_li = Vec::new();
    let mut outer_body = Vec::new();
    let lo_var = self.fresh_temp(&mut temp_li);
    let hi_var = self.fresh_temp(&mut temp_li);
    let step_var = self.fresh_temp(&mut temp_li);
    let loop_var = super::scope::vm_name(var);
    self.bind(var, loop_var.clone(), Ty::Numeric, false)?;

    // Evaluate every bound once; the shared VM re-reads only these temporaries
    // so side effects cannot run twice.
    let lo_expr = self.lower_expr(lo, &mut outer_body, &mut temp_li)?;
    assign(&mut outer_body, &lo_var, lo_expr);
    let hi_expr = self.lower_expr(hi, &mut outer_body, &mut temp_li)?;
    assign(&mut outer_body, &hi_var, hi_expr);
    match step {
      Some(step) => {
        let step_expr = self.lower_expr(step, &mut outer_body, &mut temp_li)?;
        assign(&mut outer_body, &step_var, step_expr);
        // A NULL `BY` value defaults to one.
        outer_body.push(RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![IfBranch {
            condition: RoutineExpr::IsNull {
              expr: Box::new(RoutineExpr::Variable(step_var.clone())),
              negated: false,
            },
            body: Box::new(RoutineBlock {
              label: None,
              decl_li: Vec::new(),
              body_li: vec![assign_stmt(
                &step_var,
                RoutineExpr::Constant(OwnedDatum::Int4(1)),
              )],
              handler_li: Vec::new(),
            }),
          }],
          else_block: None,
        })));
      }
      None => assign(
        &mut outer_body,
        &step_var,
        RoutineExpr::Constant(OwnedDatum::Int4(1)),
      ),
    }
    // `REVERSE` only flips the direction; `BY` must still be positive.
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::Compare {
          op: CompareOp::Le,
          left: Box::new(RoutineExpr::Variable(step_var.clone())),
          right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(0))),
        },
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![raise_diag(
            SqlState::DIVISION_BY_ZERO,
            LocalHipStr::from("BY value of FOR loop must be greater than zero"),
          )],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));

    let mut loop_body = Vec::new();
    let mut loop_temp_li = Vec::new();
    for stmt in stmt_li {
      self.lower_stmt(stmt, &mut loop_body, &mut loop_temp_li)?;
    }
    let (from, to) = if reverse {
      (hi_var.clone(), lo_var.clone())
    } else {
      (lo_var.clone(), hi_var.clone())
    };
    // A NULL bound means the loop body never runs.
    let guard = RoutineExpr::Logical {
      op: LogicalOp::And,
      left: Box::new(RoutineExpr::IsNull {
        expr: Box::new(RoutineExpr::Variable(lo_var)),
        negated: true,
      }),
      right: Box::new(RoutineExpr::IsNull {
        expr: Box::new(RoutineExpr::Variable(hi_var)),
        negated: true,
      }),
    };
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: guard,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![RoutineStmt::For(Box::new(ForStmt {
            label: label.map(LocalHipStr::from),
            var: loop_var,
            from: RoutineExpr::Variable(from),
            to: RoutineExpr::Variable(to),
            step: Some(RoutineExpr::Variable(step_var)),
            reverse,
            body: Box::new(RoutineBlock {
              label: None,
              decl_li: loop_temp_li,
              body_li: loop_body,
              handler_li: Vec::new(),
            }),
          }))],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    self.pop_scope();
    body.push(RoutineStmt::Block(Box::new(RoutineBlock {
      label: None,
      decl_li: temp_li,
      body_li: outer_body,
      handler_li: Vec::new(),
    })));
    Ok(())
  }

  pub(super) fn lower_for_query(
    &mut self,
    spec: ForQuerySpec<'_>,
    body: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    let ForQuerySpec {
      label,
      rec,
      query,
      using_li,
      stmt_li,
    } = spec;
    self.push_scope();
    let mut temp_li = Vec::new();
    let (rec_var, rec_flag) = if let Some((vm_name, constant)) = self
      .lookup(rec)
      .filter(|bind| matches!(bind.ty, Ty::Record))
      .map(|bind| (bind.vm_name.clone(), bind.constant))
    {
      if constant {
        self.pop_scope();
        return Err(Error::raise(
          "42601",
          format!("loop variable \"{rec}\" is declared CONSTANT"),
        ));
      }
      let flag = match self.record_flag_li.get(vm_name.as_str()).cloned() {
        Some(flag) => flag,
        None => {
          let flag = self.fresh_flag(&mut temp_li, false);
          self.set_record_flag(vm_name.as_str().to_owned(), flag.clone())?;
          flag
        }
      };
      (vm_name, flag)
    } else {
      let rec_var = super::scope::vm_name(rec);
      temp_li.push(DeclareStmt {
        name: rec_var.clone(),
        kind: VarKind::Record {
          field_li: self.record_decl_field_li(rec),
        },
        value: None,
        constant: false,
        not_null: false,
      });
      self.bind(rec, rec_var.clone(), Ty::Record, false)?;
      let rec_flag = self.fresh_flag(&mut temp_li, false);
      self.set_record_flag(rec_var.as_str().to_owned(), rec_flag.clone())?;
      (rec_var, rec_flag)
    };
    let cursor = self.fresh_cursor();
    let generated_label = self.fresh_label();
    let exit_label = label.map(LocalHipStr::from).unwrap_or(generated_label);
    let mut block_body = Vec::new();
    let (source, arg_li) = match &query.sql {
      Some(sql) => (
        SqlSource::Dynamic(Box::new(self.lower_expr(
          sql,
          &mut block_body,
          &mut temp_li,
        )?)),
        self.lower_expr_li(using_li, &mut block_body, &mut temp_li)?,
      ),
      None => {
        let (text, arg_li) = self.sql_spec(&query.stmt, &mut block_body, &mut temp_li)?;
        (SqlSource::Static(text), arg_li)
      }
    };
    let field_li = if query.stmt.out_col_li.is_empty() {
      self.record_decl_field_li(rec)
    } else {
      query
        .stmt
        .out_col_li
        .iter()
        .map(|col| LocalHipStr::from(col.to_ascii_lowercase()))
        .collect()
    };
    let into_li = field_li
      .iter()
      .map(|field| RoutinePlace::Field {
        base: Box::new(RoutinePlace::Variable(rec_var.clone())),
        field: field.clone(),
      })
      .collect::<Vec<_>>();
    block_body.push(assign_stmt(
      &rec_flag,
      RoutineExpr::Constant(OwnedDatum::Bool(false)),
    ));
    block_body.push(RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: cursor.clone(),
      source,
      arg_li,
    })));
    let user_block = self.lower_stmt_li_block(stmt_li, None)?;
    let mut loop_body = vec![
      RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
        name: cursor.clone(),
        into_li,
      })),
      RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: RoutineExpr::Not(Box::new(RoutineExpr::Found)),
          body: Box::new(RoutineBlock {
            label: None,
            decl_li: Vec::new(),
            body_li: vec![RoutineStmt::Exit {
              label: Some(exit_label.clone()),
            }],
            handler_li: Vec::new(),
          }),
        }],
        else_block: None,
      })),
      assign_stmt(&rec_flag, RoutineExpr::Constant(OwnedDatum::Bool(true))),
    ];
    loop_body.extend(user_block.body_li);
    let loop_block = RoutineBlock {
      label: None,
      decl_li: user_block.decl_li,
      body_li: loop_body,
      handler_li: Vec::new(),
    };
    block_body.push(RoutineStmt::Loop(Box::new(LoopStmt {
      label: Some(exit_label),
      body: Box::new(loop_block),
    })));
    block_body.push(RoutineStmt::CloseCursor { name: cursor });
    self.pop_scope();
    let block = RoutineBlock {
      label: None,
      decl_li: temp_li,
      body_li: block_body,
      handler_li: Vec::new(),
    };
    body.push(RoutineStmt::Block(Box::new(block)));
    Ok(())
  }

  pub(super) fn lower_foreach(
    &mut self,
    label: Option<&str>,
    var: &str,
    array: &ExprAst,
    stmt_li: &[Stmt],
    body: &mut Vec<RoutineStmt>,
  ) -> Result<()> {
    self.push_scope();
    let mut temp_li = Vec::new();
    let mut outer_body = Vec::new();
    let arr_var = self.fresh_temp(&mut temp_li);
    let len_var = self.fresh_temp(&mut temp_li);
    let idx_var = self.fresh_temp(&mut temp_li);
    let target_vm = if let Some(bind) = self.lookup(var) {
      if bind.constant {
        self.pop_scope();
        return Err(Error::raise(
          "42601",
          format!("loop variable \"{var}\" is declared CONSTANT"),
        ));
      }
      bind.vm_name.clone()
    } else {
      let vm = super::scope::vm_name(var);
      temp_li.push(DeclareStmt {
        name: vm.clone(),
        kind: VarKind::Scalar,
        value: None,
        constant: false,
        not_null: false,
      });
      self.bind(var, vm.clone(), Ty::Unknown, false)?;
      vm
    };
    let arr_expr = self.lower_expr(array, &mut outer_body, &mut temp_li)?;
    assign(&mut outer_body, &arr_var, arr_expr);
    let len_expr = RoutineExpr::HostExpr(Box::new(HostExpr {
      op: HostOp::CollectionGet,
      arg_li: vec![RoutineExpr::Variable(arr_var.clone())],
    }));
    assign(&mut outer_body, &len_var, len_expr);

    let mut loop_temp_li = Vec::new();
    let mut loop_body = vec![assign_stmt(
      &target_vm,
      RoutineExpr::HostExpr(Box::new(HostExpr {
        op: HostOp::CollectionGet,
        arg_li: vec![
          RoutineExpr::Variable(arr_var),
          RoutineExpr::Variable(idx_var.clone()),
        ],
      })),
    )];
    for stmt in stmt_li {
      self.lower_stmt(stmt, &mut loop_body, &mut loop_temp_li)?;
    }

    let guard = RoutineExpr::Compare {
      op: CompareOp::Ge,
      left: Box::new(RoutineExpr::Variable(len_var.clone())),
      right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(1))),
    };
    outer_body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: guard,
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![RoutineStmt::For(Box::new(ForStmt {
            label: label.map(LocalHipStr::from),
            var: idx_var,
            from: RoutineExpr::Constant(OwnedDatum::Int4(1)),
            to: RoutineExpr::Variable(len_var),
            step: Some(RoutineExpr::Constant(OwnedDatum::Int4(1))),
            reverse: false,
            body: Box::new(RoutineBlock {
              label: None,
              decl_li: loop_temp_li,
              body_li: loop_body,
              handler_li: Vec::new(),
            }),
          }))],
          handler_li: Vec::new(),
        }),
      }],
      else_block: None,
    })));
    self.pop_scope();
    body.push(RoutineStmt::Block(Box::new(RoutineBlock {
      label: None,
      decl_li: temp_li,
      body_li: outer_body,
      handler_li: Vec::new(),
    })));
    Ok(())
  }
}
