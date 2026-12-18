//! Embedded SQL, `INTO`, diagnostics and transaction-control lowering.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  AssignStmt, CompareOp, DeclareStmt, DiagField, ExecuteStmt, GetDiagStmt, IfBranch, IfStmt,
  RoutineBlock, RoutineExpr, RoutinePlace, RoutineStmt, SqlSource, SqlState, TruthValue,
};
use hipstr::LocalHipStr;

use super::{Compiler, assign_stmt, raise_diag, scope::Ty};
use crate::{
  ast::{DiagItem, FunctionKind, IntoAst, SqlAst, Target},
  error::{Error, Result},
};

/// One `INTO` clause awaiting lowering.
pub(super) struct IntoSpec<'a> {
  /// Statement source.
  pub(super) source: SqlSource,
  /// Bound arguments.
  pub(super) arg_li: Vec<RoutineExpr>,
  /// Static query output columns.
  pub(super) out_col_li: &'a [String],
  /// `INTO` targets.
  pub(super) into: &'a IntoAst,
}

impl Compiler {
  pub(super) fn lower_sql_stmt(
    &mut self,
    sql: &SqlAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let (text, arg_li) = self.sql_spec(sql, body, temp_li)?;
    let source = SqlSource::Static(text);
    match &sql.into {
      Some(into) => self.lower_into(
        IntoSpec {
          source,
          arg_li,
          out_col_li: &sql.out_col_li,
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

  pub(super) fn lower_into(
    &mut self,
    spec: IntoSpec<'_>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let IntoSpec {
      source,
      arg_li,
      out_col_li,
      into,
    } = spec;
    let mut into_li = Vec::new();
    let mut record_flag_li = Vec::new();
    for target in &into.target_li {
      if let Target::Var(name) = target
        && let Some(bind) = self.lookup(name)
        && bind.ty == Ty::Record
      {
        self.check_writable(bind, name)?;
        let field_li = if out_col_li.is_empty() {
          self.record_decl_field_li(name)
        } else {
          out_col_li
            .iter()
            .map(|col| LocalHipStr::from(col.to_ascii_lowercase()))
            .collect()
        };
        for field in field_li {
          into_li.push(RoutinePlace::Field {
            base: Box::new(RoutinePlace::Variable(bind.vm_name.clone())),
            field,
          });
        }
        if let Some(flag) = self.record_flag_li.get(bind.vm_name.as_str()).cloned() {
          record_flag_li.push(flag);
        }
        continue;
      }
      into_li.push(self.lower_place(target, body, temp_li)?);
    }
    if into_li.is_empty() {
      // A record with no statically known fields still has to honour STRICT,
      // so inspect the row count reported by the host.
      body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
        source,
        arg_li,
        into_li: Vec::new(),
        strict: false,
      })));
      if into.strict {
        let count = self.fresh_temp(temp_li);
        body.push(RoutineStmt::GetDiag(Box::new(GetDiagStmt {
          stacked: false,
          item_li: vec![(DiagField::RowCount, RoutinePlace::Variable(count.clone()))],
        })));
        body.push(RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![
            IfBranch {
              condition: row_count_check(&count, CompareOp::Eq, 0),
              body: Box::new(raise_block(
                SqlState::STRICT_NO_ROW,
                "query returned no rows for SELECT INTO STRICT",
              )),
            },
            IfBranch {
              condition: row_count_check(&count, CompareOp::Gt, 1),
              body: Box::new(raise_block(
                SqlState::TOO_MANY_ROWS,
                "query returned more than one row for SELECT INTO STRICT",
              )),
            },
          ],
          else_block: None,
        })));
        for flag in record_flag_li {
          body.push(assign_stmt(
            &flag,
            RoutineExpr::Constant(OwnedDatum::Bool(true)),
          ));
        }
      } else {
        for flag in record_flag_li {
          body.push(assign_stmt(&flag, RoutineExpr::Found));
        }
      }
      return Ok(());
    }
    if !into.strict {
      for place in &into_li {
        body.push(assign_stmt_place(
          place.clone(),
          RoutineExpr::Constant(OwnedDatum::Null),
        ));
      }
    }
    body.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
      source,
      arg_li,
      into_li,
      strict: false,
    })));
    if into.strict {
      body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: RoutineExpr::IsTruth {
            expr: Box::new(RoutineExpr::Found),
            expected: TruthValue::True,
            negated: true,
          },
          body: Box::new(raise_block(
            SqlState::STRICT_NO_ROW,
            "query returned no rows for SELECT INTO STRICT",
          )),
        }],
        else_block: None,
      })));
      for flag in record_flag_li {
        body.push(assign_stmt(
          &flag,
          RoutineExpr::Constant(OwnedDatum::Bool(true)),
        ));
      }
    } else {
      // A zero-row non-strict `INTO` leaves the record unassigned so a later
      // field read reports `42703`.
      for flag in record_flag_li {
        body.push(assign_stmt(&flag, RoutineExpr::Found));
      }
    }
    Ok(())
  }

  pub(super) fn lower_place(
    &mut self,
    target: &Target,
    _body: &mut Vec<RoutineStmt>,
    _temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutinePlace> {
    match target {
      Target::Var(name) => {
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        self.check_writable(bind, name)?;
        match bind.ty {
          Ty::Record => Err(Error::TypeMismatch(
            "a whole record can only be assigned by INTO".to_owned(),
          )),
          _ => Ok(RoutinePlace::Variable(bind.vm_name.clone())),
        }
      }
      Target::Field { base, field } => {
        let Some(bind) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(bind, base)?;
        if bind.ty != Ty::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not a record variable"
          )));
        }
        Ok(RoutinePlace::Field {
          base: Box::new(RoutinePlace::Variable(bind.vm_name.clone())),
          field: LocalHipStr::from(field.to_ascii_lowercase()),
        })
      }
      Target::Index { base, .. } => {
        let Some(bind) = self.lookup(base) else {
          return Err(Error::UndefinedVar(base.clone()));
        };
        self.check_writable(bind, base)?;
        if bind.ty != Ty::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{base}\" is not an array variable"
          )));
        }
        Err(Error::Unsupported(
          "array element assignment is only valid in an assignment statement",
        ))
      }
    }
  }

  pub(super) fn check_writable(&self, bind: &super::scope::VarBind, name: &str) -> Result<()> {
    if bind.constant {
      return Err(Error::raise(
        "42601",
        format!("variable \"{name}\" is declared CONSTANT"),
      ));
    }
    Ok(())
  }

  pub(super) fn lower_get_diag(
    &mut self,
    stacked: bool,
    assign_li: &[(Target, DiagItem)],
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    let mut item_li = Vec::with_capacity(assign_li.len());
    for (target, item) in assign_li {
      if stacked {
        if *item == DiagItem::RowCount {
          return Err(Error::raise(
            "42601",
            "ROW_COUNT is not allowed in GET STACKED DIAGNOSTICS",
          ));
        }
      } else if *item != DiagItem::RowCount {
        return Err(Error::raise(
          "42601",
          "exception details are only available in GET STACKED DIAGNOSTICS",
        ));
      }
      item_li.push((diag_field(*item), self.lower_place(target, body, temp_li)?));
    }
    body.push(RoutineStmt::GetDiag(Box::new(GetDiagStmt {
      stacked,
      item_li,
    })));
    Ok(())
  }

  pub(super) fn lower_txn(&mut self, commit: bool, body: &mut Vec<RoutineStmt>) -> Result<()> {
    let static_ok = matches!(self.kind, FunctionKind::Procedure | FunctionKind::Do)
      && self.txn_forbidden == 0
      && !self.security_definer
      && !self.set_guc;
    let stmt = if commit {
      RoutineStmt::Commit
    } else {
      RoutineStmt::Rollback
    };
    if !static_ok {
      body.push(raise_diag(
        SqlState::INVALID_TRANSACTION_TERMINATION,
        LocalHipStr::from("invalid transaction termination"),
      ));
      return Ok(());
    }
    body.push(RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: RoutineExpr::Variable(super::scope::vm_name(super::TXN_ALLOWED_VAR)),
        body: Box::new(RoutineBlock {
          label: None,
          decl_li: Vec::new(),
          body_li: vec![stmt],
          handler_li: Vec::new(),
        }),
      }],
      else_block: Some(Box::new(RoutineBlock {
        label: None,
        decl_li: Vec::new(),
        body_li: vec![raise_diag(
          SqlState::INVALID_TRANSACTION_TERMINATION,
          LocalHipStr::from("invalid transaction termination"),
        )],
        handler_li: Vec::new(),
      })),
    })));
    Ok(())
  }
}

fn assign_stmt_place(place: RoutinePlace, value: RoutineExpr) -> RoutineStmt {
  RoutineStmt::Assign(Box::new(AssignStmt { place, value }))
}

/// Compares the row count reported by `GET DIAGNOSTICS ROW_COUNT`.
fn row_count_check(count: &LocalHipStr<'static>, op: CompareOp, value: i64) -> RoutineExpr {
  RoutineExpr::Compare {
    op,
    left: Box::new(RoutineExpr::Variable(count.clone())),
    right: Box::new(RoutineExpr::Constant(OwnedDatum::Int8(value))),
  }
}

/// Builds a block that raises one diagnostic.
fn raise_block(sqlstate: SqlState, message: &'static str) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise_diag(sqlstate, LocalHipStr::from(message))],
    handler_li: Vec::new(),
  }
}

fn diag_field(item: DiagItem) -> anydb_sql_vm::DiagField {
  match item {
    DiagItem::ReturnedSqlstate => DiagField::SqlState,
    DiagItem::MessageText => DiagField::MessageText,
    DiagItem::ExceptionDetail => DiagField::Detail,
    DiagItem::ExceptionHint => DiagField::Hint,
    DiagItem::ExceptionContext => DiagField::Context,
    DiagItem::ColumnName => DiagField::ColumnName,
    DiagItem::ConstraintName => DiagField::ConstraintName,
    DiagItem::DatatypeName => DiagField::DatatypeName,
    DiagItem::TableName => DiagField::TableName,
    DiagItem::SchemaName => DiagField::SchemaName,
    DiagItem::RowCount => DiagField::RowCount,
  }
}
