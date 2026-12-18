//! Expression lowering into shared VM operators with a host escape hatch.
//!
//! The VM cannot evaluate a `HostExpr` that carries unevaluated arguments, so
//! this module lowers such expressions into a temporary assignment driven by a
//! synthetic `Execute` statement. The host implements `HostOp::Sql` by running
//! the scalar expression through the engine.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, CaseWhen, CompareOp, DeclareStmt, HostExpr, HostOp, IfBranch, IfStmt, LogicalOp,
  RoutineBlock, RoutineExpr, RoutineStmt, TruthValue,
};
use hipstr::LocalHipStr;

use super::{
  Compiler, MAX_RECURSION_DEPTH, and_expr, assign_stmt, equal_expr, host_call_sql, scope::Ty,
};
mod helper;

use helper::*;
pub(super) use helper::{StagedExpr, host_expr};

use crate::{
  ast::{ExprAst, ExprKind},
  error::{Error, Result},
  value::{BinOp, UnOp},
};

impl Compiler {
  /// Lowers one expression, emitting any host-evaluation prelude statements.
  pub(super) fn lower_expr(
    &mut self,
    expr: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    self.guard(|compiler| compiler.lower_expr_inner(expr, body, temp_li))
  }

  fn lower_expr_inner(
    &mut self,
    expr: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    match &expr.kind {
      ExprKind::Const(value) => Ok(RoutineExpr::Constant(value.clone())),
      ExprKind::Arg(index) => Ok(RoutineExpr::Variable(
        self.param_var(u16::try_from(*index).unwrap_or(u16::MAX)),
      )),
      ExprKind::Var(name) => {
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        Ok(RoutineExpr::Variable(bind.vm_name.clone()))
      }
      ExprKind::Field(base, field) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("composite expression field access"));
        };
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if bind.ty != Ty::Record {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not a record variable"
          )));
        }
        let vm_name = bind.vm_name.clone();
        self.record_field_expr(vm_name, field, body, temp_li)
      }
      ExprKind::Index(base, index) => {
        let ExprKind::Var(name) = &base.kind else {
          return Err(Error::Unsupported("nested array subscript"));
        };
        let Some(bind) = self.lookup(name) else {
          return Err(Error::UndefinedVar(name.clone()));
        };
        if bind.ty != Ty::Array {
          return Err(Error::TypeMismatch(format!(
            "\"{name}\" is not an array variable"
          )));
        }
        let vm_name = bind.vm_name.clone();
        let mut index = self.lower_expr(index, body, temp_li)?;
        if name.eq_ignore_ascii_case("tg_argv") {
          // `TG_ARGV` is zero-based, while the host array accessor is one-based.
          index = RoutineExpr::Arithmetic {
            op: ArithOp::Add,
            left: Box::new(index),
            right: Box::new(RoutineExpr::Constant(OwnedDatum::Int4(1))),
          };
        }
        // Arrays live in scalar storage, so the host adapter performs the
        // bounds check and element decode in one step.
        Ok(host_expr(
          HostOp::CollectionGet,
          vec![RoutineExpr::Variable(vm_name), index],
        ))
      }
      ExprKind::Call(name, arg_li) => {
        let mut lowered = Vec::with_capacity(arg_li.len());
        for arg in arg_li {
          lowered.push(self.lower_expr(arg, body, temp_li)?);
        }
        let sql = host_call_sql(name, lowered.len());
        self.host_eval(sql, lowered, body, temp_li)
      }
      ExprKind::Array(item_li) => {
        let mut lowered = Vec::with_capacity(item_li.len());
        let mut sql = String::from("ARRAY[");
        for (idx, item) in item_li.iter().enumerate() {
          if idx != 0 {
            sql.push_str(", ");
          }
          sql.push('$');
          sql.push_str(&(idx + 1).to_string());
          lowered.push(self.lower_expr(item, body, temp_li)?);
        }
        sql.push(']');
        if item_li.is_empty() {
          sql.push_str("::text[]");
        }
        self.host_eval(sql, lowered, body, temp_li)
      }
      ExprKind::Query(sql) => {
        let (text, param_li) = self.sql_spec(sql, body, temp_li)?;
        self.host_eval(text.as_str().to_owned(), param_li, body, temp_li)
      }
      ExprKind::Exists(sql) => {
        let (text, param_li) = self.sql_spec(sql, body, temp_li)?;
        let sql = format!("EXISTS ({text})");
        self.host_eval(sql, param_li, body, temp_li)
      }
      ExprKind::Unary(op, inner) => {
        let inner = self.lower_expr(inner, body, temp_li)?;
        match op {
          UnOp::Plus => Ok(inner),
          UnOp::Neg => Ok(RoutineExpr::Negate(Box::new(inner))),
          UnOp::Not => Ok(RoutineExpr::Not(Box::new(inner))),
        }
      }
      ExprKind::Binary(op, lhs, rhs) => self.lower_binary(*op, lhs, rhs, body, temp_li),
      ExprKind::IsNull(inner, negated) => Ok(RoutineExpr::IsNull {
        expr: Box::new(self.lower_expr(inner, body, temp_li)?),
        negated: *negated,
      }),
      ExprKind::IsTruth(inner, expected, negated) => Ok(RoutineExpr::IsTruth {
        expr: Box::new(self.lower_expr(inner, body, temp_li)?),
        expected: if *expected {
          TruthValue::True
        } else {
          TruthValue::False
        },
        negated: *negated,
      }),
      ExprKind::InList(inner, list, negated) => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let mut combined = None;
        for item in list {
          let mut item_body = Vec::new();
          let mut item_temp_li = Vec::new();
          let item = self.lower_expr(item, &mut item_body, &mut item_temp_li)?;
          let test = equal_expr(value.clone(), item);
          combined = Some(match combined {
            None => {
              // The first comparison always runs when the `IN` is evaluated.
              body.extend(item_body);
              temp_li.extend(item_temp_li);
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
              body,
              temp_li,
            )?,
          });
        }
        let Some(combined) = combined else {
          return Ok(RoutineExpr::Constant(OwnedDatum::Bool(*negated)));
        };
        Ok(if *negated {
          RoutineExpr::Not(Box::new(combined))
        } else {
          combined
        })
      }
      ExprKind::Between(inner, lo, hi, negated) => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let low = self.lower_expr(lo, body, temp_li)?;
        let high = self.lower_expr(hi, body, temp_li)?;
        let inside = and_expr(ge_expr(value.clone(), low), le_expr(value, high));
        Ok(if *negated {
          RoutineExpr::Not(Box::new(inside))
        } else {
          inside
        })
      }
      ExprKind::Like {
        expr: inner,
        pattern,
        negated,
        case_insensitive,
      } => {
        let value = self.lower_expr(inner, body, temp_li)?;
        let pattern = self.lower_expr(pattern, body, temp_li)?;
        Ok(host_expr(
          HostOp::Like {
            case_insensitive: *case_insensitive,
            negated: *negated,
          },
          vec![value, pattern],
        ))
      }
      ExprKind::Cast(inner, type_name) => {
        let inner = self.lower_expr(inner, body, temp_li)?;
        self.host_eval(format!("$1::{type_name}"), vec![inner], body, temp_li)
      }
      ExprKind::Case {
        operand,
        when_li,
        else_expr,
      } => self.lower_case_expr(
        operand.as_deref(),
        when_li,
        else_expr.as_deref(),
        body,
        temp_li,
      ),
    }
  }

  fn lower_binary(
    &mut self,
    op: BinOp,
    lhs: &ExprAst,
    rhs: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    if matches!(op, BinOp::And | BinOp::Or) {
      let left = self.lower_expr(lhs, body, temp_li)?;
      // The right operand may emit host-evaluation statements; keep them in a
      // scratch body so they run only when SQL short-circuiting reaches them.
      let mut rhs_body = Vec::new();
      let mut rhs_temp_li = Vec::new();
      let right = self.lower_expr(rhs, &mut rhs_body, &mut rhs_temp_li)?;
      let logical = if op == BinOp::And {
        LogicalOp::And
      } else {
        LogicalOp::Or
      };
      return self.lower_logical_value(
        logical,
        left,
        StagedExpr {
          value: right,
          body: rhs_body,
          temp_li: rhs_temp_li,
        },
        body,
        temp_li,
      );
    }
    self.lower_binary_tree(op, lhs, rhs, body, temp_li)
  }

  /// Lowers nested non-short-circuit `Binary` / `Unary` trees iteratively so
  /// deep left- or right-associative chains stay O(1) on the call stack.
  fn lower_binary_tree(
    &mut self,
    root_op: BinOp,
    root_lhs: &ExprAst,
    root_rhs: &ExprAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    enum Frame<'a> {
      Enter(&'a ExprAst, u16),
      Combine {
        op: BinOp,
        left_ty: Ty,
        right_ty: Ty,
      },
      WrapUnary(UnOp),
    }

    let root_left_ty = self.ty_of(root_lhs);
    let root_right_ty = self.ty_of(root_rhs);
    let mut stack = vec![
      Frame::Combine {
        op: root_op,
        left_ty: root_left_ty,
        right_ty: root_right_ty,
      },
      Frame::Enter(root_rhs, 1),
      Frame::Enter(root_lhs, 1),
    ];
    let mut val_li: Vec<RoutineExpr> = Vec::new();

    while let Some(frame) = stack.pop() {
      match frame {
        Frame::Enter(node, rel_depth) => {
          let total_depth = self.depth.saturating_add(rel_depth);
          if total_depth > MAX_RECURSION_DEPTH {
            return Err(Error::DepthLimit);
          }
          match &node.kind {
            ExprKind::Binary(op, lhs, rhs) if !matches!(op, BinOp::And | BinOp::Or) => {
              let left_ty = self.ty_of(lhs);
              let right_ty = self.ty_of(rhs);
              stack.push(Frame::Combine {
                op: *op,
                left_ty,
                right_ty,
              });
              let next_depth = rel_depth.saturating_add(1);
              stack.push(Frame::Enter(rhs, next_depth));
              stack.push(Frame::Enter(lhs, next_depth));
            }
            ExprKind::Unary(op, inner) => {
              stack.push(Frame::WrapUnary(*op));
              stack.push(Frame::Enter(inner, rel_depth.saturating_add(1)));
            }
            _ => {
              let saved_depth = self.depth;
              self.depth = total_depth;
              let lowered = self.lower_expr_inner(node, body, temp_li);
              self.depth = saved_depth;
              val_li.push(lowered?);
            }
          }
        }
        Frame::WrapUnary(op) => {
          let inner = val_li
            .pop()
            .ok_or(Error::Internal("unary lowering stack underflow"))?;
          let out = match op {
            UnOp::Plus => inner,
            UnOp::Neg => RoutineExpr::Negate(Box::new(inner)),
            UnOp::Not => RoutineExpr::Not(Box::new(inner)),
          };
          val_li.push(out);
        }
        Frame::Combine {
          op,
          left_ty,
          right_ty,
        } => {
          let right = val_li
            .pop()
            .ok_or(Error::Internal("binary rhs stack underflow"))?;
          let left = val_li
            .pop()
            .ok_or(Error::Internal("binary lhs stack underflow"))?;
          let combined =
            self.combine_binary(op, (left_ty, left), (right_ty, right), body, temp_li)?;
          val_li.push(combined);
        }
      }
    }

    val_li
      .pop()
      .ok_or(Error::Internal("binary lowering produced no value"))
  }

  fn combine_binary(
    &mut self,
    op: BinOp,
    (left_ty, left): (Ty, RoutineExpr),
    (right_ty, right): (Ty, RoutineExpr),
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    match op {
      BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
        Ok(RoutineExpr::Compare {
          op: compare_op(op),
          left: Box::new(left),
          right: Box::new(right),
        })
      }
      BinOp::Concat => Ok(host_expr(HostOp::Concat, vec![left, right])),
      BinOp::Pow => self.host_eval("$1 ^ $2".to_owned(), vec![left, right], body, temp_li),
      BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => {
        if left_ty.blocks_local_arith() || right_ty.blocks_local_arith() {
          let sql = format!("$1 {} $2", op.sql_text());
          return self.host_eval(sql, vec![left, right], body, temp_li);
        }
        Ok(RoutineExpr::Arithmetic {
          op: arith_op(op),
          left: Box::new(left),
          right: Box::new(right),
        })
      }
      BinOp::And | BinOp::Or => Err(Error::Internal("logical operator lowered twice")),
    }
  }

  /// Lowers `left AND right` / `left OR right` with SQL short-circuiting.
  ///
  /// Pure right operands stay in a native [`RoutineExpr::Logical`], which the
  /// VM evaluates lazily. When lowering the right operand emitted statements,
  /// those statements are staged inside `IF` branches so `FALSE AND ...` and
  /// `TRUE OR ...` never run them.
  pub(super) fn lower_logical_value(
    &mut self,
    op: LogicalOp,
    left: RoutineExpr,
    right: StagedExpr,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    let StagedExpr {
      value: right,
      body: right_body,
      temp_li: right_temp_li,
    } = right;
    if right_body.is_empty() {
      temp_li.extend(right_temp_li);
      return Ok(RoutineExpr::Logical {
        op,
        left: Box::new(left),
        right: Box::new(right),
      });
    }
    let temp = self.fresh_temp(temp_li);
    let left_true = truth_test(&left, true);
    let left_false = truth_test(&left, false);
    match op {
      LogicalOp::And => {
        let then_block = staged_block(
          right_temp_li.clone(),
          right_body.clone(),
          &temp,
          right.clone(),
        );
        let false_block = block_of(
          Vec::new(),
          vec![assign_stmt(
            &temp,
            RoutineExpr::Constant(OwnedDatum::Bool(false)),
          )],
        );
        let else_block = {
          let mut else_body = right_body;
          let value = case_truth(&right, false, false);
          else_body.push(assign_stmt(&temp, value));
          block_of(right_temp_li, else_body)
        };
        body.push(RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![
            IfBranch {
              condition: left_true,
              body: Box::new(then_block),
            },
            IfBranch {
              condition: left_false,
              body: Box::new(false_block),
            },
          ],
          else_block: Some(Box::new(else_block)),
        })));
      }
      LogicalOp::Or => {
        let true_block = block_of(
          Vec::new(),
          vec![assign_stmt(
            &temp,
            RoutineExpr::Constant(OwnedDatum::Bool(true)),
          )],
        );
        let then_block = staged_block(
          right_temp_li.clone(),
          right_body.clone(),
          &temp,
          right.clone(),
        );
        let else_block = {
          let mut else_body = right_body;
          let value = case_truth(&right, true, true);
          else_body.push(assign_stmt(&temp, value));
          block_of(right_temp_li, else_body)
        };
        body.push(RoutineStmt::If(Box::new(IfStmt {
          branch_li: vec![
            IfBranch {
              condition: left_true,
              body: Box::new(true_block),
            },
            IfBranch {
              condition: left_false,
              body: Box::new(then_block),
            },
          ],
          else_block: Some(Box::new(else_block)),
        })));
      }
    }
    Ok(RoutineExpr::Variable(temp))
  }

  /// Lowers an expression-level `CASE`, staging arm results behind guards.
  fn lower_case_expr(
    &mut self,
    operand: Option<&ExprAst>,
    when_li: &[(ExprAst, ExprAst)],
    else_expr: Option<&ExprAst>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    let operand = match operand {
      Some(operand) => Some(self.lower_expr(operand, body, temp_li)?),
      None => None,
    };
    let operand = self.bind_operand_once(operand, body, temp_li);
    let mut arm_li = Vec::with_capacity(when_li.len());
    let mut effectful = false;
    for (cond, result) in when_li {
      let mut cond_body = Vec::new();
      let mut cond_temp_li = Vec::new();
      let cond_value = self.lower_expr(cond, &mut cond_body, &mut cond_temp_li)?;
      let mut result_body = Vec::new();
      let mut result_temp_li = Vec::new();
      let result_value = self.lower_expr(result, &mut result_body, &mut result_temp_li)?;
      effectful |= !cond_body.is_empty() || !result_body.is_empty();
      arm_li.push(CaseArm {
        condition: cond_value,
        cond_body,
        cond_temp_li,
        result: result_value,
        result_body,
        result_temp_li,
      });
    }
    let else_scratch = match else_expr {
      Some(else_expr) => {
        let mut else_body = Vec::new();
        let mut else_temp_li = Vec::new();
        let value = self.lower_expr(else_expr, &mut else_body, &mut else_temp_li)?;
        effectful |= !else_body.is_empty();
        Some((value, else_body, else_temp_li))
      }
      None => None,
    };
    if !effectful {
      let mut compiled = Vec::with_capacity(arm_li.len());
      for arm in arm_li {
        temp_li.extend(arm.cond_temp_li);
        temp_li.extend(arm.result_temp_li);
        compiled.push(CaseWhen {
          when: arm.condition,
          then: arm.result,
        });
      }
      let else_expr = match else_scratch {
        Some((value, _body, else_temp_li)) => {
          temp_li.extend(else_temp_li);
          Some(Box::new(value))
        }
        None => None,
      };
      return Ok(RoutineExpr::Case {
        operand: operand.map(Box::new),
        when_li: compiled,
        else_expr,
      });
    }
    let result_var = self.fresh_temp(temp_li);
    let mut tail = match else_scratch {
      Some((value, mut else_body, else_temp_li)) => {
        else_body.push(assign_stmt(&result_var, value));
        Some(Box::new(block_of(else_temp_li, else_body)))
      }
      None => Some(Box::new(block_of(
        Vec::new(),
        vec![assign_stmt(
          &result_var,
          RoutineExpr::Constant(OwnedDatum::Null),
        )],
      ))),
    };
    for arm in arm_li.into_iter().rev() {
      let condition = match &operand {
        Some(operand) => equal_expr(operand.clone(), arm.condition),
        None => arm.condition,
      };
      let then_block = staged_block(arm.result_temp_li, arm.result_body, &result_var, arm.result);
      let mut wrapper_body = arm.cond_body;
      wrapper_body.push(RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition,
          body: Box::new(then_block),
        }],
        else_block: tail,
      })));
      tail = Some(Box::new(block_of(arm.cond_temp_li, wrapper_body)));
    }
    let Some(tail) = tail else {
      return Ok(RoutineExpr::Constant(OwnedDatum::Null));
    };
    let RoutineBlock {
      decl_li, body_li, ..
    } = *tail;
    body.extend(body_li);
    temp_li.extend(decl_li);
    Ok(RoutineExpr::Variable(result_var))
  }

  fn ty_of(&self, root: &ExprAst) -> Ty {
    enum TyFrame<'a> {
      Enter(&'a ExprAst),
      CombineArith,
    }

    let mut stack = vec![TyFrame::Enter(root)];
    let mut vals: Vec<Ty> = Vec::new();
    while let Some(frame) = stack.pop() {
      match frame {
        TyFrame::Enter(expr) => match &expr.kind {
          ExprKind::Unary(UnOp::Neg | UnOp::Plus, inner) => {
            stack.push(TyFrame::Enter(inner));
          }
          ExprKind::Binary(
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem | BinOp::Pow,
            lhs,
            rhs,
          ) => {
            stack.push(TyFrame::CombineArith);
            stack.push(TyFrame::Enter(rhs));
            stack.push(TyFrame::Enter(lhs));
          }
          _ => vals.push(self.ty_of_leaf(expr)),
        },
        TyFrame::CombineArith => {
          let right = vals.pop().unwrap_or(Ty::Unknown);
          let left = vals.pop().unwrap_or(Ty::Unknown);
          if left.is_numeric() && right.is_numeric() {
            vals.push(Ty::Numeric);
          } else {
            vals.push(Ty::Unknown);
          }
        }
      }
    }
    vals.pop().unwrap_or(Ty::Unknown)
  }

  fn ty_of_leaf(&self, expr: &ExprAst) -> Ty {
    match &expr.kind {
      ExprKind::Const(value) => ty_of_datum(value),
      ExprKind::Var(name) => self.lookup(name).map_or(Ty::Unknown, |bind| bind.ty),
      ExprKind::Unary(UnOp::Not, _) => Ty::Bool,
      ExprKind::Binary(op, ..) => match op {
        BinOp::And
        | BinOp::Or
        | BinOp::Eq
        | BinOp::Ne
        | BinOp::Lt
        | BinOp::Le
        | BinOp::Gt
        | BinOp::Ge => Ty::Bool,
        BinOp::Concat => Ty::Text,
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem | BinOp::Pow => Ty::Unknown,
      },
      ExprKind::IsNull(..) | ExprKind::IsTruth(..) => Ty::Bool,
      ExprKind::Exists(_) => Ty::Bool,
      ExprKind::InList { .. } | ExprKind::Between { .. } | ExprKind::Like { .. } => Ty::Bool,
      ExprKind::Case { when_li, .. } => {
        let mut ty = None;
        for (_, result) in when_li {
          let item = self.ty_of(result);
          ty = Some(match ty {
            None => item,
            Some(prev) if prev == item => prev,
            Some(_) => Ty::Unknown,
          });
        }
        ty.unwrap_or(Ty::Unknown)
      }
      ExprKind::Array(_) => Ty::Array,
      ExprKind::Arg(_)
      | ExprKind::Field(..)
      | ExprKind::Index(..)
      | ExprKind::Call(..)
      | ExprKind::Query(_)
      | ExprKind::Cast(..)
      | ExprKind::Unary(UnOp::Neg | UnOp::Plus, _) => Ty::Unknown,
    }
  }

  /// Lowers one SQL expression delegated to the host.
  fn host_eval(
    &mut self,
    sql: String,
    arg_li: Vec<RoutineExpr>,
    _body: &mut Vec<RoutineStmt>,
    _temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<RoutineExpr> {
    Ok(host_expr(HostOp::Sql(LocalHipStr::from(sql)), arg_li))
  }
}
