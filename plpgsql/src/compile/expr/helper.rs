use super::*;

/// Builds one typed host expression.
pub(in crate::compile) fn host_expr(op: HostOp, arg_li: Vec<RoutineExpr>) -> RoutineExpr {
  RoutineExpr::HostExpr(Box::new(HostExpr { op, arg_li }))
}

/// One lowered value plus the statements and temporaries that compute it.
pub(in crate::compile) struct StagedExpr {
  /// Lowered result expression.
  pub(in crate::compile) value: RoutineExpr,
  /// Statements that must run before the value is read.
  pub(in crate::compile) body: Vec<RoutineStmt>,
  /// Temporaries the statements declare.
  pub(in crate::compile) temp_li: Vec<DeclareStmt>,
}

/// One staged `CASE` arm: predicate, result and the statements needed for each.
pub(super) struct CaseArm {
  pub(super) condition: RoutineExpr,
  pub(super) cond_body: Vec<RoutineStmt>,
  pub(super) cond_temp_li: Vec<DeclareStmt>,
  pub(super) result: RoutineExpr,
  pub(super) result_body: Vec<RoutineStmt>,
  pub(super) result_temp_li: Vec<DeclareStmt>,
}

/// Builds one block with declarations and a statement list.
pub(super) fn block_of(decl_li: Vec<DeclareStmt>, body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li,
    body_li,
    handler_li: Vec::new(),
  }
}

/// Appends one assignment and wraps the staged statements in a block.
pub(super) fn staged_block(
  decl_li: Vec<DeclareStmt>,
  mut body_li: Vec<RoutineStmt>,
  target: &LocalHipStr<'static>,
  value: RoutineExpr,
) -> RoutineBlock {
  body_li.push(assign_stmt(target, value));
  block_of(decl_li, body_li)
}

/// Builds `value IS TRUE` or `value IS FALSE`.
pub(super) fn truth_test(value: &RoutineExpr, expected: bool) -> RoutineExpr {
  RoutineExpr::IsTruth {
    expr: Box::new(value.clone()),
    expected: if expected {
      TruthValue::True
    } else {
      TruthValue::False
    },
    negated: false,
  }
}

/// Builds `CASE WHEN value IS <expected> THEN <result> ELSE NULL END`.
pub(super) fn case_truth(value: &RoutineExpr, expected: bool, result: bool) -> RoutineExpr {
  RoutineExpr::Case {
    operand: None,
    when_li: vec![CaseWhen {
      when: truth_test(value, expected),
      then: RoutineExpr::Constant(OwnedDatum::Bool(result)),
    }],
    else_expr: Some(Box::new(RoutineExpr::Constant(OwnedDatum::Null))),
  }
}

pub(super) fn ty_of_datum(value: &OwnedDatum) -> Ty {
  match value {
    OwnedDatum::Bool(_) => Ty::Bool,
    OwnedDatum::Int1(_)
    | OwnedDatum::Int2(_)
    | OwnedDatum::Int4(_)
    | OwnedDatum::Int8(_)
    | OwnedDatum::Int128(_)
    | OwnedDatum::Uint1(_)
    | OwnedDatum::Uint2(_)
    | OwnedDatum::Uint4(_)
    | OwnedDatum::Uint8(_)
    | OwnedDatum::Uint128(_)
    | OwnedDatum::Float4(_)
    | OwnedDatum::Float8(_)
    | OwnedDatum::Numeric(_)
    | OwnedDatum::Oid(_) => Ty::Numeric,
    OwnedDatum::Text(_) => Ty::Text,
    _ => Ty::Unknown,
  }
}

pub(super) fn compare_op(op: BinOp) -> CompareOp {
  match op {
    BinOp::Eq => CompareOp::Eq,
    BinOp::Ne => CompareOp::Ne,
    BinOp::Lt => CompareOp::Lt,
    BinOp::Le => CompareOp::Le,
    BinOp::Gt => CompareOp::Gt,
    BinOp::Ge => CompareOp::Ge,
    _ => CompareOp::Eq,
  }
}

pub(super) fn arith_op(op: BinOp) -> ArithOp {
  match op {
    BinOp::Add => ArithOp::Add,
    BinOp::Sub => ArithOp::Sub,
    BinOp::Mul => ArithOp::Mul,
    BinOp::Div => ArithOp::Div,
    BinOp::Rem => ArithOp::Rem,
    _ => ArithOp::Add,
  }
}

pub(super) fn ge_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Ge,
    left: Box::new(left),
    right: Box::new(right),
  }
}

pub(super) fn le_expr(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Le,
    left: Box::new(left),
    right: Box::new(right),
  }
}
