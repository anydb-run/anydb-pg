//! Expression binding, PostgreSQL coercion and overload resolution.

use core::mem;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, NodeId, NodeList, UnaryOp as AstUnaryOp};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ExprTy};
use func::{BuiltinFuncCall, PluginFuncCall, PreparedFuncCall};
use phf::phf_map;

use super::{Binder, ColumnTypeMeta, MAX_EXPR_DEPTH, QueryOut, TypeSpec};

mod agg;
mod agg_util;
mod array_concat;
mod bind;
mod catalog_help;
mod enum_range;
mod func;
mod literal;
mod operator;
mod predicate;
mod record_field;
mod reduce;
mod scalar;
mod subquery;
mod time_func;

pub(crate) use scalar::order_named_arg;

/// `BETWEEN` modifiers.
#[derive(Debug, Clone, Copy)]
struct BetweenFlag {
  negated: bool,
  symmetric: bool,
}

/// One statically known operator overload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperatorSpec {
  /// Builtin implementing the operator.
  pub func: FuncId,
  /// Result type.
  pub result: SqlType,
}

/// Modifiers attached to one function call.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CallMod {
  distinct: bool,
  order_li: NodeList,
  filter: Option<ExprAstId>,
  over: Option<NodeId>,
}

/// Pre-bound left-hand side of a row constructor comparison or `IN` list.
enum BoundRowLhs {
  Scalar(ExprId),
  Nested(Vec<BoundRowLhs>),
}

impl Drop for BoundRowLhs {
  fn drop(&mut self) {
    let Self::Nested(first_li) = self else {
      return;
    };
    if first_li.is_empty() {
      return;
    }
    let mut stack = mem::take(first_li);
    while let Some(mut item) = stack.pop() {
      if let Self::Nested(inner_li) = &mut item {
        stack.append(inner_li);
      }
    }
  }
}

enum ExprListTarget<'a> {
  ArrayCtor,
  Row,
  Coalesce,
  NullIf,
  InList { value: ExprId, negated: bool },
  Builtin(BuiltinFuncCall),
  Plugin(PluginFuncCall<'a>),
}

struct ExprListState<'a> {
  expr_li: Vec<ExprAstId>,
  next_idx: usize,
  bound_li: Vec<ExprId>,
  target: ExprListTarget<'a>,
}

enum CaseState {
  Operand {
    when_li: Vec<(ExprAstId, ExprAstId)>,
    else_expr: Option<ExprAstId>,
  },
  Cond {
    operand: Option<ExprId>,
    when_li: Vec<(ExprAstId, ExprAstId)>,
    idx: usize,
    arm_li: Vec<(ExprId, ExprId)>,
    else_expr: Option<ExprAstId>,
  },
  Then {
    operand: Option<ExprId>,
    when_li: Vec<(ExprAstId, ExprAstId)>,
    idx: usize,
    cond: ExprId,
    arm_li: Vec<(ExprId, ExprId)>,
    else_expr: Option<ExprAstId>,
  },
  Else {
    arm_li: Vec<(ExprId, ExprId)>,
  },
}

enum BindExprFrame<'a> {
  Unary {
    op: &'a AstUnaryOp<'a>,
    expr: ExprAstId,
  },
  BinaryRight {
    op: &'a str,
    right: ExprAstId,
  },
  FinishBinary {
    op: &'a str,
    left: ExprId,
  },
  FinishCollate,
  FinishIsNull {
    negated: bool,
  },
  FinishIsBool {
    value: Option<bool>,
    negated: bool,
  },
  FinishIsDistinctOther {
    other: ExprAstId,
    negated: bool,
  },
  FinishIsDistinct {
    left: ExprId,
    negated: bool,
  },
  FinishCast {
    spec: TypeSpec,
  },
  FinishField {
    field: &'a str,
  },
  FinishLikePat {
    pattern: ExprAstId,
    escape: Option<ExprAstId>,
    negated: bool,
    case_insensitive: bool,
  },
  FinishLikeEsc {
    left: ExprId,
    escape: Option<ExprAstId>,
    negated: bool,
    case_insensitive: bool,
  },
  FinishLike {
    left: ExprId,
    right: ExprId,
    negated: bool,
    case_insensitive: bool,
  },
  FinishSimilarPat {
    pattern: ExprAstId,
    negated: bool,
  },
  FinishSimilar {
    left: ExprId,
    negated: bool,
  },
  FinishBetweenLow {
    low: ExprAstId,
    high: ExprAstId,
    flag: BetweenFlag,
  },
  FinishBetweenHigh {
    value: ExprId,
    high: ExprAstId,
    flag: BetweenFlag,
  },
  FinishBetween {
    value: ExprId,
    low: ExprId,
    flag: BetweenFlag,
  },
  FinishAtTzZone {
    zone: Option<ExprAstId>,
  },
  FinishAtTz {
    raw_value: ExprId,
  },
  FinishSubscriptLower {
    lower: Option<ExprAstId>,
    upper: Option<ExprAstId>,
    is_slice: bool,
  },
  FinishSubscriptUpper {
    base: ExprId,
    upper: Option<ExprAstId>,
    is_slice: bool,
  },
  FinishSubscript {
    base: ExprId,
    lower: Option<ExprId>,
    is_slice: bool,
  },
  FinishInSubquery(Box<(QueryOut, bool)>),
  FinishQuantifiedArray {
    code: i32,
    all: bool,
    array: ExprAstId,
  },
  FinishQuantified {
    code: i32,
    all: bool,
    left: ExprId,
  },
  FinishInListItems {
    item_li: Vec<ExprAstId>,
    negated: bool,
  },
  FinishCase(Box<CaseState>),
  FinishExprList(Box<ExprListState<'a>>),
}

/// Static vector and numeric operator overloads.
///
/// Comparison, arithmetic and text operators are resolved structurally because
/// their result type depends on the operand pair.
pub(crate) static OPERATOR_MAP: phf::Map<&'static str, OperatorSpec> = phf_map! {
  "<->" => OperatorSpec { func: FuncId::VecL2Distance, result: SqlType::Float8 },
  "<=>" => OperatorSpec { func: FuncId::VecCosineDistance, result: SqlType::Float8 },
  "<#>" => OperatorSpec { func: FuncId::VecNegativeInnerProduct, result: SqlType::Float8 },
  "<+>" => OperatorSpec { func: FuncId::VecL1Distance, result: SqlType::Float8 },
};

/// One step of the iterative expression binding loop.
enum BindStep {
  Value(ExprId),
  Next(ExprAstId),
}

impl<C: CatalogView> Binder<'_, C> {
  /// Binds one AST expression using an explicit heap work stack.
  pub(crate) fn bind_expr(&mut self, arena: &AstArena<'_>, id: ExprAstId) -> Result<ExprId> {
    self.check_stack()?;
    let entry_depth = self.expr_depth;
    let out = self.bind_expr_iter(arena, id);
    self.expr_depth = entry_depth;
    out
  }
  fn finish_like(
    &mut self,
    left: ExprId,
    right: ExprId,
    escape: Option<ExprId>,
    negated: bool,
    case_insensitive: bool,
  ) -> Result<ExprId> {
    let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
    let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
    let ty = self.ty_of(left);
    let other = self.ty_of(right);
    let nullable = ty.nullable || other.nullable;
    let node = if let Some(escape) = escape {
      // `LIKE ... ESCAPE c` carries the escape character as a third
      // argument; the binary form keeps the default backslash escape.
      let escape = self.cast_expr(escape, SqlType::Text, CastContext::Assignment)?;
      let func = if case_insensitive {
        FuncId::LikeInsensitive
      } else {
        FuncId::Like
      };
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(left);
      self.plan.expr_arg_li.push(right);
      self.plan.expr_arg_li.push(escape);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      self.make_expr(
        ExprNode::FuncCall { id: func, arg_li },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )?
    } else {
      let op = if case_insensitive {
        BinaryOp::LikeInsensitive
      } else {
        BinaryOp::Like
      };
      self.make_expr(
        ExprNode::Binary { op, left, right },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )?
    };
    self.canonicalize(node, "pg_catalog.like")?;
    self.negate_if(negated, node, ty.nullable || other.nullable)
  }

  fn finish_similar(&mut self, left: ExprId, right: ExprId, negated: bool) -> Result<ExprId> {
    let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
    let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
    let ty = self.ty_of(left);
    let other = self.ty_of(right);
    let nullable = ty.nullable || other.nullable;
    let node = self.make_expr(
      ExprNode::Binary {
        op: BinaryOp::SimilarTo,
        left,
        right,
      },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable,
      },
    )?;
    self.canonicalize(node, "pg_catalog.similar")?;
    self.negate_if(negated, node, nullable)
  }

  fn finish_cast(&mut self, value: ExprId, spec: TypeSpec) -> Result<ExprId> {
    let TypeSpec {
      sql_type: to,
      typmod: type_mod,
      ..
    } = spec;
    // A `reg*` cast on a bare parameter maps the client-supplied catalog
    // name to its OID, so the parameter stays `text` and the session host
    // resolves it at evaluation time.
    if matches!(
      to,
      SqlType::Regclass
        | SqlType::Regtype
        | SqlType::Regproc
        | SqlType::Regnamespace
        | SqlType::Regrole
    ) && let Some(index) = self.param_of(value)
    {
      self.constrain_param(index, SqlType::Text);
      if let Some(ty) = self.plan.expr_ty_li.get_mut(value.index()) {
        ty.sql_type = SqlType::Text;
      }
      let nullable = self.ty_of(value).nullable;
      let expr = self.make_expr(
        ExprNode::Cast {
          arg: value,
          to,
          type_mod,
        },
        ExprTy {
          sql_type: to,
          nullable,
        },
      )?;
      self.set_cast_expr_meta(expr, spec);
      return Ok(expr);
    }
    // A `reg*[]` cast maps each client-supplied catalog name to its OID,
    // so the parameter stays a `text[]` and the session host resolves the
    // names at evaluation time.
    if matches!(
      to,
      SqlType::RegclassArray
        | SqlType::RegtypeArray
        | SqlType::RegprocArray
        | SqlType::RegnamespaceArray
        | SqlType::RegroleArray
    ) && let Some(index) = self.param_of(value)
    {
      self.constrain_param(index, SqlType::TextArray);
      if let Some(ty) = self.plan.expr_ty_li.get_mut(value.index()) {
        ty.sql_type = SqlType::TextArray;
      }
      let nullable = self.ty_of(value).nullable;
      let expr = self.make_expr(
        ExprNode::Cast {
          arg: value,
          to,
          type_mod,
        },
        ExprTy {
          sql_type: to,
          nullable,
        },
      )?;
      self.set_cast_expr_meta(expr, spec);
      return Ok(expr);
    }
    // An explicit array cast on a bare parameter fixes that parameter's
    // type so later occurrences such as `UNNEST($1)` see the element type.
    // Scalar casts stay open, matching PostgreSQL's inference, where a
    // `$1::jsonb` occurrence does not force a `$1 != ''` comparison.
    if to.is_array()
      && let Some(index) = self.param_of(value)
    {
      self.constrain_param(index, to);
    }
    let expr = self.cast_expr_mod(value, to, type_mod, CastContext::Explicit)?;
    self.set_cast_expr_meta(expr, spec);
    Ok(expr)
  }

  /// Attaches complete type metadata produced by one explicit cast.
  fn set_cast_expr_meta(&mut self, expr: ExprId, spec: TypeSpec) {
    self.set_expr_type_meta(
      expr,
      ColumnTypeMeta {
        elem_type: spec.elem_type,
        enum_type_oid: spec.enum_type_oid,
      },
    );
  }

  fn canonicalize(&mut self, expr: ExprId, name: &str) -> Result<()> {
    self.plan.set_func_name(expr, name)
  }

  /// Wraps one boolean predicate in `NOT` when `negated` is set.
  fn negate_if(&mut self, negated: bool, expr: ExprId, nullable: bool) -> Result<ExprId> {
    if negated {
      self.make_expr(
        ExprNode::Not(expr),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )
    } else {
      Ok(expr)
    }
  }
}
