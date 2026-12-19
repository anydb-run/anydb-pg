//! Type coercion between bound expressions.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId, UnaryOp, can_cast};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_numeric_type,
  ir::{BoundValue, ExprTy, Slot},
};

use super::{Binder, is_oid_like, is_polymorphic};

impl<C: CatalogView> Binder<'_, C> {
  // --- type coercion ------------------------------------------------------

  /// Whether `expr` is a non-negative integer literal.
  ///
  /// Only a literal may widen into an `oid`; a general signed integer can be
  /// negative and must keep the pre-existing signed comparison instead of
  /// failing the unsigned cast at execution time.
  fn is_nonneg_integer_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Int1(value)) => *value >= 0,
      Some(ExprNode::Int2(value)) => *value >= 0,
      Some(ExprNode::Int4(value)) => *value >= 0,
      Some(ExprNode::Int8(value)) => *value >= 0,
      Some(ExprNode::Uint1(_) | ExprNode::Uint2(_) | ExprNode::Uint4(_) | ExprNode::Uint8(_)) => {
        true
      }
      _ => false,
    }
  }

  pub(super) fn is_float_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Float8(_)) => true,
      Some(ExprNode::Unary {
        op: UnaryOp::Neg,
        arg,
      }) => matches!(
        self.plan.expr_node_li.get(arg.index()),
        Some(ExprNode::Float8(_))
      ),
      _ => false,
    }
  }

  pub(crate) fn cast_expr(
    &mut self,
    expr: ExprId,
    to: SqlType,
    context: CastContext,
  ) -> Result<ExprId> {
    self.cast_expr_mod(expr, to, -1, context)
  }

  /// Stores blank-padded `character(n)` values without trailing spaces.
  ///
  /// The declared width is still enforced by the assignment cast; stripping
  /// the padding keeps stored values aligned with the unpadded answer files
  /// and avoids turning every comparison into a padded byte comparison.
  pub(crate) fn trim_stored_bpchar(&mut self, expr: ExprId, target: SqlType) -> Result<ExprId> {
    if target != SqlType::Bpchar {
      return Ok(expr);
    }
    let trimmed = anydb_plan::shared::emit_bpchar_text(self, expr)?;
    self.cast_expr(trimmed, SqlType::Bpchar, CastContext::Implicit)
  }

  /// Coerces `expr` to `to`, preserving a type modifier such as `bit(8)`.
  pub(crate) fn cast_expr_mod(
    &mut self,
    expr: ExprId,
    to: SqlType,
    type_mod: i32,
    context: CastContext,
  ) -> Result<ExprId> {
    let from = self.ty_of(expr);
    let expr = if from.sql_type == SqlType::Bpchar
      && matches!(
        to,
        SqlType::Text
          | SqlType::Varchar
          | SqlType::Char
          | SqlType::Name
          | SqlType::Cstring
          | SqlType::Clob
      )
    {
      let trimmed = anydb_plan::shared::emit_bpchar_text(self, expr)?;
      if to == SqlType::Text && type_mod < 0 {
        return Ok(trimmed);
      }
      trimmed
    } else {
      expr
    };
    let from = self.ty_of(expr);
    if from.sql_type == to && type_mod < 0 {
      return Ok(expr);
    }
    if from.sql_type == SqlType::Unknown {
      let param = self.param_of(expr);
      if let Some(index) = param {
        self.constrain_param(index, to);
        if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
          ty.sql_type = to;
        }
        return Ok(expr);
      }
      // Resolving an untyped string literal to `text` needs no runtime work,
      // so retag it in place instead of wrapping a redundant cast.
      if to == SqlType::Text && self.is_text_literal(expr) {
        if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
          ty.sql_type = to;
        }
        return Ok(expr);
      }
      return self.make_expr(
        ExprNode::Cast {
          arg: expr,
          to,
          type_mod,
        },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    let from_poly_array = matches!(
      from.sql_type,
      SqlType::AnyArray | SqlType::AnyCompatibleArray
    );
    // A concrete array keeps its element type when it feeds a polymorphic array
    // parameter, while a polymorphic array adopts the concrete array type.
    if from.sql_type.is_array() && matches!(to, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
      return Ok(expr);
    }
    if from_poly_array && to.is_array() {
      if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
        ty.sql_type = to;
      }
      return Ok(expr);
    }
    // A polymorphic slot carries a value whose concrete type is resolved from
    // the surrounding expression, so coercion only retags it.
    if is_polymorphic(from.sql_type) || is_polymorphic(to) {
      if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
        ty.sql_type = to;
      }
      return Ok(expr);
    }
    // A stored bit string decodes to text, so the declared source type is the
    // only place that still knows it is base-2 rather than decimal.
    if matches!(from.sql_type, SqlType::Bit | SqlType::VarBit) && to.is_integer() {
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(expr);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::BitToInt8,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: from.nullable,
        },
      )?;
      return self.cast_expr(node, to, context);
    }
    if can_cast(from.sql_type, to, context)
      || (from.sql_type == SqlType::Float8 && to == SqlType::Float4 && self.is_float_literal(expr))
    {
      return self.make_expr(
        ExprNode::Cast {
          arg: expr,
          to,
          type_mod,
        },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    Err(Error::TypeMismatch(Box::new(
      anydb_plan::TypeMismatchError {
        from: from.sql_type.name(),
        to: to.name(),
      },
    )))
  }

  /// Interprets an exact-width bit string as a base-2 integer for operators
  /// that only provide integer overloads, such as `<<`, `>>`, `&`, `|` and `#`.
  pub(crate) fn int_operand(&mut self, expr: ExprId) -> Result<ExprId> {
    if matches!(self.ty_of(expr).sql_type, SqlType::Bit | SqlType::VarBit) {
      return self.cast_expr(expr, SqlType::Int8, CastContext::Explicit);
    }
    Ok(expr)
  }

  pub(crate) fn param_of(&self, expr: ExprId) -> Option<u32> {
    let node = self.plan.expr_node_li.get(expr.index())?;
    let ExprNode::Param(slot) = node else {
      return None;
    };
    match self.plan.slot_li.get(*slot as usize)? {
      Slot::Param(index) => Some(*index),
      _ => None,
    }
  }

  pub(crate) fn coerce_bool(&mut self, expr: ExprId) -> Result<ExprId> {
    self.cast_expr(expr, SqlType::Bool, CastContext::Implicit)
  }

  pub(crate) fn unify_pair(
    &mut self,
    left: ExprId,
    right: ExprId,
    context: CastContext,
    fallback: Option<SqlType>,
  ) -> Result<(ExprId, ExprId, SqlType)> {
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    if left_ty.sql_type == right_ty.sql_type {
      let result = if left_ty.sql_type == SqlType::Unknown {
        fallback.unwrap_or(SqlType::Unknown)
      } else {
        left_ty.sql_type
      };
      if result != SqlType::Unknown {
        let left = self.cast_expr(left, result, context)?;
        let right = self.cast_expr(right, result, context)?;
        return Ok((left, right, result));
      }
      return Ok((left, right, result));
    }
    if left_ty.sql_type == SqlType::Unknown {
      let left = self.cast_expr(left, right_ty.sql_type, context)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if right_ty.sql_type == SqlType::Unknown {
      let right = self.cast_expr(right, left_ty.sql_type, context)?;
      return Ok((left, right, left_ty.sql_type));
    }
    // A system column such as `xmax` is a 32-bit transaction identifier, so an
    // integer literal compares against it directly (`RETURNING (xmax != 0)`).
    if matches!(left_ty.sql_type, SqlType::Xid | SqlType::Cid) && right_ty.sql_type.is_integer() {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Assignment)?;
      return Ok((left, right, left_ty.sql_type));
    }
    if matches!(right_ty.sql_type, SqlType::Xid | SqlType::Cid) && left_ty.sql_type.is_integer() {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Assignment)?;
      return Ok((left, right, right_ty.sql_type));
    }
    // An object identifier is unsigned, so an integer literal adopts its type
    // instead of narrowing the oid into a signed 32-bit integer.
    if is_oid_like(left_ty.sql_type) && self.is_nonneg_integer_literal(right) {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Assignment)?;
      return Ok((left, right, left_ty.sql_type));
    }
    if is_oid_like(right_ty.sql_type) && self.is_nonneg_integer_literal(left) {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Assignment)?;
      return Ok((left, right, right_ty.sql_type));
    }
    // Polymorphic arrays resolve to the concrete array side, so a sliced array
    // and its source array share one element type.
    let left_poly_array = matches!(
      left_ty.sql_type,
      SqlType::AnyArray | SqlType::AnyCompatibleArray
    );
    let right_poly_array = matches!(
      right_ty.sql_type,
      SqlType::AnyArray | SqlType::AnyCompatibleArray
    );
    if (left_poly_array && (right_ty.sql_type.is_array() || right_poly_array))
      || (right_poly_array && left_ty.sql_type.is_array())
    {
      let result = if left_poly_array && right_poly_array {
        SqlType::AnyArray
      } else if left_poly_array {
        right_ty.sql_type
      } else {
        left_ty.sql_type
      };
      if let Some(ty) = self.plan.expr_ty_li.get_mut(left.index()) {
        ty.sql_type = result;
      }
      if let Some(ty) = self.plan.expr_ty_li.get_mut(right.index()) {
        ty.sql_type = result;
      }
      return Ok((left, right, result));
    }
    // Polymorphic slots adopt the concrete side's type, mirroring how
    // PostgreSQL resolves `anyelement` operands to the other input.
    let left_poly = is_polymorphic(left_ty.sql_type);
    let right_poly = is_polymorphic(right_ty.sql_type);
    if left_poly || right_poly {
      let result = if left_poly && right_poly {
        SqlType::Text
      } else if left_poly {
        right_ty.sql_type
      } else {
        left_ty.sql_type
      };
      if let Some(ty) = self.plan.expr_ty_li.get_mut(left.index()) {
        ty.sql_type = result;
      }
      if let Some(ty) = self.plan.expr_ty_li.get_mut(right.index()) {
        ty.sql_type = result;
      }
      return Ok((left, right, result));
    }
    if can_cast(left_ty.sql_type, right_ty.sql_type, CastContext::Implicit) {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if can_cast(right_ty.sql_type, left_ty.sql_type, CastContext::Implicit) {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    if left_ty.sql_type.is_numeric() && right_ty.sql_type.is_numeric() {
      let common = common_numeric_type(left_ty.sql_type, right_ty.sql_type);
      let left = self.cast_expr(left, common, CastContext::Assignment)?;
      let right = self.cast_expr(right, common, CastContext::Assignment)?;
      return Ok((left, right, common));
    }
    if self.is_text_literal(left)
      && can_cast(SqlType::Text, right_ty.sql_type, CastContext::Explicit)
    {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if self.is_text_literal(right)
      && can_cast(SqlType::Text, left_ty.sql_type, CastContext::Explicit)
    {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    Err(Error::TypeMismatch(Box::new(
      anydb_plan::TypeMismatchError {
        from: left_ty.sql_type.name(),
        to: right_ty.sql_type.name(),
      },
    )))
  }

  pub(super) fn is_text_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Text(_)) => true,
      Some(ExprNode::Param(slot)) => {
        matches!(
          self.plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(BoundValue::Text(_)))
        )
      }
      _ => false,
    }
  }
}
