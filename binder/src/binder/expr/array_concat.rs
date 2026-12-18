//! Array concatenation operator binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ExprTy};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Binds `array || array`, `array || scalar` and `scalar || array`.
  pub(super) fn bind_array_concat(
    &mut self,
    left: ExprId,
    right: ExprId,
    left_ty: SqlType,
    right_ty: SqlType,
  ) -> Result<ExprId> {
    if left_ty.is_array() && right_ty.is_array() {
      return self.bind_array_binary("||", left, right, left_ty, right_ty);
    }
    if left_ty.is_array() {
      let elem_ty = left_ty
        .array_element()
        .ok_or(Error::Unsupported("array concatenation"))?;
      let right = self.cast_expr(right, elem_ty, CastContext::Implicit)?;
      return self.emit_array_concat_func(FuncId::ArrayAppend, left, right, left_ty);
    }
    let elem_ty = right_ty
      .array_element()
      .ok_or(Error::Unsupported("array concatenation"))?;
    let left = self.cast_expr(left, elem_ty, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let one = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayMake,
        arg_li,
      },
      ExprTy {
        sql_type: right_ty,
        nullable: false,
      },
    )?;
    self.emit_array_concat_func(FuncId::ArrayConcat, one, right, right_ty)
  }

  /// Emits one two-argument array function.
  fn emit_array_concat_func(
    &mut self,
    func: FuncId,
    left: ExprId,
    right: ExprId,
    result: SqlType,
  ) -> Result<ExprId> {
    let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }
}
