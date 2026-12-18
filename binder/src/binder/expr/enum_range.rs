//! Static folding of `enum_range(NULL::enum_type)`.

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_parser::{AstArena, Expr, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, Slot},
};

use super::Binder;
use crate::binder::name_text;

impl<C: CatalogView> Binder<'_, C> {
  /// Folds `enum_range(NULL::enum_type)` into the declared label array.
  ///
  /// The labels are catalog metadata available at bind time, so the call
  /// becomes a text array literal instead of a runtime function.
  pub(super) fn bind_enum_range(
    &mut self,
    arena: &AstArena<'_>,
    arg_li: NodeList,
  ) -> Result<ExprId> {
    let node_li = arena.list_slice(arg_li);
    let Some(&item_id) = node_li.first() else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("enum_range").into(),
          arg_li: String::new().into(),
        },
      )));
    };
    let Node::Expr(expr) = arena.node(item_id) else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("enum_range").into(),
          arg_li: String::new().into(),
        },
      )));
    };
    let Expr::Cast { type_name, .. } = expr else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("enum_range").into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    };
    let Node::Type(ty) = arena.node(*type_name) else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("enum_range").into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    };
    let part_li = name_text(arena, ty.name);
    let label_li = self.enum_label_li(&part_li).ok_or_else(|| {
      Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
        name: String::from("enum_range").into(),
        arg_li: self.arg_name_li(arena, arg_li).into(),
      }))
    })?;
    let start = self.plan.expr_arg_li.len();
    for label in label_li {
      let slot = self.make_slot(Slot::Literal(BoundValue::Text(label)))?;
      let expr = self.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )?;
      self.plan.expr_arg_li.push(expr);
    }
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ArrayMake,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::TextArray,
        nullable: false,
      },
    )
  }
}
