//! Iterative expression binding driver and forward dispatch.

use anydb_plan::shared::emit_exists_subquery;

use super::*;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_expr_iter(&mut self, arena: &AstArena<'_>, id: ExprAstId) -> Result<ExprId> {
    let mut stack: Vec<BindExprFrame<'_>> = Vec::new();
    let mut cur = id;

    'outer: loop {
      if self.expr_depth >= MAX_EXPR_DEPTH {
        return Err(Error::StackDepthExceeded);
      }
      let val = match self.bind_expr_head(arena, cur, &mut stack)? {
        BindStep::Value(val) => val,
        BindStep::Next(next) => {
          cur = next;
          continue 'outer;
        }
      };
      match self.reduce_expr_frame(arena, &mut stack, val)? {
        BindStep::Value(done) => return Ok(done),
        BindStep::Next(next) => {
          cur = next;
          continue 'outer;
        }
      }
    }
  }

  fn bind_expr_head<'s>(
    &mut self,
    arena: &'s AstArena<'_>,
    cur: ExprAstId,
    stack: &mut Vec<BindExprFrame<'s>>,
  ) -> Result<BindStep> {
    let val = match arena.expr(cur) {
      Expr::ColumnRef { field_li, .. } => self.bind_column_ref(arena, *field_li)?,
      Expr::Literal { lit, .. } => self.bind_literal(lit)?,
      Expr::Param { id, .. } => {
        let slot = self.positional_param(*id)?;
        let ty = self
          .param_type_of_slot(slot)
          .map_or(ExprTy::UNKNOWN, |sql_type| ExprTy {
            sql_type,
            nullable: true,
          });
        self.make_expr(ExprNode::Param(slot), ty)?
      }
      Expr::NamedParam { name, .. } => {
        let slot = self.named_param(name.as_str())?;
        let ty = self
          .param_type_of_slot(slot)
          .map_or(ExprTy::UNKNOWN, |sql_type| ExprTy {
            sql_type,
            nullable: true,
          });
        self.make_expr(ExprNode::Param(slot), ty)?
      }
      Expr::Unary { op, expr, .. } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::Unary { op, expr: *expr });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Binary {
        op, left, right, ..
      } => {
        let lower = op.to_ascii_lowercase();
        if let Some(res) = self.try_bind_row_binary(arena, &lower, *left, *right)? {
          res
        } else {
          self.expr_depth += 1;
          stack.push(BindExprFrame::BinaryRight {
            op: op.as_str(),
            right: *right,
          });
          return Ok(BindStep::Next(*left));
        }
      }
      Expr::IsNull { expr, negated, .. } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishIsNull { negated: *negated });
        return Ok(BindStep::Next(*expr));
      }
      Expr::IsBool {
        expr,
        value,
        negated,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishIsBool {
          value: *value,
          negated: *negated,
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::IsDistinct {
        expr,
        other,
        negated,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishIsDistinctOther {
          other: *other,
          negated: *negated,
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Between {
        expr,
        low,
        high,
        negated,
        symmetric,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishBetweenLow {
          low: *low,
          high: *high,
          flag: BetweenFlag {
            negated: *negated,
            symmetric: *symmetric,
          },
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::InList {
        expr,
        value_li,
        negated,
        ..
      } => {
        if matches!(arena.expr(*expr), Expr::Row { .. }) {
          self.bind_row_in_list(arena, *expr, *value_li, *negated)?
        } else {
          let item_li = Self::in_list_items(arena, *value_li);
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishInListItems {
            item_li,
            negated: *negated,
          });
          return Ok(BindStep::Next(*expr));
        }
      }
      Expr::Like {
        expr,
        pattern,
        negated,
        case_insensitive,
        escape,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishLikePat {
          pattern: *pattern,
          escape: *escape,
          negated: *negated,
          case_insensitive: *case_insensitive,
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Cast {
        expr, type_name, ..
      } => {
        let spec = self.type_name_of(arena, *type_name)?;
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishCast { spec });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Func {
        name,
        arg_li,
        distinct,
        order_li,
        filter,
        over,
        ..
      } => {
        match self.prepare_func_call(
          arena,
          *name,
          *arg_li,
          CallMod {
            distinct: *distinct,
            order_li: *order_li,
            filter: *filter,
            over: *over,
          },
        )? {
          PreparedFuncCall::Done(expr_id) => expr_id,
          PreparedFuncCall::Cast { expr, to } => {
            let arg = self.bind_expr(arena, expr)?;
            self.cast_expr(arg, to, CastContext::Explicit)?
          }
          PreparedFuncCall::Coalesce(expr_li) => {
            if expr_li.is_empty() {
              self.finish_coalesce(Vec::new())?
            } else {
              let first = expr_li[0];
              self.expr_depth += 1;
              stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
                bound_li: Vec::with_capacity(expr_li.len()),
                expr_li,
                next_idx: 1,
                target: ExprListTarget::Coalesce,
              })));
              return Ok(BindStep::Next(first));
            }
          }
          PreparedFuncCall::NullIf(expr_li) => {
            if expr_li.is_empty() {
              self.finish_nullif(Vec::new())?
            } else {
              let first = expr_li[0];
              self.expr_depth += 1;
              stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
                bound_li: Vec::with_capacity(expr_li.len()),
                expr_li,
                next_idx: 1,
                target: ExprListTarget::NullIf,
              })));
              return Ok(BindStep::Next(first));
            }
          }
          PreparedFuncCall::Builtin { call, expr_arg_li } => {
            if expr_arg_li.is_empty() {
              self.finish_builtin_func(arena, call, Vec::new())?
            } else {
              let first = expr_arg_li[0];
              self.expr_depth += 1;
              stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
                bound_li: Vec::with_capacity(expr_arg_li.len()),
                expr_li: expr_arg_li,
                next_idx: 1,
                target: ExprListTarget::Builtin(call),
              })));
              return Ok(BindStep::Next(first));
            }
          }
          PreparedFuncCall::Plugin { call, expr_arg_li } => {
            if expr_arg_li.is_empty() {
              self.finish_plugin_func(arena, call, Vec::new())?
            } else {
              let first = expr_arg_li[0];
              self.expr_depth += 1;
              stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
                bound_li: Vec::with_capacity(expr_arg_li.len()),
                expr_li: expr_arg_li,
                next_idx: 1,
                target: ExprListTarget::Plugin(call),
              })));
              return Ok(BindStep::Next(first));
            }
          }
        }
      }
      Expr::Case {
        operand,
        when_li,
        else_expr,
        ..
      } => {
        let pair_li = Self::case_when_pairs(arena, *when_li);
        if let Some(op_id) = *operand {
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishCase(Box::new(CaseState::Operand {
            when_li: pair_li,
            else_expr: *else_expr,
          })));
          return Ok(BindStep::Next(op_id));
        } else if !pair_li.is_empty() {
          let cond_id = pair_li[0].0;
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishCase(Box::new(CaseState::Cond {
            operand: None,
            arm_li: Vec::with_capacity(pair_li.len()),
            when_li: pair_li,
            idx: 0,
            else_expr: *else_expr,
          })));
          return Ok(BindStep::Next(cond_id));
        } else if let Some(else_id) = *else_expr {
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishCase(Box::new(CaseState::Else {
            arm_li: Vec::new(),
          })));
          return Ok(BindStep::Next(else_id));
        } else {
          let default = self.make_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
          self.finish_case(Vec::new(), default)?
        }
      }
      Expr::Subquery { query, .. } => self.bind_scalar_subquery(arena, *query)?,
      Expr::Quantified {
        expr,
        op,
        all,
        array,
        ..
      } => {
        if let Some(res) = self.try_bind_row_quantified(arena, *expr, op.as_str(), *all, *array)? {
          res
        } else {
          let code = Self::quantified_code(op.as_str())?;
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishQuantifiedArray {
            code,
            all: *all,
            array: *array,
          });
          return Ok(BindStep::Next(*expr));
        }
      }
      Expr::Exists { query, negated, .. } => {
        let out = self.bind_query_stmt(arena, *query)?;
        emit_exists_subquery(self, out.plan, *negated)?
      }
      Expr::InSubquery {
        expr,
        query,
        negated,
        ..
      } => {
        let out = self.prepare_in_subquery(arena, *query)?;
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishInSubquery(Box::new((out, *negated))));
        return Ok(BindStep::Next(*expr));
      }
      Expr::Collate { expr, .. } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishCollate);
        return Ok(BindStep::Next(*expr));
      }
      Expr::Default { .. } => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        },
      )?,
      Expr::Subscript {
        expr,
        lower,
        upper,
        is_slice,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishSubscriptLower {
          lower: *lower,
          upper: *upper,
          is_slice: *is_slice,
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::AtTimeZone { expr, zone, .. } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishAtTzZone { zone: *zone });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Similar {
        expr,
        pattern,
        negated,
        ..
      } => {
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishSimilarPat {
          pattern: *pattern,
          negated: *negated,
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::IsPredicate { .. } => return Err(Error::Unsupported("IS predicate")),
      Expr::Field {
        expr, field, star, ..
      } => {
        if *star {
          return Err(Error::Unsupported("star in a scalar expression"));
        }
        self.expr_depth += 1;
        stack.push(BindExprFrame::FinishField {
          field: field.as_str(),
        });
        return Ok(BindStep::Next(*expr));
      }
      Expr::Array {
        element_li, query, ..
      } => match query {
        Some(query) => self.bind_array_subquery(arena, *query)?,
        None => {
          let elem_li = Self::array_elem_expr_li(arena, *element_li);
          if elem_li.is_empty() {
            self.finish_array_ctor(Vec::new())?
          } else {
            let first = elem_li[0];
            self.expr_depth += 1;
            stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
              bound_li: Vec::with_capacity(elem_li.len()),
              expr_li: elem_li,
              next_idx: 1,
              target: ExprListTarget::ArrayCtor,
            })));
            return Ok(BindStep::Next(first));
          }
        }
      },
      Expr::Row { element_li, .. } => {
        let elem_li = Self::row_elem_expr_li(arena, *element_li)?;
        if elem_li.is_empty() {
          self.finish_row(Vec::new())?
        } else {
          let first = elem_li[0];
          self.expr_depth += 1;
          stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
            bound_li: Vec::with_capacity(elem_li.len()),
            expr_li: elem_li,
            next_idx: 1,
            target: ExprListTarget::Row,
          })));
          return Ok(BindStep::Next(first));
        }
      }
    };
    Ok(BindStep::Value(val))
  }
}
