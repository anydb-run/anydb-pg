//! Reduction of completed bound expressions through pending frames.

use super::*;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn reduce_expr_frame<'s>(
    &mut self,
    arena: &'s AstArena<'_>,
    stack: &mut Vec<BindExprFrame<'s>>,
    mut val: ExprId,
  ) -> Result<BindStep> {
    loop {
      match stack.pop() {
        None => return Ok(BindStep::Value(val)),
        Some(frame) => match frame {
          BindExprFrame::Unary { op, expr } => {
            self.expr_depth -= 1;
            val = self.finish_unary(arena, op, expr, val)?;
          }
          BindExprFrame::BinaryRight { op, right } => {
            stack.push(BindExprFrame::FinishBinary { op, left: val });
            return Ok(BindStep::Next(right));
          }
          BindExprFrame::FinishBinary { op, left } => {
            self.expr_depth -= 1;
            let lower = op.to_ascii_lowercase();
            val = self.finish_binary(&lower, left, val)?;
          }
          BindExprFrame::FinishCollate => {
            self.expr_depth -= 1;
          }
          BindExprFrame::FinishIsNull { negated } => {
            self.expr_depth -= 1;
            let op = if negated {
              UnaryOp::IsNotNull
            } else {
              UnaryOp::IsNull
            };
            val = self.make_expr(
              ExprNode::Unary { op, arg: val },
              ExprTy {
                sql_type: SqlType::Bool,
                nullable: false,
              },
            )?;
          }
          BindExprFrame::FinishIsBool { value, negated } => {
            self.expr_depth -= 1;
            val = self.finish_is_bool(val, value, negated)?;
          }
          BindExprFrame::FinishIsDistinctOther { other, negated } => {
            stack.push(BindExprFrame::FinishIsDistinct { left: val, negated });
            return Ok(BindStep::Next(other));
          }
          BindExprFrame::FinishIsDistinct { left, negated } => {
            self.expr_depth -= 1;
            let (left, right, _) = self.unify_pair(left, val, CastContext::Implicit, None)?;
            val = self.make_expr(
              ExprNode::IsDistinct {
                left,
                right,
                negated,
              },
              ExprTy {
                sql_type: SqlType::Bool,
                nullable: false,
              },
            )?;
          }
          BindExprFrame::FinishCast { spec } => {
            self.expr_depth -= 1;
            val = self.finish_cast(val, spec)?;
          }
          BindExprFrame::FinishField { field } => {
            self.expr_depth -= 1;
            val = self.bind_record_field(val, field)?;
          }
          BindExprFrame::FinishLikePat {
            pattern,
            escape,
            negated,
            case_insensitive,
          } => {
            stack.push(BindExprFrame::FinishLikeEsc {
              left: val,
              escape,
              negated,
              case_insensitive,
            });
            return Ok(BindStep::Next(pattern));
          }
          BindExprFrame::FinishLikeEsc {
            left,
            escape,
            negated,
            case_insensitive,
          } => {
            if let Some(esc) = escape {
              stack.push(BindExprFrame::FinishLike {
                left,
                right: val,
                negated,
                case_insensitive,
              });
              return Ok(BindStep::Next(esc));
            }
            self.expr_depth -= 1;
            val = self.finish_like(left, val, None, negated, case_insensitive)?;
          }
          BindExprFrame::FinishLike {
            left,
            right,
            negated,
            case_insensitive,
          } => {
            self.expr_depth -= 1;
            val = self.finish_like(left, right, Some(val), negated, case_insensitive)?;
          }
          BindExprFrame::FinishSimilarPat { pattern, negated } => {
            stack.push(BindExprFrame::FinishSimilar { left: val, negated });
            return Ok(BindStep::Next(pattern));
          }
          BindExprFrame::FinishSimilar { left, negated } => {
            self.expr_depth -= 1;
            val = self.finish_similar(left, val, negated)?;
          }
          BindExprFrame::FinishBetweenLow { low, high, flag } => {
            stack.push(BindExprFrame::FinishBetweenHigh {
              value: val,
              high,
              flag,
            });
            return Ok(BindStep::Next(low));
          }
          BindExprFrame::FinishBetweenHigh { value, high, flag } => {
            stack.push(BindExprFrame::FinishBetween {
              value,
              low: val,
              flag,
            });
            return Ok(BindStep::Next(high));
          }
          BindExprFrame::FinishBetween { value, low, flag } => {
            self.expr_depth -= 1;
            val = self.finish_between(value, low, val, flag)?;
          }
          BindExprFrame::FinishAtTzZone { zone } => {
            if let Some(zone_expr) = zone {
              stack.push(BindExprFrame::FinishAtTz { raw_value: val });
              return Ok(BindStep::Next(zone_expr));
            }
            self.expr_depth -= 1;
            val = self.finish_at_time_zone(val, None)?;
          }
          BindExprFrame::FinishAtTz { raw_value } => {
            self.expr_depth -= 1;
            val = self.finish_at_time_zone(raw_value, Some(val))?;
          }
          BindExprFrame::FinishSubscriptLower {
            lower,
            upper,
            is_slice,
          } => {
            if is_slice {
              if let Some(lo) = lower {
                stack.push(BindExprFrame::FinishSubscriptUpper {
                  base: val,
                  upper,
                  is_slice: true,
                });
                return Ok(BindStep::Next(lo));
              }
              if let Some(hi) = upper {
                stack.push(BindExprFrame::FinishSubscript {
                  base: val,
                  lower: None,
                  is_slice: true,
                });
                return Ok(BindStep::Next(hi));
              }
              self.expr_depth -= 1;
              val = self.finish_subscript(val, None, None, true)?;
            } else {
              let lo = lower.ok_or(Error::Unsupported("empty subscript"))?;
              stack.push(BindExprFrame::FinishSubscript {
                base: val,
                lower: None,
                is_slice: false,
              });
              return Ok(BindStep::Next(lo));
            }
          }
          BindExprFrame::FinishSubscriptUpper {
            base,
            upper,
            is_slice,
          } => {
            if let Some(hi) = upper {
              stack.push(BindExprFrame::FinishSubscript {
                base,
                lower: Some(val),
                is_slice,
              });
              return Ok(BindStep::Next(hi));
            }
            self.expr_depth -= 1;
            val = self.finish_subscript(base, Some(val), None, is_slice)?;
          }
          BindExprFrame::FinishSubscript {
            base,
            lower,
            is_slice,
          } => {
            self.expr_depth -= 1;
            let (final_lower, final_upper) = if is_slice {
              (lower, Some(val))
            } else {
              (Some(val), None)
            };
            val = self.finish_subscript(base, final_lower, final_upper, is_slice)?;
          }
          BindExprFrame::FinishInSubquery(boxed) => {
            self.expr_depth -= 1;
            let (out, negated) = *boxed;
            val = self.finish_in_subquery(out, val, negated)?;
          }
          BindExprFrame::FinishQuantifiedArray { code, all, array } => {
            if let Expr::Subquery { query, .. } = arena.expr(array) {
              self.expr_depth -= 1;
              let arr_id = self.bind_array_subquery(arena, *query)?;
              val = self.finish_quantified(code, all, val, arr_id)?;
            } else {
              stack.push(BindExprFrame::FinishQuantified {
                code,
                all,
                left: val,
              });
              return Ok(BindStep::Next(array));
            }
          }
          BindExprFrame::FinishQuantified { code, all, left } => {
            self.expr_depth -= 1;
            val = self.finish_quantified(code, all, left, val)?;
          }
          BindExprFrame::FinishInListItems { item_li, negated } => {
            if item_li.is_empty() {
              self.expr_depth -= 1;
              val = self.finish_scalar_in_list(val, Vec::new(), negated)?;
            } else {
              let first = item_li[0];
              stack.push(BindExprFrame::FinishExprList(Box::new(ExprListState {
                bound_li: Vec::with_capacity(item_li.len()),
                expr_li: item_li,
                next_idx: 1,
                target: ExprListTarget::InList {
                  value: val,
                  negated,
                },
              })));
              return Ok(BindStep::Next(first));
            }
          }
          BindExprFrame::FinishCase(mut case_box) => match *case_box {
            CaseState::Operand { when_li, else_expr } => {
              let operand = Some(val);
              if !when_li.is_empty() {
                let cond_id = when_li[0].0;
                *case_box = CaseState::Cond {
                  operand,
                  arm_li: Vec::with_capacity(when_li.len()),
                  when_li,
                  idx: 0,
                  else_expr,
                };
                stack.push(BindExprFrame::FinishCase(case_box));
                return Ok(BindStep::Next(cond_id));
              } else if let Some(else_id) = else_expr {
                *case_box = CaseState::Else { arm_li: Vec::new() };
                stack.push(BindExprFrame::FinishCase(case_box));
                return Ok(BindStep::Next(else_id));
              } else {
                self.expr_depth -= 1;
                let default = self.make_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
                val = self.finish_case(Vec::new(), default)?;
              }
            }
            CaseState::Cond {
              operand,
              when_li,
              idx,
              arm_li,
              else_expr,
            } => {
              let cond = self.finish_case_cond(operand, val)?;
              let then_id = when_li[idx].1;
              *case_box = CaseState::Then {
                operand,
                when_li,
                idx,
                cond,
                arm_li,
                else_expr,
              };
              stack.push(BindExprFrame::FinishCase(case_box));
              return Ok(BindStep::Next(then_id));
            }
            CaseState::Then {
              operand,
              when_li,
              idx,
              cond,
              mut arm_li,
              else_expr,
            } => {
              arm_li.push((cond, val));
              let next_idx = idx + 1;
              if next_idx < when_li.len() {
                let cond_id = when_li[next_idx].0;
                *case_box = CaseState::Cond {
                  operand,
                  when_li,
                  idx: next_idx,
                  arm_li,
                  else_expr,
                };
                stack.push(BindExprFrame::FinishCase(case_box));
                return Ok(BindStep::Next(cond_id));
              } else if let Some(else_id) = else_expr {
                *case_box = CaseState::Else { arm_li };
                stack.push(BindExprFrame::FinishCase(case_box));
                return Ok(BindStep::Next(else_id));
              } else {
                self.expr_depth -= 1;
                let default = self.make_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
                val = self.finish_case(arm_li, default)?;
              }
            }
            CaseState::Else { arm_li } => {
              self.expr_depth -= 1;
              val = self.finish_case(arm_li, val)?;
            }
          },
          BindExprFrame::FinishExprList(mut list_box) => {
            list_box.bound_li.push(val);
            if let Some(&next_expr) = list_box.expr_li.get(list_box.next_idx) {
              list_box.next_idx += 1;
              stack.push(BindExprFrame::FinishExprList(list_box));
              return Ok(BindStep::Next(next_expr));
            }
            self.expr_depth -= 1;
            let bound_li = list_box.bound_li;
            val = match list_box.target {
              ExprListTarget::ArrayCtor => self.finish_array_ctor(bound_li)?,
              ExprListTarget::Row => self.finish_row(bound_li)?,
              ExprListTarget::Coalesce => self.finish_coalesce(bound_li)?,
              ExprListTarget::NullIf => self.finish_nullif(bound_li)?,
              ExprListTarget::InList { value, negated } => {
                self.finish_scalar_in_list(value, bound_li, negated)?
              }
              ExprListTarget::Builtin(call) => self.finish_builtin_func(arena, call, bound_li)?,
              ExprListTarget::Plugin(call) => self.finish_plugin_func(arena, call, bound_li)?,
            };
          }
        },
      }
    }
  }
}
