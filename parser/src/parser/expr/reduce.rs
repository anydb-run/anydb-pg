//! Expression frame reduction for the iterative Pratt parser.

use super::*;

impl<'a> Parser<'a> {
  /// Pops one pending expression frame and applies the completed `expr` to it.
  pub(super) fn step_reduce_frame(
    &mut self,
    state: &mut ExprState<'a>,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    let Some(frame) = state.frame_li.pop() else {
      return Ok(LoopStep::Done(expr));
    };
    self.dec_depth();
    match frame {
      ExprParseFrame::Unary { start, op, min_bp } => {
        let id = self.arena.push_expr(Expr::Unary {
          op,
          expr,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::CollationFor { min_bp } => {
        self.expect_tag(Tag::RParen)?;
        Ok(LoopStep::After(expr, min_bp))
      }
      ExprParseFrame::Row {
        start,
        buf_start,
        min_bp,
      } => {
        state.node_buf.push(expr.node());
        if self.eat_tag(Tag::Comma)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::Row {
              start,
              buf_start,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(0));
        }
        self.expect_tag(Tag::RParen)?;
        let element_li = self
          .arena
          .push_list(state.node_buf.drain(buf_start as usize..));
        let id = self.arena.push_expr(Expr::Row {
          element_li,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::ArrayBracket {
        start,
        buf_start,
        min_bp,
      } => {
        state.node_buf.push(expr.node());
        if self.eat_tag(Tag::Comma)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::ArrayBracket {
              start,
              buf_start,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(0));
        }
        self.expect_tag(Tag::RBracket)?;
        let element_li = self
          .arena
          .push_list(state.node_buf.drain(buf_start as usize..));
        let id = self.arena.push_expr(Expr::Array {
          element_li,
          query: None,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::Paren(ctx) => self.advance_paren(state, ctx, expr),
      ExprParseFrame::Case { ctx, step } => self.advance_case(state, ctx, step, expr),
      ExprParseFrame::CastExpr { start, min_bp } => self.finish_cast(start, min_bp, expr),
      ExprParseFrame::QuantifiedPrefix {
        start,
        name,
        min_bp,
      } => self.finish_quantified(start, name, min_bp, expr),
      ExprParseFrame::NamedParamCast {
        start,
        type_name,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::Cast {
          expr,
          type_name,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::FuncArg {
        ctx,
        in_colon,
        has_named,
      } => self.advance_func_arg(state, ctx, in_colon, has_named, expr),
      ExprParseFrame::FuncFilter {
        start,
        name,
        arg_li,
        distinct,
        variadic,
        order_li,
        min_bp,
      } => self.advance_func_filter(
        FuncCallCtx {
          start,
          name,
          buf_start: 0,
          distinct,
          variadic,
          make_interval: false,
          min_bp,
        },
        arg_li,
        order_li,
        expr,
      ),
      ExprParseFrame::SpecialFuncArg { ctx, step } => {
        self.advance_special_func(state, ctx, step, expr)
      }
      ExprParseFrame::SubscriptLower { start, lhs, min_bp } => {
        let is_slice = self.eat_tag(Tag::Colon)?;
        if is_slice && self.tag() != Tag::RBracket {
          self.push_expr_frame(
            state,
            ExprParseFrame::SubscriptUpper {
              start,
              lhs,
              lower: Some(expr),
              is_slice,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(0));
        }
        self.expect_tag(Tag::RBracket)?;
        let id = self.arena.push_expr(Expr::Subscript {
          expr: lhs,
          lower: Some(expr),
          upper: None,
          is_slice,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::SubscriptUpper {
        start,
        lhs,
        lower,
        is_slice,
        min_bp,
      } => {
        self.expect_tag(Tag::RBracket)?;
        let id = self.arena.push_expr(Expr::Subscript {
          expr: lhs,
          lower,
          upper: Some(expr),
          is_slice,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::AtTimeZone { start, lhs, min_bp } => {
        let id = self.arena.push_expr(Expr::AtTimeZone {
          expr: lhs,
          zone: Some(expr),
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::IsDistinct {
        start,
        lhs,
        negated,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::IsDistinct {
          expr: lhs,
          other: expr,
          negated,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::BetweenLow {
        start,
        lhs,
        negated,
        symmetric,
        min_bp,
      } => {
        self.expect_kw(word::AND)?;
        self.push_expr_frame(
          state,
          ExprParseFrame::BetweenHigh {
            start,
            lhs,
            low: expr,
            negated,
            symmetric,
            min_bp,
          },
        )?;
        Ok(LoopStep::Begin(BP_BETWEEN))
      }
      ExprParseFrame::BetweenHigh {
        start,
        lhs,
        low,
        negated,
        symmetric,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::Between {
          expr: lhs,
          low,
          high: expr,
          negated,
          symmetric,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::InList {
        start,
        lhs,
        negated,
        buf_start,
        min_bp,
      } => {
        state.node_buf.push(expr.node());
        if self.eat_tag(Tag::Comma)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::InList {
              start,
              lhs,
              negated,
              buf_start,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(0));
        }
        self.expect_tag(Tag::RParen)?;
        let value_li = self
          .arena
          .push_list(state.node_buf.drain(buf_start as usize..));
        let id = self.arena.push_expr(Expr::InList {
          expr: lhs,
          value_li,
          negated,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::LikePattern {
        start,
        lhs,
        negated,
        case_insensitive,
        min_bp,
      } => {
        if let Some((all, array)) = self.quantified_pattern(expr) {
          let op = match (negated, case_insensitive) {
            (true, true) => "!~~*",
            (true, false) => "!~~",
            (false, true) => "~~*",
            (false, false) => "~~",
          };
          let id = self.arena.push_expr(Expr::Quantified {
            expr: lhs,
            op: LocalHipStr::borrowed(op),
            all,
            negated,
            array,
            span: self.span_from(start),
          });
          return Ok(LoopStep::After(id, min_bp));
        }
        if self.eat_kw(word::ESCAPE)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::LikeEscape {
              start,
              lhs,
              pattern: expr,
              negated,
              case_insensitive,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(BP_ESCAPE));
        }
        let id = self.arena.push_expr(Expr::Like {
          expr: lhs,
          pattern: expr,
          negated,
          case_insensitive,
          escape: None,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::LikeEscape {
        start,
        lhs,
        pattern,
        negated,
        case_insensitive,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::Like {
          expr: lhs,
          pattern,
          negated,
          case_insensitive,
          escape: Some(expr),
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::SimilarPattern {
        start,
        lhs,
        negated,
        min_bp,
      } => {
        if self.eat_kw(word::ESCAPE)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::SimilarEscape {
              start,
              lhs,
              pattern: expr,
              negated,
              min_bp,
            },
          )?;
          return Ok(LoopStep::Begin(BP_ESCAPE));
        }
        let id = self.arena.push_expr(Expr::Similar {
          expr: lhs,
          pattern: expr,
          negated,
          escape: None,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::SimilarEscape {
        start,
        lhs,
        pattern,
        negated,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::Similar {
          expr: lhs,
          pattern,
          negated,
          escape: Some(expr),
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::QuantifiedInfix {
        start,
        lhs,
        op,
        all,
        min_bp,
      } => {
        self.expect_tag(Tag::RParen)?;
        let id = self.arena.push_expr(Expr::Quantified {
          expr: lhs,
          op: LocalHipStr::borrowed(op),
          all,
          negated: false,
          array: expr,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      ExprParseFrame::Binary {
        start,
        lhs,
        op,
        min_bp,
      } => {
        let id = self.arena.push_expr(Expr::Binary {
          op: LocalHipStr::borrowed(op),
          left: lhs,
          right: expr,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
    }
  }
}
