//! Postfix and infix expression continuations.

use super::*;

impl<'a> Parser<'a> {
  /// Parses postfix operators: `::`, `[`, `.`, `COLLATE` and `AT TIME ZONE`.
  pub(super) fn step_postfix(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    min_bp: u8,
  ) -> Result<Option<LoopStep>> {
    let start = self.arena.expr(lhs).span().start();
    match self.tag() {
      Tag::Typecast if BP_CAST >= min_bp => {
        self.bump()?;
        let type_name = self.parse_type_name()?;
        let id = self.arena.push_expr(Expr::Cast {
          expr: lhs,
          type_name,
          span: self.span_from(start),
        });
        Ok(Some(LoopStep::After(id, min_bp)))
      }
      Tag::LBracket if BP_SUBSCRIPT >= min_bp => {
        self.bump()?;
        if matches!(self.tag(), Tag::Colon | Tag::RBracket) {
          let is_slice = self.eat_tag(Tag::Colon)?;
          if is_slice && self.tag() != Tag::RBracket {
            self.push_expr_frame(
              state,
              ExprParseFrame::SubscriptUpper {
                start,
                lhs,
                lower: None,
                is_slice,
                min_bp,
              },
            )?;
            return Ok(Some(LoopStep::Begin(0)));
          }
          if !is_slice {
            return Err(self.unexpected());
          }
          self.expect_tag(Tag::RBracket)?;
          let id = self.arena.push_expr(Expr::Subscript {
            expr: lhs,
            lower: None,
            upper: None,
            is_slice,
            span: self.span_from(start),
          });
          return Ok(Some(LoopStep::After(id, min_bp)));
        }
        self.push_expr_frame(state, ExprParseFrame::SubscriptLower { start, lhs, min_bp })?;
        Ok(Some(LoopStep::Begin(0)))
      }
      Tag::Dot if BP_FIELD >= min_bp => {
        self.bump()?;
        let (field, star) = if self.eat_tag(Tag::Star)? {
          (LocalHipStr::borrowed(""), true)
        } else {
          (self.parse_ident()?.name, false)
        };
        let id = self.arena.push_expr(Expr::Field {
          expr: lhs,
          field,
          star,
          span: self.span_from(start),
        });
        Ok(Some(LoopStep::After(id, min_bp)))
      }
      Tag::Keyword if self.is_kw(word::COLLATE) && BP_COLLATE >= min_bp => {
        self.bump()?;
        let collation = self.parse_name()?;
        let id = self.arena.push_expr(Expr::Collate {
          expr: lhs,
          collation,
          span: self.span_from(start),
        });
        Ok(Some(LoopStep::After(id, min_bp)))
      }
      Tag::Keyword if self.is_kw(word::AT) && BP_AT >= min_bp => {
        self.bump()?;
        if self.eat_kw(word::TIME)? {
          self.expect_kw(word::ZONE)?;
          self.push_expr_frame(state, ExprParseFrame::AtTimeZone { start, lhs, min_bp })?;
          Ok(Some(LoopStep::Begin(BP_AT + 1)))
        } else if self.eat_kw(word::LOCAL)? {
          let id = self.arena.push_expr(Expr::AtTimeZone {
            expr: lhs,
            zone: None,
            span: self.span_from(start),
          });
          Ok(Some(LoopStep::After(id, min_bp)))
        } else {
          Err(self.unexpected())
        }
      }
      _ => Ok(None),
    }
  }

  /// Parses infix operators and the keyword predicates.
  pub(super) fn step_infix(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    min_bp: u8,
  ) -> Result<Option<LoopStep>> {
    let start = self.arena.expr(lhs).span().start();
    if self.tag() == Tag::Keyword {
      if self.is_kw(word::OR) {
        if BP_OR < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword_frame(state, lhs, (word::OR, BP_OR + 1), start, min_bp)
          .map(Some);
      }
      if self.is_kw(word::AND) {
        if BP_AND < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword_frame(state, lhs, (word::AND, BP_AND + 1), start, min_bp)
          .map(Some);
      }
      if self.is_kw(word::OVERLAPS) {
        if BP_COMPARE < min_bp {
          return Ok(None);
        }
        return self
          .push_binary_keyword_frame(state, lhs, (word::OVERLAPS, BP_COMPARE + 1), start, min_bp)
          .map(Some);
      }
      if self.is_kw(word::IS) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        return self.step_is(state, lhs, start, min_bp).map(Some);
      }
      if self.is_kw(word::ISNULL) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        self.bump()?;
        let id = self.arena.push_expr(Expr::IsNull {
          expr: lhs,
          negated: false,
          span: self.span_from(start),
        });
        return Ok(Some(LoopStep::After(id, min_bp)));
      }
      if self.is_kw(word::NOTNULL) {
        if BP_IS < min_bp {
          return Ok(None);
        }
        self.bump()?;
        let id = self.arena.push_expr(Expr::IsNull {
          expr: lhs,
          negated: true,
          span: self.span_from(start),
        });
        return Ok(Some(LoopStep::After(id, min_bp)));
      }
      if self.is_kw(word::NOT) {
        let negatable = self.peek_is_kw(word::BETWEEN)?
          || self.peek_is_kw(word::IN)?
          || self.peek_is_kw(word::LIKE)?
          || self.peek_is_kw(word::ILIKE)?
          || self.peek_is_kw(word::SIMILAR)?;
        if !negatable || BP_BETWEEN < min_bp {
          return Ok(None);
        }
        self.bump()?;
        return self
          .step_negatable(state, lhs, start, true, min_bp)
          .map(Some);
      }
      if self.is_kw(word::BETWEEN)
        || self.is_kw(word::IN)
        || self.is_kw(word::LIKE)
        || self.is_kw(word::ILIKE)
        || self.is_kw(word::SIMILAR)
      {
        if BP_BETWEEN < min_bp {
          return Ok(None);
        }
        return self
          .step_negatable(state, lhs, start, false, min_bp)
          .map(Some);
      }
      if self.is_kw(word::OPERATOR) {
        return self.step_operator_infix(state, lhs, start, min_bp);
      }
    }

    let Some((bp, text)) = self.binary_operator() else {
      return Ok(None);
    };
    if bp < min_bp {
      return Ok(None);
    }
    self.bump()?;
    // `expr op ANY|SOME|ALL (array)` is a quantified comparison, not a call
    // to a function named `any`; the quantifier only legalises this operand.
    if self.is_quantifier() && self.peek_is(Tag::LParen)? {
      let all = self.is_kw(word::ALL);
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      if self.starts_query() {
        let query = self.parse_select_stmt_id()?;
        let arg_start = self.cur.span.start();
        let array = self.arena.push_expr(Expr::Subquery {
          query,
          span: self.span_from(arg_start),
        });
        self.expect_tag(Tag::RParen)?;
        let id = self.arena.push_expr(Expr::Quantified {
          expr: lhs,
          op: LocalHipStr::borrowed(text),
          all,
          negated: false,
          array,
          span: self.span_from(start),
        });
        return Ok(Some(LoopStep::After(id, min_bp)));
      }
      self.push_expr_frame(
        state,
        ExprParseFrame::QuantifiedInfix {
          start,
          lhs,
          op: text,
          all,
          min_bp,
        },
      )?;
      return Ok(Some(LoopStep::Begin(0)));
    }
    self.push_expr_frame(
      state,
      ExprParseFrame::Binary {
        start,
        lhs,
        op: text,
        min_bp,
      },
    )?;
    Ok(Some(LoopStep::Begin(bp + 1)))
  }

  /// Parses `BETWEEN`, `IN`, `LIKE`, `ILIKE` or `SIMILAR TO`.
  #[inline(never)]
  fn step_negatable(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    start: u32,
    negated: bool,
    min_bp: u8,
  ) -> Result<LoopStep> {
    if self.eat_kw(word::BETWEEN)? {
      let symmetric = self.eat_kw(word::SYMMETRIC)?;
      if !symmetric {
        self.eat_kw(word::ASYMMETRIC)?;
      }
      self.push_expr_frame(
        state,
        ExprParseFrame::BetweenLow {
          start,
          lhs,
          negated,
          symmetric,
          min_bp,
        },
      )?;
      return Ok(LoopStep::Begin(BP_BETWEEN));
    }
    if self.eat_kw(word::IN)? {
      self.expect_tag(Tag::LParen)?;
      if self.starts_query() {
        let query = self.parse_select_stmt_id()?;
        self.expect_tag(Tag::RParen)?;
        let id = self.arena.push_expr(Expr::InSubquery {
          expr: lhs,
          query,
          negated,
          span: self.span_from(start),
        });
        return Ok(LoopStep::After(id, min_bp));
      }
      let buf_start = state.node_buf.len() as u32;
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
    let case_insensitive = self.eat_kw(word::ILIKE)?;
    if !case_insensitive && !self.eat_kw(word::LIKE)? {
      self.expect_kw(word::SIMILAR)?;
      self.expect_kw(word::TO)?;
      self.push_expr_frame(
        state,
        ExprParseFrame::SimilarPattern {
          start,
          lhs,
          negated,
          min_bp,
        },
      )?;
      return Ok(LoopStep::Begin(BP_BETWEEN));
    }
    self.push_expr_frame(
      state,
      ExprParseFrame::LikePattern {
        start,
        lhs,
        negated,
        case_insensitive,
        min_bp,
      },
    )?;
    Ok(LoopStep::Begin(BP_BETWEEN))
  }
}
