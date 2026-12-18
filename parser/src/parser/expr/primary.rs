//! Prefix expression forms: CASE, CAST, EXISTS, ARRAY, ROW and parentheses.

use smallvec::SmallVec;

use super::{super::Parser, CaseCtx, CaseStep, ExprParseFrame, ExprState, LoopStep, ParenCtx};
use crate::{
  Expr, ExprAstId, Node, NodeId, NodeList, WhenClause,
  error::{ErrorKind, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Starts parsing `CASE [...] WHEN ... THEN ... END`.
  #[inline(never)]
  pub(super) fn start_case(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_kw(word::CASE)?;
    let buf_start = state.node_buf.len() as u32;
    let ctx = CaseCtx {
      start,
      operand: None,
      buf_start,
      min_bp,
    };
    if self.is_kw(word::WHEN) {
      let when_start = self.cur.span.start();
      self.bump()?;
      self.push_expr_frame(
        state,
        ExprParseFrame::Case {
          ctx,
          step: CaseStep::When { when_start },
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    self.push_expr_frame(
      state,
      ExprParseFrame::Case {
        ctx,
        step: CaseStep::Operand,
      },
    )?;
    Ok(LoopStep::Begin(0))
  }

  /// Advances a `CASE` state machine frame after receiving one sub-expression.
  pub(super) fn advance_case(
    &mut self,
    state: &mut ExprState<'a>,
    mut ctx: CaseCtx,
    step: CaseStep,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    match step {
      CaseStep::Operand => {
        ctx.operand = Some(expr);
      }
      CaseStep::When { when_start } => {
        self.expect_kw(word::THEN)?;
        self.push_expr_frame(
          state,
          ExprParseFrame::Case {
            ctx,
            step: CaseStep::Then {
              when_start,
              when: expr,
            },
          },
        )?;
        return Ok(LoopStep::Begin(0));
      }
      CaseStep::Then { when_start, when } => {
        let span = self.span_from(when_start);
        state.node_buf.push(self.arena.push(Node::When(WhenClause {
          when,
          then: expr,
          span,
        })));
      }
      CaseStep::Else => {
        self.expect_kw(word::END)?;
        let when_li = self
          .arena
          .push_list(state.node_buf.drain(ctx.buf_start as usize..));
        let id = self.arena.push_expr(Expr::Case {
          operand: ctx.operand,
          when_li,
          else_expr: Some(expr),
          span: self.span_from(ctx.start),
        });
        return Ok(LoopStep::After(id, ctx.min_bp));
      }
    }
    if self.is_kw(word::WHEN) {
      let when_start = self.cur.span.start();
      self.bump()?;
      self.push_expr_frame(
        state,
        ExprParseFrame::Case {
          ctx,
          step: CaseStep::When { when_start },
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    if self.eat_kw(word::ELSE)? {
      self.push_expr_frame(
        state,
        ExprParseFrame::Case {
          ctx,
          step: CaseStep::Else,
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    self.expect_kw(word::END)?;
    let when_li = self
      .arena
      .push_list(state.node_buf.drain(ctx.buf_start as usize..));
    let id = self.arena.push_expr(Expr::Case {
      operand: ctx.operand,
      when_li,
      else_expr: None,
      span: self.span_from(ctx.start),
    });
    Ok(LoopStep::After(id, ctx.min_bp))
  }

  /// Starts parsing `CAST(expr AS type)`.
  #[inline(never)]
  pub(super) fn start_cast(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_kw(word::CAST)?;
    self.expect_tag(Tag::LParen)?;
    self.push_expr_frame(state, ExprParseFrame::CastExpr { start, min_bp })?;
    Ok(LoopStep::Begin(0))
  }

  /// Completes `CAST(expr AS type)` after parsing `expr`.
  #[inline(never)]
  pub(super) fn finish_cast(
    &mut self,
    start: u32,
    min_bp: u8,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    self.expect_kw(word::AS)?;
    let type_name = self.parse_type_name()?;
    self.expect_tag(Tag::RParen)?;
    let id = self.arena.push_expr(Expr::Cast {
      expr,
      type_name,
      span: self.span_from(start),
    });
    Ok(LoopStep::After(id, min_bp))
  }

  /// Parses `EXISTS (subquery)`.
  #[inline(never)]
  pub(super) fn parse_exists(&mut self, start: u32) -> Result<ExprAstId> {
    self.expect_kw(word::EXISTS)?;
    self.expect_tag(Tag::LParen)?;
    let query = self.parse_select_stmt_id()?;
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_expr(Expr::Exists {
      query,
      negated: false,
      span: self.span_from(start),
    }))
  }

  /// Starts parsing a bracket array constructor such as `[[1, 2], [3, 4]]`.
  #[inline(never)]
  pub(super) fn start_array_literal(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_tag(Tag::LBracket)?;
    if self.eat_tag(Tag::RBracket)? {
      let id = self.arena.push_expr(Expr::Array {
        element_li: NodeList::EMPTY,
        query: None,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    let buf_start = state.node_buf.len() as u32;
    self.push_expr_frame(
      state,
      ExprParseFrame::ArrayBracket {
        start,
        buf_start,
        min_bp,
      },
    )?;
    Ok(LoopStep::Begin(0))
  }

  /// Whether the current keyword is a value-like keyword usable as an
  /// expression without parentheses.
  pub(super) fn is_value_keyword(&self) -> bool {
    matches!(
      self.current_keyword_text(),
      Some(
        "current_date"
          | "current_time"
          | "current_timestamp"
          | "localtime"
          | "localtimestamp"
          | "current_role"
          | "current_user"
          | "session_user"
          | "system_user"
          | "user"
          | "current_catalog"
          | "current_schema"
      )
    )
  }

  /// Current keyword spelling when the current token is a keyword.
  fn current_keyword_text(&self) -> Option<&'static str> {
    match self.cur.kind {
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    }
  }

  /// Whether the parsed name can introduce a `type(modifier) 'literal'` form.
  pub(super) fn is_type_literal_name(&self, part_li: &[NodeId]) -> bool {
    let Some(&id) = part_li.first() else {
      return false;
    };
    let Node::Ident(ident) = self.arena.node(id) else {
      return false;
    };
    let name = ident.as_str();
    matches!(
      name,
      "interval"
        | "time"
        | "timestamp"
        | "timetz"
        | "timestamptz"
        | "bit"
        | "varbit"
        | "char"
        | "character"
        | "varchar"
        | "numeric"
        | "decimal"
        | "float"
        | "real"
        | "double"
    ) || super::super::resolve_type(name).is_some()
  }

  /// Whether the current token continues a multi-word type name.
  pub(super) fn is_type_continuation(&self) -> bool {
    match &self.cur.kind {
      TokenKind::Keyword { text, .. } => matches!(
        *text,
        "with" | "without" | "time" | "zone" | "precision" | "varying" | "national" | "character"
      ),
      TokenKind::Ident {
        name,
        quoted: false,
      } => matches!(
        name.as_str(),
        "with" | "without" | "time" | "zone" | "precision" | "varying" | "national" | "character"
      ),
      _ => false,
    }
  }

  /// Token-level lookahead: whether `name(...)` is followed by a string
  /// literal, i.e. whether it is a typed literal rather than a function call.
  ///
  /// This skips the speculative AST parse that would otherwise reparse every
  /// nested argument and degrade to exponential time.
  pub(super) fn type_literal_follows_string(&mut self) -> Result<bool> {
    let save = self.snapshot();
    let mut depth = 0i32;
    let follows = loop {
      match self.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => {
          depth -= 1;
          if depth == 0 {
            self.bump()?;
            while self.is_type_continuation() {
              self.bump()?;
            }
            break self.tag() == Tag::String;
          }
        }
        Tag::Eof | Tag::Semicolon => break false,
        _ => {}
      }
      self.bump()?;
    };
    self.restore(save)?;
    Ok(follows)
  }

  /// Attempts to parse `( typmod )` followed by a string literal as a typed literal.
  pub(super) fn try_type_literal(
    &mut self,
    part_li: SmallVec<[NodeId; 4]>,
    start: u32,
  ) -> Result<Option<NodeId>> {
    self.expect_tag(Tag::LParen)?;
    let mut typmod_li: SmallVec<[NodeId; 2]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        typmod_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let mut part_li = part_li;
    while self.is_type_continuation() {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    if self.tag() != Tag::String {
      return Ok(None);
    }
    let name = self.arena.push_list(part_li);
    let typmod_li = self.arena.push_list(typmod_li);
    Ok(Some(self.push_type(
      name,
      typmod_li,
      0,
      self.span_from(start),
    )))
  }

  /// Consumes interval field qualifiers after a typed literal.
  ///
  /// Returns the first unit so `INTERVAL '5' DAY` can keep its meaning when the
  /// literal is later parsed.
  pub(super) fn skip_interval_unit_li(&mut self) -> Result<Option<&'static str>> {
    let mut first = None;
    loop {
      let text = match &self.cur.kind {
        TokenKind::Keyword { text, .. } => *text,
        TokenKind::Ident {
          name,
          quoted: false,
        } => name.as_str(),
        _ => return Ok(first),
      };
      let unit = match text {
        "year" | "years" => Some("years"),
        "month" | "months" => Some("months"),
        "day" | "days" => Some("days"),
        "hour" | "hours" => Some("hours"),
        "minute" | "minutes" => Some("minutes"),
        "second" | "seconds" => Some("seconds"),
        "to" => None,
        _ => return Ok(first),
      };
      if first.is_none() {
        first = unit;
      }
      self.bump()?;
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
    }
  }

  /// Whether the current keyword is `ANY`, `ALL` or `SOME`.
  pub(super) fn is_quantifier(&self) -> bool {
    self.is_kw(word::ANY) || self.is_kw(word::ALL) || self.is_kw(word::SOME)
  }

  /// Starts parsing `ANY (expr)`, `ALL (array)` and `SOME (subquery)`.
  #[inline(never)]
  pub(super) fn start_quantified(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    let name_text = match self.cur.kind {
      TokenKind::Keyword { text, .. } => text,
      _ => return Err(self.unexpected()),
    };
    let name = self.push_word_ident(name_text);
    self.bump()?;
    self.expect_tag(Tag::LParen)?;
    if self.starts_query() {
      let arg_start = self.cur.span.start();
      let query = self.parse_select_stmt_id()?;
      let arg = self.arena.push_expr(Expr::Subquery {
        query,
        span: self.span_from(arg_start),
      });
      return self.finish_quantified(start, name, min_bp, arg);
    }
    self.push_expr_frame(
      state,
      ExprParseFrame::QuantifiedPrefix {
        start,
        name,
        min_bp,
      },
    )?;
    Ok(LoopStep::Begin(0))
  }

  /// Completes `ANY|ALL|SOME (arg)` after parsing `arg`.
  pub(super) fn finish_quantified(
    &mut self,
    start: u32,
    name: NodeId,
    min_bp: u8,
    arg: ExprAstId,
  ) -> Result<LoopStep> {
    self.expect_tag(Tag::RParen)?;
    let name_li = self.arena.push_list([name]);
    let arg_li = self.arena.push_list([arg.node()]);
    let id = self.arena.push_expr(Expr::Func {
      name: name_li,
      arg_li,
      distinct: false,
      variadic: false,
      order_li: NodeList::EMPTY,
      filter: None,
      over: None,
      span: self.span_from(start),
    });
    Ok(LoopStep::After(id, min_bp))
  }

  /// Starts parsing `ARRAY[...]` and `ARRAY(subquery)`.
  #[inline(never)]
  pub(super) fn start_array(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_kw(word::ARRAY)?;
    if self.eat_tag(Tag::LBracket)? {
      if self.eat_tag(Tag::RBracket)? {
        let id = self.arena.push_expr(Expr::Array {
          element_li: NodeList::EMPTY,
          query: None,
          span: self.span_from(start),
        });
        return Ok(LoopStep::After(id, min_bp));
      }
      let buf_start = state.node_buf.len() as u32;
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
    self.expect_tag(Tag::LParen)?;
    let query = self.parse_select_stmt_id()?;
    self.expect_tag(Tag::RParen)?;
    let id = self.arena.push_expr(Expr::Array {
      element_li: NodeList::EMPTY,
      query: Some(query),
      span: self.span_from(start),
    });
    Ok(LoopStep::After(id, min_bp))
  }

  /// Starts parsing `ROW(...)`.
  #[inline(never)]
  pub(super) fn start_row(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_kw(word::ROW)?;
    self.expect_tag(Tag::LParen)?;
    if self.eat_tag(Tag::RParen)? {
      let id = self.arena.push_expr(Expr::Row {
        element_li: NodeList::EMPTY,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    let buf_start = state.node_buf.len() as u32;
    self.push_expr_frame(
      state,
      ExprParseFrame::Row {
        start,
        buf_start,
        min_bp,
      },
    )?;
    Ok(LoopStep::Begin(0))
  }

  /// Checks whether consecutive `(` tokens precede a query starter, caching
  /// consecutive non-query `(` runs so deeply nested `((((...))))` stays O(N).
  fn parens_start_query_cached(&mut self, state: &mut ExprState<'a>) -> Result<bool> {
    let cur_pos = self.cur.span.start();
    if cur_pos >= state.paren_false_start && cur_pos < state.paren_false_end {
      return Ok(false);
    }
    let save = self.snapshot();
    while self.tag() == Tag::LParen {
      self.bump()?;
    }
    let end_pos = self.cur.span.start();
    let starts = self.starts_query();
    self.restore(save)?;
    if !starts {
      state.paren_false_start = cur_pos;
      state.paren_false_end = end_pos;
    }
    Ok(starts)
  }

  /// Speculatively parses a parenthesized set-expression subquery `((...))`.
  #[inline(never)]
  fn try_paren_subquery(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
  ) -> Result<Option<ExprAstId>> {
    if !self.parens_start_query_cached(state)? {
      return Ok(None);
    }
    let save = self.snapshot();
    let attempt = self.parse_select_stmt_id().and_then(|query| {
      self.expect_tag(Tag::RParen)?;
      Ok(query)
    });
    match attempt {
      Ok(query) => Ok(Some(self.arena.push_expr(Expr::Subquery {
        query,
        span: self.span_from(start),
      }))),
      Err(error) if matches!(error.kind, ErrorKind::Limit) => Err(error),
      Err(_) => {
        self.restore(save)?;
        Ok(None)
      }
    }
  }

  /// Starts parsing a parenthesized expression, row constructor or subquery.
  #[inline(never)]
  pub(super) fn start_parenthesized(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.bump()?;
    if self.tag() == Tag::LParen
      && let Some(id) = self.try_paren_subquery(state, start)?
    {
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.starts_query() {
      let query = self.parse_select_stmt_id()?;
      self.expect_tag(Tag::RParen)?;
      let id = self.arena.push_expr(Expr::Subquery {
        query,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    let buf_start = state.node_buf.len() as u32;
    self.push_expr_frame(
      state,
      ExprParseFrame::Paren(ParenCtx {
        start,
        buf_start,
        is_row: false,
        min_bp,
      }),
    )?;
    Ok(LoopStep::Begin(0))
  }

  /// Advances `(first)` or `(first, ...)` after receiving one element.
  pub(super) fn advance_paren(
    &mut self,
    state: &mut ExprState<'a>,
    ctx: ParenCtx,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    if !ctx.is_row {
      if !self.eat_tag(Tag::Comma)? {
        self.expect_tag(Tag::RParen)?;
        // Keep the parentheses in the span so callers that rebuild the source
        // text (check constraints, index expressions) see a balanced fragment.
        let span = self.span_from(ctx.start);
        self.arena.set_expr_span(expr, span);
        return Ok(LoopStep::After(expr, ctx.min_bp));
      }
      state.node_buf.push(expr.node());
      self.push_expr_frame(
        state,
        ExprParseFrame::Paren(ParenCtx {
          is_row: true,
          ..ctx
        }),
      )?;
      return Ok(LoopStep::Begin(0));
    }
    state.node_buf.push(expr.node());
    if self.eat_tag(Tag::Comma)? {
      self.push_expr_frame(state, ExprParseFrame::Paren(ctx))?;
      return Ok(LoopStep::Begin(0));
    }
    self.expect_tag(Tag::RParen)?;
    let element_li = self
      .arena
      .push_list(state.node_buf.drain(ctx.buf_start as usize..));
    let id = self.arena.push_expr(Expr::Row {
      element_li,
      span: self.span_from(ctx.start),
    });
    Ok(LoopStep::After(id, ctx.min_bp))
  }
}
