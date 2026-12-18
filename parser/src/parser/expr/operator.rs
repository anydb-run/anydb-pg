//! Operator resolution, predicates and keyword infix helpers.

use super::*;

impl<'a> Parser<'a> {
  /// Recognizes `LIKE ANY (...)` / `ILIKE ALL (...)` pattern operands.
  ///
  /// The generic call parse produces `any(...)`; it is retyped into a
  /// quantified comparison so the binder applies set semantics.
  pub(super) fn quantified_pattern(&self, pattern: ExprAstId) -> Option<(bool, ExprAstId)> {
    let Expr::Func { name, arg_li, .. } = self.arena.expr(pattern) else {
      return None;
    };
    let last = self.arena.list_slice(*name).last().copied()?;
    let Node::Ident(ident) = self.arena.node(last) else {
      return None;
    };
    let all = ident.name.eq_ignore_ascii_case("all");
    if !all && !ident.name.eq_ignore_ascii_case("any") && !ident.name.eq_ignore_ascii_case("some") {
      return None;
    }
    let [arg] = self.arena.list_slice(*arg_li) else {
      return None;
    };
    matches!(self.arena.node(*arg), Node::Expr(_)).then(|| (all, ExprAstId(arg.0)))
  }

  /// Parses `IS [NOT] NULL|TRUE|FALSE|UNKNOWN|DISTINCT FROM`.
  #[inline(never)]
  pub(super) fn step_is(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.bump()?;
    let negated = self.eat_kw(word::NOT)?;
    if self.eat_kw(word::NULL)? {
      let id = self.arena.push_expr(Expr::IsNull {
        expr: lhs,
        negated,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_kw(word::TRUE)? {
      let id = self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: Some(true),
        negated,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_kw(word::FALSE)? {
      let id = self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: Some(false),
        negated,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_kw(word::UNKNOWN)? {
      let id = self.arena.push_expr(Expr::IsBool {
        expr: lhs,
        value: None,
        negated,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_kw(word::JSON)? {
      while self.is_kw(word::VALUE)
        || self.is_kw(word::ARRAY)
        || self.is_kw(word::OBJECT)
        || self.is_kw(word::SCALAR)
        || self.is_kw(word::WITH)
        || self.is_kw(word::WITHOUT)
        || self.is_kw(word::UNIQUE)
        || self.is_kw(word::KEYS)
      {
        self.bump()?;
      }
      let id = self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::JSON),
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if let Some(kind) = self.current_word()
      && matches!(kind.as_str(), "nfc" | "nfd" | "nfkc" | "nfkd")
      && self.peek_is_kw(word::NORMALIZED)?
    {
      self.bump()?;
      self.bump()?;
      let id = self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_word(word::DOCUMENT)? || self.eat_word(word::NORMALIZED)? {
      let id = self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::DOCUMENT),
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_word(word::OF)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      let id = self.arena.push_expr(Expr::IsPredicate {
        expr: lhs,
        negated,
        kind: LocalHipStr::borrowed(word::OF),
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if self.eat_kw(word::DISTINCT)? {
      self.expect_kw(word::FROM)?;
      self.push_expr_frame(
        state,
        ExprParseFrame::IsDistinct {
          start,
          lhs,
          negated,
          min_bp,
        },
      )?;
      return Ok(LoopStep::Begin(BP_IS + 1));
    }
    Err(self.unexpected())
  }

  /// Returns the infix binding power and spelling of the current operator.
  pub(super) fn binary_operator(&self) -> Option<(u8, &'a str)> {
    Some(match &self.cur.kind {
      TokenKind::Eq => (BP_COMPARE, "="),
      TokenKind::Lt => (BP_COMPARE, "<"),
      TokenKind::Gt => (BP_COMPARE, ">"),
      TokenKind::LessEquals => (BP_COMPARE, "<="),
      TokenKind::GreaterEquals => (BP_COMPARE, ">="),
      TokenKind::NotEquals => (BP_COMPARE, "<>"),
      TokenKind::Plus => (BP_ADD, "+"),
      TokenKind::Minus => (BP_ADD, "-"),
      TokenKind::Star => (BP_MUL, "*"),
      TokenKind::Slash => (BP_MUL, "/"),
      TokenKind::Percent => (BP_MUL, "%"),
      TokenKind::Caret => (BP_POW, "^"),
      TokenKind::Operator(text) => {
        let bp = match *text {
          "+" | "-" => BP_ADD,
          "*" | "/" | "%" => BP_MUL,
          "^" => BP_POW,
          _ => BP_OP,
        };
        (bp, text)
      }
      _ => return None,
    })
  }

  /// Returns the current operator text when the token is a user operator.
  pub(super) fn operator_text(&self) -> Option<&'a str> {
    match &self.cur.kind {
      TokenKind::Operator(text) => Some(text),
      _ => None,
    }
  }

  /// Parses `OPERATOR(schema.op)` as an infix operator.
  #[inline(never)]
  pub(super) fn step_operator_infix(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    start: u32,
    min_bp: u8,
  ) -> Result<Option<LoopStep>> {
    if BP_OP < min_bp {
      return Ok(None);
    }
    let text = self.parse_operator_construct()?;
    self.push_expr_frame(
      state,
      ExprParseFrame::Binary {
        start,
        lhs,
        op: text,
        min_bp,
      },
    )?;
    Ok(Some(LoopStep::Begin(BP_OP + 1)))
  }

  /// Parses `OPERATOR(schema.op)` and returns the operator spelling.
  ///
  /// The schema is consumed but not retained: the binder resolves the operator
  /// by spelling against the visible catalog, matching PostgreSQL's own
  /// resolution when the qualifier names `pg_catalog`.
  pub(super) fn parse_operator_construct(&mut self) -> Result<&'a str> {
    self.bump()?;
    self.expect_tag(Tag::LParen)?;
    self.parse_ident()?;
    self.expect_tag(Tag::Dot)?;
    let Some((_, text)) = self.binary_operator() else {
      return Err(self.unexpected());
    };
    self.bump()?;
    self.expect_tag(Tag::RParen)?;
    Ok(text)
  }

  /// Consumes `AND`/`OR`/`OVERLAPS` and pushes a binary operator frame.
  pub(super) fn push_binary_keyword_frame(
    &mut self,
    state: &mut ExprState<'a>,
    lhs: ExprAstId,
    op_bp: (&'static str, u8),
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    let (text, rhs_bp) = op_bp;
    self.bump()?;
    self.push_expr_frame(
      state,
      ExprParseFrame::Binary {
        start,
        lhs,
        op: text,
        min_bp,
      },
    )?;
    Ok(LoopStep::Begin(rhs_bp))
  }
}
