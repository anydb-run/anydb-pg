//! Pratt expression parser aligned with PostgreSQL 19 precedence.

use hipstr::LocalHipStr;

use super::{
  BP_ADD, BP_AND, BP_AT, BP_BETWEEN, BP_CAST, BP_COLLATE, BP_COMPARE, BP_ESCAPE, BP_FIELD, BP_IS,
  BP_MUL, BP_NOT, BP_OP, BP_OR, BP_POW, BP_SUBSCRIPT, BP_UNARY, Parser,
};
use crate::{
  Expr, ExprAstId, Ident, Node, NodeId, NodeList, UnaryOp,
  error::{Error, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

mod call;
mod infix;
mod operator;
mod primary;
mod reduce;

use self::call::SpecialFunc;

/// Hard cap on the explicit expression work stack to prevent unbounded heap
/// growth when callers raise `ParseOpt::max_depth` near `u16::MAX`.
const MAX_EXPR_FRAMES: usize = 4096;

/// Heap-allocated working state for iterative Pratt expression parsing.
struct ExprState<'a> {
  frame_li: Vec<ExprParseFrame<'a>>,
  node_buf: Vec<NodeId>,
  ident_buf: Vec<Ident<'a>>,
  named_slot_li: Vec<(u32, Ident<'a>)>,
  paren_false_start: u32,
  paren_false_end: u32,
}

impl<'a> ExprState<'a> {
  #[inline]
  const fn new() -> Self {
    Self {
      frame_li: Vec::new(),
      node_buf: Vec::new(),
      ident_buf: Vec::new(),
      named_slot_li: Vec::new(),
      paren_false_start: 0,
      paren_false_end: 0,
    }
  }
}

/// Next step of the iterative expression state machine.
enum LoopStep {
  /// Parse a prefix expression (and subsequent operators >= `min_bp`).
  Begin(u8),
  /// Continue parsing postfix/infix operators on `lhs` at `min_bp`.
  After(ExprAstId, u8),
  /// Finished parsing the outer expression.
  Done(ExprAstId),
}

/// Sub-state for an active `CASE` expression frame.
enum CaseStep {
  Operand,
  When { when_start: u32 },
  Then { when_start: u32, when: ExprAstId },
  Else,
}

/// Shared metadata for an active `CASE` frame.
#[derive(Clone, Copy)]
struct CaseCtx {
  start: u32,
  operand: Option<ExprAstId>,
  buf_start: u32,
  min_bp: u8,
}

/// Shared metadata for an active normal function-call frame.
#[derive(Clone, Copy)]
struct FuncCallCtx {
  start: u32,
  name: NodeList,
  buf_start: u32,
  distinct: bool,
  variadic: bool,
  make_interval: bool,
  min_bp: u8,
}

/// Shared metadata for an active special-syntax function-call frame.
#[derive(Clone, Copy)]
struct SpecialCallCtx {
  start: u32,
  name: NodeList,
  kind: SpecialFunc,
  buf_start: u32,
  min_bp: u8,
}

/// Shared metadata for a parenthesized expression or row constructor frame.
#[derive(Clone, Copy)]
pub(super) struct ParenCtx {
  pub start: u32,
  pub buf_start: u32,
  pub is_row: bool,
  pub min_bp: u8,
}

/// Sub-state for keyword-separated special functions (`EXTRACT`, `SUBSTRING`, etc.).
enum SpecialStep {
  Finish,
  SubstringFirst,
  SubstringSimilarPattern,
  SubstringFrom,
  SubstringComma,
  PositionNeedle,
  OverlaySource,
  OverlayPlacing,
  OverlayFrom,
  TrimFirst,
  TrimSource { chars: Option<NodeId> },
}

/// Explicit heap work-stack frame for Pratt expression parsing.
enum ExprParseFrame<'a> {
  Unary {
    start: u32,
    op: UnaryOp<'a>,
    min_bp: u8,
  },
  CollationFor {
    min_bp: u8,
  },
  Row {
    start: u32,
    buf_start: u32,
    min_bp: u8,
  },
  ArrayBracket {
    start: u32,
    buf_start: u32,
    min_bp: u8,
  },
  Paren(ParenCtx),
  Case {
    ctx: CaseCtx,
    step: CaseStep,
  },
  CastExpr {
    start: u32,
    min_bp: u8,
  },
  QuantifiedPrefix {
    start: u32,
    name: NodeId,
    min_bp: u8,
  },
  NamedParamCast {
    start: u32,
    type_name: NodeId,
    min_bp: u8,
  },
  FuncArg {
    ctx: FuncCallCtx,
    in_colon: bool,
    has_named: bool,
  },
  FuncFilter {
    start: u32,
    name: NodeList,
    arg_li: NodeList,
    distinct: bool,
    variadic: bool,
    order_li: NodeList,
    min_bp: u8,
  },
  SpecialFuncArg {
    ctx: SpecialCallCtx,
    step: SpecialStep,
  },
  SubscriptLower {
    start: u32,
    lhs: ExprAstId,
    min_bp: u8,
  },
  SubscriptUpper {
    start: u32,
    lhs: ExprAstId,
    lower: Option<ExprAstId>,
    is_slice: bool,
    min_bp: u8,
  },
  AtTimeZone {
    start: u32,
    lhs: ExprAstId,
    min_bp: u8,
  },
  IsDistinct {
    start: u32,
    lhs: ExprAstId,
    negated: bool,
    min_bp: u8,
  },
  BetweenLow {
    start: u32,
    lhs: ExprAstId,
    negated: bool,
    symmetric: bool,
    min_bp: u8,
  },
  BetweenHigh {
    start: u32,
    lhs: ExprAstId,
    low: ExprAstId,
    negated: bool,
    symmetric: bool,
    min_bp: u8,
  },
  InList {
    start: u32,
    lhs: ExprAstId,
    negated: bool,
    buf_start: u32,
    min_bp: u8,
  },
  LikePattern {
    start: u32,
    lhs: ExprAstId,
    negated: bool,
    case_insensitive: bool,
    min_bp: u8,
  },
  LikeEscape {
    start: u32,
    lhs: ExprAstId,
    pattern: ExprAstId,
    negated: bool,
    case_insensitive: bool,
    min_bp: u8,
  },
  SimilarPattern {
    start: u32,
    lhs: ExprAstId,
    negated: bool,
    min_bp: u8,
  },
  SimilarEscape {
    start: u32,
    lhs: ExprAstId,
    pattern: ExprAstId,
    negated: bool,
    min_bp: u8,
  },
  QuantifiedInfix {
    start: u32,
    lhs: ExprAstId,
    op: &'a str,
    all: bool,
    min_bp: u8,
  },
  Binary {
    start: u32,
    lhs: ExprAstId,
    op: &'a str,
    min_bp: u8,
  },
}

impl<'a> Parser<'a> {
  /// Parses a full expression.
  pub(crate) fn parse_expr(&mut self) -> Result<ExprAstId> {
    self.parse_expr_bp(0)
  }

  /// Parses an expression binding operators at least as tight as `min_bp`
  /// using an explicit heap work stack so expression depth takes O(1) OS stack.
  pub(crate) fn parse_expr_bp(&mut self, min_bp: u8) -> Result<ExprAstId> {
    self.check_stack()?;
    let entry_depth = self.depth;
    let res = self.parse_expr_bp_loop(min_bp);
    self.depth = entry_depth;
    res
  }

  /// Iterative Pratt driver over `ExprState`.
  fn parse_expr_bp_loop(&mut self, min_bp: u8) -> Result<ExprAstId> {
    self.inc_depth()?;
    let mut state = ExprState::new();
    let mut step = LoopStep::Begin(min_bp);
    loop {
      step = match step {
        LoopStep::Begin(bp) => self.step_begin_expr(&mut state, bp)?,
        LoopStep::After(lhs, bp) => self.step_after_expr(&mut state, lhs, bp)?,
        LoopStep::Done(expr) => return Ok(expr),
      };
    }
  }

  /// Pushes a nested expression frame while enforcing `max_depth` and the heap cap.
  fn push_expr_frame(
    &mut self,
    state: &mut ExprState<'a>,
    frame: ExprParseFrame<'a>,
  ) -> Result<()> {
    if state.frame_li.len() >= MAX_EXPR_FRAMES {
      return Err(Error::depth(self.src, self.cur.span.start() as usize));
    }
    self.inc_depth()?;
    state.frame_li.push(frame);
    Ok(())
  }

  /// Parses one prefix form, returning either a completed `lhs` or pushing a frame.
  #[inline(never)]
  fn step_begin_expr(&mut self, state: &mut ExprState<'a>, min_bp: u8) -> Result<LoopStep> {
    if self.tag() == Tag::LParen {
      return self.start_parenthesized(state, self.cur.span.start(), min_bp);
    }
    self.step_begin_expr_other(state, min_bp)
  }

  /// Parses non-parenthesized prefix forms out of line so `(SELECT ...)` keeps
  /// a tiny stack frame.
  #[inline(never)]
  fn step_begin_expr_other(&mut self, state: &mut ExprState<'a>, min_bp: u8) -> Result<LoopStep> {
    let start = self.cur.span.start();
    let span = self.cur.span;
    if self.is_kw(word::ROW) && self.peek_is(Tag::LParen)? {
      return self.start_row(state, start, min_bp);
    }
    if self.is_kw(word::CURRENT) && self.peek_is_kw(word::OF)? {
      self.bump()?;
      self.bump()?;
      let field_li = self.parse_name()?;
      let id = self.arena.push_expr(Expr::ColumnRef {
        field_li,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    match self.tag() {
      Tag::Plus => {
        self.bump()?;
        self.push_expr_frame(
          state,
          ExprParseFrame::Unary {
            start,
            op: UnaryOp::Plus,
            min_bp,
          },
        )?;
        Ok(LoopStep::Begin(BP_UNARY))
      }
      Tag::Minus => {
        self.bump()?;
        self.push_expr_frame(
          state,
          ExprParseFrame::Unary {
            start,
            op: UnaryOp::Minus,
            min_bp,
          },
        )?;
        Ok(LoopStep::Begin(BP_UNARY))
      }
      Tag::Operator => {
        let op = match self.operator_text() {
          Some("~") => UnaryOp::BitNot,
          Some(text) => UnaryOp::Other(LocalHipStr::borrowed(text)),
          None => return Err(self.unexpected()),
        };
        self.bump()?;
        // User prefix operators bind at PostgreSQL's `Op` precedence, below
        // `+ - * / ^`, so `~1 + 2` is `(~1) + 2`.
        self.push_expr_frame(state, ExprParseFrame::Unary { start, op, min_bp })?;
        Ok(LoopStep::Begin(BP_OP))
      }
      Tag::Keyword if self.is_kw(word::DEFAULT) => {
        self.bump()?;
        Ok(LoopStep::After(
          self.arena.push_expr(Expr::Default { span }),
          min_bp,
        ))
      }
      Tag::Keyword if self.is_kw(word::COLLATION) && self.peek_is_kw(word::FOR)? => {
        self.bump()?;
        self.bump()?;
        self.expect_tag(Tag::LParen)?;
        self.push_expr_frame(state, ExprParseFrame::CollationFor { min_bp })?;
        Ok(LoopStep::Begin(0))
      }
      Tag::Keyword if self.is_value_keyword() => {
        let ident = self.parse_ident_any()?;
        let id = self.arena.push_ident(ident);
        if self.tag() == Tag::LParen {
          let name = self.arena.push_list([id]);
          return self.start_func_call(state, name, start, min_bp);
        }
        let field_li = self.arena.push_list([id]);
        let id = self.arena.push_expr(Expr::ColumnRef {
          field_li,
          span: self.span_from(start),
        });
        Ok(LoopStep::After(id, min_bp))
      }
      Tag::Keyword if self.is_kw(word::NOT) => {
        self.bump()?;
        self.push_expr_frame(
          state,
          ExprParseFrame::Unary {
            start,
            op: UnaryOp::Not,
            min_bp,
          },
        )?;
        Ok(LoopStep::Begin(BP_NOT))
      }
      Tag::Number | Tag::String => Ok(LoopStep::After(self.parse_literal()?, min_bp)),
      Tag::Keyword
        if self.is_kw(word::TRUE) || self.is_kw(word::FALSE) || self.is_kw(word::NULL) =>
      {
        Ok(LoopStep::After(self.parse_literal()?, min_bp))
      }
      Tag::Param => {
        let TokenKind::Param(id) = self.cur.kind else {
          return Err(self.unexpected());
        };
        self.bump()?;
        Ok(LoopStep::After(
          self.arena.push_expr(Expr::Param { id, span }),
          min_bp,
        ))
      }
      Tag::NamedParam => {
        let TokenKind::NamedParam(name) = &self.cur.kind else {
          return Err(self.unexpected());
        };
        let name = name.clone();
        self.bump()?;
        Ok(LoopStep::After(
          self.arena.push_expr(Expr::NamedParam { name, span }),
          min_bp,
        ))
      }
      Tag::Keyword if self.is_kw(word::CASE) => self.start_case(state, start, min_bp),
      Tag::Keyword if self.is_kw(word::CAST) => self.start_cast(state, start, min_bp),
      Tag::Keyword if self.is_kw(word::EXISTS) => {
        Ok(LoopStep::After(self.parse_exists(start)?, min_bp))
      }
      Tag::Keyword if self.is_kw(word::ARRAY) => self.start_array(state, start, min_bp),
      Tag::LParen => self.start_parenthesized(state, start, min_bp),
      Tag::LBracket => self.start_array_literal(state, start, min_bp),
      Tag::Keyword if self.is_quantifier() => self.start_quantified(state, start, min_bp),
      Tag::Ident | Tag::Keyword => self.start_name_expr(state, start, min_bp),
      _ => Err(self.unexpected()),
    }
  }

  /// Parses postfix/infix continuations for `lhs` at `min_bp`, or reduces the top frame.
  fn step_after_expr(
    &mut self,
    state: &mut ExprState<'a>,
    mut lhs: ExprAstId,
    min_bp: u8,
  ) -> Result<LoopStep> {
    loop {
      if let Some(step) = self.step_postfix(state, lhs, min_bp)? {
        match step {
          LoopStep::After(next, next_bp) if next_bp == min_bp => {
            lhs = next;
            continue;
          }
          other => return Ok(other),
        }
      }
      if let Some(step) = self.step_infix(state, lhs, min_bp)? {
        match step {
          LoopStep::After(next, next_bp) if next_bp == min_bp => {
            lhs = next;
            continue;
          }
          other => return Ok(other),
        }
      }
      return self.step_reduce_frame(state, lhs);
    }
  }
}
