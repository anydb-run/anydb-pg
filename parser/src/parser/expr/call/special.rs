//! Keyword-separated special function argument parsing.

use smallvec::SmallVec;

use super::{
  super::{BP_COMPARE, BP_ESCAPE, Parser, SpecialCallCtx, SpecialStep},
  ExprParseFrame, ExprState, FuncCallCtx, LoopStep, SpecialFunc,
};
use crate::{
  Expr, ExprAstId, Literal, NodeId, NodeList,
  error::Result,
  keyword::word,
  token::{NumKind, StrKind, Tag},
};

impl<'a> Parser<'a> {
  /// Starts parsing keyword-separated special function arguments (`EXTRACT`,
  /// `SUBSTRING`, `POSITION`, `OVERLAY`, `TRIM`, XML/JSON).
  #[inline(never)]
  pub(super) fn start_special_func(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    name: NodeList,
    kind: SpecialFunc,
    min_bp: u8,
  ) -> Result<LoopStep> {
    let buf_start = state.node_buf.len() as u32;
    let (step, next_bp) = match kind {
      SpecialFunc::Extract => {
        let field = self.parse_ident_any()?;
        let field_expr = self.arena.push_expr(Expr::Literal {
          lit: Literal::String {
            value: field.name,
            kind: StrKind::Standard,
          },
          span: field.span,
        });
        state.node_buf.push(field_expr.node());
        self.expect_kw(word::FROM)?;
        (SpecialStep::Finish, 0)
      }
      SpecialFunc::Substring => (SpecialStep::SubstringFirst, BP_ESCAPE),
      SpecialFunc::Position => (SpecialStep::PositionNeedle, BP_ESCAPE),
      SpecialFunc::Overlay => (SpecialStep::OverlaySource, BP_ESCAPE),
      SpecialFunc::Trim | SpecialFunc::TrimLeading | SpecialFunc::TrimTrailing => {
        if !self.eat_word(word::BOTH)? {
          let _ = self.eat_word(word::LEADING)?;
          let _ = self.eat_word(word::TRAILING)?;
        }
        // `TRIM([chars] FROM source)` puts the trim set first, while the
        // builtin takes `(source, chars)`, so the order is swapped below.
        if self.is_kw(word::FROM) {
          self.bump()?;
          (SpecialStep::TrimSource { chars: None }, 0)
        } else {
          (SpecialStep::TrimFirst, BP_ESCAPE)
        }
      }
      SpecialFunc::Tolerant => {
        let mut depth = 0u32;
        loop {
          match self.tag() {
            Tag::Eof | Tag::Semicolon => return Err(self.unexpected()),
            Tag::RParen if depth == 0 => {
              self.bump()?;
              return self.finish_func_tail(
                state,
                FuncCallCtx {
                  start,
                  name,
                  buf_start,
                  distinct: false,
                  variadic: false,
                  make_interval: false,
                  min_bp,
                },
                NodeList::EMPTY,
                NodeList::EMPTY,
              );
            }
            Tag::LParen => depth += 1,
            Tag::RParen => depth -= 1,
            _ => {}
          }
          self.bump()?;
        }
      }
    };
    self.push_expr_frame(
      state,
      ExprParseFrame::SpecialFuncArg {
        ctx: SpecialCallCtx {
          start,
          name,
          kind,
          buf_start,
          min_bp,
        },
        step,
      },
    )?;
    Ok(LoopStep::Begin(next_bp))
  }

  /// Advances a special function argument frame after receiving an operand.
  pub(in super::super) fn advance_special_func(
    &mut self,
    state: &mut ExprState<'a>,
    ctx: SpecialCallCtx,
    step: SpecialStep,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    let next = match step {
      SpecialStep::Finish => {
        state.node_buf.push(expr.node());
        None
      }
      SpecialStep::SubstringFirst => {
        state.node_buf.push(expr.node());
        if self.eat_kw(word::SIMILAR)? {
          Some((SpecialStep::SubstringSimilarPattern, BP_ESCAPE))
        } else if self.eat_kw(word::FROM)? {
          Some((SpecialStep::SubstringFrom, BP_COMPARE + 1))
        } else if self.eat_kw(word::FOR)? {
          // `substring(string FOR count)` starts at the first character.
          let span = self.cur.span;
          let one = self.arena.push_expr(Expr::Literal {
            lit: Literal::Number {
              text: "1",
              kind: NumKind::Int,
            },
            span,
          });
          state.node_buf.push(one.node());
          Some((SpecialStep::Finish, 0))
        } else if self.eat_tag(Tag::Comma)? {
          Some((SpecialStep::SubstringComma, 0))
        } else {
          None
        }
      }
      SpecialStep::SubstringSimilarPattern => {
        state.node_buf.push(expr.node());
        if self.eat_kw(word::ESCAPE)? {
          Some((SpecialStep::Finish, 0))
        } else {
          None
        }
      }
      SpecialStep::SubstringFrom => {
        state.node_buf.push(expr.node());
        if self.eat_kw(word::FOR)? {
          Some((SpecialStep::Finish, 0))
        } else {
          None
        }
      }
      SpecialStep::SubstringComma => {
        state.node_buf.push(expr.node());
        if self.eat_tag(Tag::Comma)? {
          Some((SpecialStep::SubstringComma, 0))
        } else {
          None
        }
      }
      SpecialStep::PositionNeedle => {
        state.node_buf.push(expr.node());
        self.expect_kw(word::IN)?;
        Some((SpecialStep::Finish, 0))
      }
      SpecialStep::OverlaySource => {
        state.node_buf.push(expr.node());
        self.expect_word(word::PLACING)?;
        Some((SpecialStep::OverlayPlacing, BP_ESCAPE))
      }
      SpecialStep::OverlayPlacing => {
        state.node_buf.push(expr.node());
        self.expect_kw(word::FROM)?;
        Some((SpecialStep::OverlayFrom, BP_ESCAPE))
      }
      SpecialStep::OverlayFrom => {
        state.node_buf.push(expr.node());
        if self.eat_kw(word::FOR)? {
          Some((SpecialStep::Finish, 0))
        } else {
          None
        }
      }
      SpecialStep::TrimFirst => {
        if self.eat_kw(word::FROM)? {
          Some((
            SpecialStep::TrimSource {
              chars: Some(expr.node()),
            },
            0,
          ))
        } else {
          state.node_buf.push(expr.node());
          None
        }
      }
      SpecialStep::TrimSource { chars } => {
        state.node_buf.push(expr.node());
        if let Some(ch) = chars {
          state.node_buf.push(ch);
        }
        None
      }
    };
    if let Some((next_step, next_bp)) = next {
      self.push_expr_frame(
        state,
        ExprParseFrame::SpecialFuncArg {
          ctx,
          step: next_step,
        },
      )?;
      return Ok(LoopStep::Begin(next_bp));
    }
    self.expect_tag(Tag::RParen)?;
    // `TRIM(LEADING ...)` and `TRIM(TRAILING ...)` lower to the dedicated
    // `ltrim`/`rtrim` builtins so the trim side survives into the plan.
    let name = match ctx.kind {
      SpecialFunc::TrimLeading => self.replace_func_name(ctx.name, "ltrim"),
      SpecialFunc::TrimTrailing => self.replace_func_name(ctx.name, "rtrim"),
      SpecialFunc::Trim => self.replace_func_name(ctx.name, "trim"),
      _ => ctx.name,
    };
    let arg_li = self
      .arena
      .push_list(state.node_buf.drain(ctx.buf_start as usize..));
    self.finish_func_tail(
      state,
      FuncCallCtx {
        start: ctx.start,
        name,
        buf_start: ctx.buf_start,
        distinct: false,
        variadic: false,
        make_interval: false,
        min_bp: ctx.min_bp,
      },
      arg_li,
      NodeList::EMPTY,
    )
  }

  /// Skips tokens up to the next argument comma or the closing parenthesis.
  fn replace_func_name(&mut self, name: NodeList, replacement: &'static str) -> NodeList {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    part_li.extend_from_slice(self.arena.list_slice(name));
    part_li.pop();
    let ident = self.push_word_ident(replacement);
    part_li.push(ident);
    self.arena.push_list(part_li)
  }
}
