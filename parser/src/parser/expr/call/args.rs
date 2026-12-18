//! Ordinary and named function argument list parsing.

use super::{ExprParseFrame, ExprState, FuncCallCtx, LoopStep, Parser};
use crate::{
  ExprAstId, NamedArg, Node, NodeId, NodeList, error::Result, keyword::word, token::Tag,
};

impl<'a> Parser<'a> {
  /// Advances to the next function argument, handling `*` arguments inline.
  pub(super) fn next_func_arg(
    &mut self,
    state: &mut ExprState<'a>,
    mut ctx: FuncCallCtx,
  ) -> Result<LoopStep> {
    loop {
      ctx.variadic |= self.eat_kw(word::VARIADIC)?;
      let mut has_named = false;
      if matches!(self.tag(), Tag::Ident | Tag::Keyword)
        && matches!(self.peek()?.tag(), Tag::EqualsGreater | Tag::ColonEquals)
      {
        let ident = self.parse_ident_any()?;
        state.ident_buf.push(ident);
        has_named = true;
        self.bump()?;
      }
      if self.tag() == Tag::Star {
        let star_span = self.cur.span;
        self.bump()?;
        let star = self.arena.push(Node::Star(star_span));
        self.record_func_arg(state, ctx.make_interval, has_named, star);
        if self.eat_tag(Tag::Colon)? {
          self.push_expr_frame(
            state,
            ExprParseFrame::FuncArg {
              ctx,
              in_colon: true,
              has_named: false,
            },
          )?;
          return Ok(LoopStep::Begin(0));
        }
        if self.eat_tag(Tag::Comma)? {
          continue;
        }
        return self.finish_func_arg_list(state, ctx);
      }
      self.push_expr_frame(
        state,
        ExprParseFrame::FuncArg {
          ctx,
          in_colon: false,
          has_named,
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
  }

  /// Stores one completed function argument (or named `make_interval` slot) into `state`.
  fn record_func_arg(
    &mut self,
    state: &mut ExprState<'a>,
    make_interval: bool,
    has_named: bool,
    arg: NodeId,
  ) {
    if make_interval {
      if has_named && let Some(ident) = state.ident_buf.pop() {
        let idx = state.node_buf.len() as u32;
        state.named_slot_li.push((idx, ident));
      }
      state.node_buf.push(arg);
      return;
    }
    let arg = if has_named && let Some(ident) = state.ident_buf.pop() {
      let span = ident.span;
      self.arena.push(Node::NamedArg(NamedArg {
        name: ident,
        value: ExprAstId(arg.0),
        span,
      }))
    } else {
      arg
    };
    state.node_buf.push(arg);
  }

  /// Advances a `FuncArg` frame after receiving one argument expression.
  pub(in super::super) fn advance_func_arg(
    &mut self,
    state: &mut ExprState<'a>,
    ctx: FuncCallCtx,
    in_colon: bool,
    has_named: bool,
    expr: ExprAstId,
  ) -> Result<LoopStep> {
    if in_colon {
      state.node_buf.push(expr.node());
    } else {
      self.record_func_arg(state, ctx.make_interval, has_named, expr.node());
    }
    if self.eat_tag(Tag::Colon)? {
      self.push_expr_frame(
        state,
        ExprParseFrame::FuncArg {
          ctx,
          in_colon: true,
          has_named: false,
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    if self.eat_tag(Tag::Comma)? {
      return self.next_func_arg(state, ctx);
    }
    self.finish_func_arg_list(state, ctx)
  }

  /// Finalizes the argument list inside `(...)` and transitions to the call tail.
  fn finish_func_arg_list(
    &mut self,
    state: &mut ExprState<'a>,
    ctx: FuncCallCtx,
  ) -> Result<LoopStep> {
    if ctx.make_interval {
      let end = state.node_buf.len() as u32;
      let named_start = state
        .named_slot_li
        .iter()
        .rposition(|(idx, _)| *idx < ctx.buf_start)
        .map_or(0, |pos| pos + 1);
      let mut slot_li: [Option<NodeId>; 7] = [None; 7];
      let mut pos_idx = 0usize;
      for idx in ctx.buf_start..end {
        let node = state.node_buf[idx as usize];
        if let Some((_, ident)) = state.named_slot_li[named_start..]
          .iter()
          .find(|(slot_idx, _)| *slot_idx == idx)
        {
          let index = match ident.name.as_str().to_ascii_lowercase().as_str() {
            "years" => 0,
            "months" => 1,
            "weeks" => 2,
            "days" => 3,
            "hours" => 4,
            "mins" => 5,
            "secs" => 6,
            _ => continue,
          };
          slot_li[index] = Some(node);
        } else {
          if let Some(slot) = slot_li.get_mut(pos_idx) {
            *slot = Some(node);
          }
          pos_idx += 1;
        }
      }
      state.named_slot_li.truncate(named_start);
      state.node_buf.truncate(ctx.buf_start as usize);
      for slot in slot_li {
        state.node_buf.push(match slot {
          Some(node) => node,
          None => self.zero_literal_node(),
        });
      }
    }

    if self.eat_kw(word::RETURNING)? {
      let _ = self.parse_type_name()?;
      self.skip_to_arg_end()?;
    }
    let mut order_li = NodeList::EMPTY;
    if self.eat_kw(word::ORDER)? {
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
    }
    self.expect_tag(Tag::RParen)?;
    let arg_li = self
      .arena
      .push_list(state.node_buf.drain(ctx.buf_start as usize..));
    self.finish_func_tail(state, ctx, arg_li, order_li)
  }

  /// Parses `NULLS`, `WITHIN GROUP`, `FILTER`, and `OVER` after `)`.
  #[inline(never)]
  fn skip_to_arg_end(&mut self) -> Result<()> {
    let mut depth = 0u32;
    loop {
      match self.tag() {
        Tag::Eof | Tag::Semicolon if depth > 0 => return Err(self.unexpected()),
        Tag::Eof | Tag::Semicolon => return Ok(()),
        Tag::Comma | Tag::RParen if depth == 0 => return Ok(()),
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      self.bump()?;
    }
  }
}
