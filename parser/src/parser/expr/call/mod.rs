//! Function calls, typed literals and special keyword argument forms.

use anydb_base::SqlType;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::{super::Parser, ExprParseFrame, ExprState, FuncCallCtx, LoopStep};
use crate::{
  Expr, ExprAstId, Ident, Literal, Node, NodeId, NodeList,
  error::{ErrorKind, Result},
  keyword::{KeywordInfo, word},
  token::{NumKind, Tag},
};

mod args;
mod special;

impl<'a> Parser<'a> {
  /// Parses a column reference, function call or typed literal.
  #[inline(never)]
  pub(super) fn start_name_expr(
    &mut self,
    state: &mut ExprState<'a>,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_any_ident()?;
    part_li.push(self.arena.push_ident(first));
    let mut star = None;
    while self.eat_tag(Tag::Dot)? {
      if self.tag() == Tag::Star {
        star = Some(self.cur.span);
        self.bump()?;
        break;
      }
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    let original_len = part_li.len();
    let continuation = self.snapshot();
    while star.is_none() && self.is_type_continuation() {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    if part_li.len() > original_len && self.tag() != Tag::String {
      self.restore(continuation)?;
      part_li.truncate(original_len);
    }
    if star.is_none()
      && self.tag() == Tag::LParen
      && part_li.len() == 1
      && self.is_type_literal_name(&part_li)
      && self.type_literal_follows_string()?
    {
      let save = self.snapshot();
      match self.try_type_literal(part_li.clone(), start) {
        Ok(Some(type_name)) => {
          let lit = self.parse_literal()?;
          let unit = self.skip_interval_unit_li()?;
          let lit = self.attach_interval_unit(lit, type_name, unit);
          let id = self.arena.push_expr(Expr::Cast {
            expr: lit,
            type_name,
            span: self.span_from(start),
          });
          return Ok(LoopStep::After(id, min_bp));
        }
        Ok(None) => {}
        Err(error) if !matches!(error.kind, ErrorKind::Limit) => {}
        Err(error) => return Err(error),
      }
      self.restore(save)?;
      let name = self.arena.push_list(part_li);
      return self.start_func_call(state, name, start, min_bp);
    }
    if star.is_none() && self.tag() == Tag::NamedParam && part_li.len() == 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      self.push_expr_frame(
        state,
        ExprParseFrame::NamedParamCast {
          start,
          type_name,
          min_bp,
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    if star.is_none() && self.tag() == Tag::String && part_li.len() == 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      let lit = self.parse_literal()?;
      let unit = self.skip_interval_unit_li()?;
      let lit = self.attach_interval_unit(lit, type_name, unit);
      let id = self.arena.push_expr(Expr::Cast {
        expr: lit,
        type_name,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if star.is_none() && self.tag() == Tag::LParen {
      let name = self.arena.push_list(part_li);
      return self.start_func_call(state, name, start, min_bp);
    }
    if star.is_none() && self.tag() == Tag::String && part_li.len() > 1 {
      let name = self.arena.push_list(part_li);
      let type_name = self.push_type(name, NodeList::EMPTY, 0, self.span_from(start));
      let lit = self.parse_literal()?;
      let unit = self.skip_interval_unit_li()?;
      let lit = self.attach_interval_unit(lit, type_name, unit);
      let id = self.arena.push_expr(Expr::Cast {
        expr: lit,
        type_name,
        span: self.span_from(start),
      });
      return Ok(LoopStep::After(id, min_bp));
    }
    if let Some(star_span) = star {
      part_li.push(self.arena.push(Node::Star(star_span)));
    }
    let field_li = self.arena.push_list(part_li);
    let id = self.arena.push_expr(Expr::ColumnRef {
      field_li,
      span: self.span_from(start),
    });
    Ok(LoopStep::After(id, min_bp))
  }

  /// Pushes a zero integer literal, used for omitted `make_interval` fields.
  fn zero_literal_node(&mut self) -> NodeId {
    let span = self.cur.span;
    self
      .arena
      .push_expr(Expr::Literal {
        lit: Literal::Number {
          text: "0",
          kind: NumKind::Int,
        },
        span,
      })
      .node()
  }

  /// Starts parsing a function call after its name.
  pub(super) fn start_func_call(
    &mut self,
    state: &mut ExprState<'a>,
    name: NodeList,
    start: u32,
    min_bp: u8,
  ) -> Result<LoopStep> {
    self.expect_tag(Tag::LParen)?;
    // `make_interval` takes seven optional named parameters. The generic
    // argument loop discards names, so preserve them for this one builtin and
    // fill missing positions with zero.
    let make_interval = self
      .arena
      .list_slice(name)
      .last()
      .and_then(|&id| match self.arena.node(id) {
        Node::Ident(ident) => Some(ident.name.as_str()),
        _ => None,
      })
      .is_some_and(|ident| ident.eq_ignore_ascii_case("make_interval"));

    if let Some(kind) = self.special_func(name) {
      return self.start_special_func(state, start, name, kind, min_bp);
    }

    let buf_start = state.node_buf.len() as u32;
    let mut ctx = FuncCallCtx {
      start,
      name,
      buf_start,
      distinct: false,
      variadic: false,
      make_interval,
      min_bp,
    };
    if self.eat_tag(Tag::RParen)? {
      if make_interval {
        for _ in 0..7 {
          let zero = self.zero_literal_node();
          state.node_buf.push(zero);
        }
      }
      let arg_li = self
        .arena
        .push_list(state.node_buf.drain(buf_start as usize..));
      return self.finish_func_tail(state, ctx, arg_li, NodeList::EMPTY);
    }

    ctx.distinct = if self.eat_kw(word::DISTINCT)? {
      true
    } else {
      self.eat_kw(word::ALL)?;
      false
    };
    self.next_func_arg(state, ctx)
  }

  /// Parses `NULLS`, `WITHIN GROUP`, `FILTER`, and `OVER` after `)`.
  #[inline(never)]
  fn finish_func_tail(
    &mut self,
    state: &mut ExprState<'a>,
    ctx: FuncCallCtx,
    arg_li: NodeList,
    mut order_li: NodeList,
  ) -> Result<LoopStep> {
    if self.eat_word(word::RESPECT)? || self.eat_word(word::IGNORE)? {
      self.expect_word(word::NULLS)?;
    }
    if self.eat_kw(word::WITHIN)? {
      self.expect_kw(word::GROUP)?;
      self.expect_tag(Tag::LParen)?;
      self.expect_kw(word::ORDER)?;
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
      self.expect_tag(Tag::RParen)?;
    }
    if self.eat_kw(word::FILTER)? {
      self.expect_tag(Tag::LParen)?;
      self.expect_kw(word::WHERE)?;
      self.push_expr_frame(
        state,
        ExprParseFrame::FuncFilter {
          start: ctx.start,
          name: ctx.name,
          arg_li,
          distinct: ctx.distinct,
          variadic: ctx.variadic,
          order_li,
          min_bp: ctx.min_bp,
        },
      )?;
      return Ok(LoopStep::Begin(0));
    }
    self.finish_func_over(ctx, arg_li, order_li, None)
  }

  /// Completes `FILTER (WHERE expr)` on a function call.
  /// Completes `FILTER (WHERE expr)` on a function call.
  pub(super) fn advance_func_filter(
    &mut self,
    ctx: FuncCallCtx,
    arg_li: NodeList,
    order_li: NodeList,
    filter_expr: ExprAstId,
  ) -> Result<LoopStep> {
    self.expect_tag(Tag::RParen)?;
    self.finish_func_over(ctx, arg_li, order_li, Some(filter_expr))
  }

  /// Parses trailing `OVER` and pushes `Expr::Func`.
  /// Parses trailing `OVER` and pushes `Expr::Func`.
  fn finish_func_over(
    &mut self,
    ctx: FuncCallCtx,
    arg_li: NodeList,
    order_li: NodeList,
    filter: Option<ExprAstId>,
  ) -> Result<LoopStep> {
    let mut over = None;
    if self.eat_kw(word::OVER)? {
      if self.tag() == Tag::LParen {
        let paren_start = self.cur.span.start();
        self.bump()?;
        let window = self.parse_window_body(paren_start)?;
        over = Some(self.arena.push(Node::Window(window)));
      } else {
        let win_name = self.parse_ident()?;
        over = Some(self.arena.push(Node::Ident(win_name)));
      }
    }
    let id = self.arena.push_expr(Expr::Func {
      name: ctx.name,
      arg_li,
      distinct: ctx.distinct,
      variadic: ctx.variadic,
      order_li,
      filter,
      over,
      span: self.span_from(ctx.start),
    });
    Ok(LoopStep::After(id, ctx.min_bp))
  }

  /// Returns the special argument syntax used by a function name.
  /// Returns the special argument syntax used by a function name.
  fn special_func(&self, name: NodeList) -> Option<SpecialFunc> {
    let node_li = self.arena.list_slice(name);
    let id = *node_li.last()?;
    let Node::Ident(ident) = self.arena.node(id) else {
      return None;
    };
    Some(match ident.as_str() {
      "extract" => SpecialFunc::Extract,
      "substring" => SpecialFunc::Substring,
      "position" => SpecialFunc::Position,
      "overlay" => SpecialFunc::Overlay,
      "trim" if self.is_kw(word::LEADING) => SpecialFunc::TrimLeading,
      "trim" if self.is_kw(word::TRAILING) => SpecialFunc::TrimTrailing,
      "trim" => SpecialFunc::Trim,
      _ if ident.as_str().starts_with("xml") || is_sql_json_func(ident.as_str()) => {
        SpecialFunc::Tolerant
      }
      _ => return None,
    })
  }

  /// Starts parsing keyword-separated special function arguments (`EXTRACT`,
  /// `SUBSTRING`, `POSITION`, `OVERLAY`, `TRIM`, XML/JSON).
  /// Parses an identifier allowed in a function or type name.
  fn parse_any_ident(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(KeywordInfo::is_type_func_name)
  }

  /// Folds a trailing interval unit into the literal text.
  ///
  /// `INTERVAL '5' DAY` becomes the literal `'5 days'`, keeping the unit that
  /// the cast would otherwise silently drop.
  fn attach_interval_unit(
    &mut self,
    lit: ExprAstId,
    type_name: NodeId,
    unit: Option<&'static str>,
  ) -> ExprAstId {
    let Some(unit) = unit else {
      return lit;
    };
    let is_interval = matches!(
      self.arena.node(type_name),
      Node::Type(ty) if ty.builtin == Some(SqlType::Interval)
    );
    if !is_interval {
      return lit;
    }
    let (value, kind, span) = match self.arena.expr(lit) {
      Expr::Literal {
        lit: Literal::String { value, kind },
        span,
      } => (value.as_str().to_owned(), *kind, *span),
      _ => return lit,
    };
    // Only a bare number takes the trailing unit. A literal that already
    // carries a unit or a clock field (`'5 days'`, `'05:00'`) would otherwise
    // gain a second field and fail to parse.
    if value.trim().parse::<f64>().is_err() {
      return lit;
    }
    let text = LocalHipStr::from(format!("{value} {unit}"));
    self.arena.push_expr(Expr::Literal {
      lit: Literal::String { value: text, kind },
      span,
    })
  }
}

fn is_sql_json_func(name: &str) -> bool {
  matches!(
    name,
    "json_array"
      | "json_object"
      | "json_value"
      | "json_query"
      | "json_exists"
      | "json_table"
      | "json_scalar"
      | "json_serialize"
      | "json_arrayagg"
      | "json_objectagg"
  )
}

/// Keyword-separated function argument forms.
#[derive(Debug, Clone, Copy)]
pub(super) enum SpecialFunc {
  /// `EXTRACT(field FROM source)`.
  Extract,
  /// `SUBSTRING(source FROM start [FOR count])`.
  Substring,
  /// `POSITION(needle IN haystack)`.
  Position,
  /// `OVERLAY(source PLACING replacement FROM start [FOR count])`.
  Overlay,
  /// `TRIM([BOTH] [chars] FROM source)`.
  Trim,
  /// `TRIM(LEADING [chars] FROM source)`.
  TrimLeading,
  /// `TRIM(TRAILING [chars] FROM source)`.
  TrimTrailing,
  /// Positional keyword syntax that is skipped token by token.
  Tolerant,
}
