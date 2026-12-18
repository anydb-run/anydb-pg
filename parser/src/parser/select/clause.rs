//! GROUP BY, WINDOW, ORDER BY, FETCH and locking clauses.

use anydb_base::{LockStrength, LockWait};
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  FetchClause, FrameBound, FrameClause, GroupingSet, LockingClause, Node, NodeId, NodeList,
  OrderByItem, WindowDef,
  error::Result,
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses a `GROUP BY` element list.
  pub(super) fn parse_group_by(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_grouping_element(false)?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses one grouping element, including `ROLLUP`, `CUBE` and `GROUPING SETS`.
  ///
  /// `nested` distinguishes the set syntax inside those clauses, where
  /// parentheses group columns, from top-level expressions such as
  /// `GROUP BY (a)::text` or the row constructor `GROUP BY (a, b)`.
  fn parse_grouping_element(&mut self, nested: bool) -> Result<NodeId> {
    self.guard(|parser| parser.parse_grouping_element_inner(nested))
  }

  /// Parses one grouping element below the depth guard.
  fn parse_grouping_element_inner(&mut self, nested: bool) -> Result<NodeId> {
    let start = self.cur.span.start();
    if self.tag() == Tag::LParen {
      if nested {
        self.bump()?;
        if self.eat_tag(Tag::RParen)? {
          return Ok(
            self
              .arena
              .push(Node::Grouping(GroupingSet::Empty(self.span_from(start)))),
          );
        }
        let first = self.parse_grouping_element(true)?;
        if !self.eat_tag(Tag::Comma)? {
          self.expect_tag(Tag::RParen)?;
          return Ok(first);
        }
        let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
        item_li.push(first);
        loop {
          item_li.push(self.parse_grouping_element(true)?);
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
        let item_li = self.arena.push_list(item_li);
        return Ok(self.arena.push(Node::Grouping(GroupingSet::SetList {
          item_li,
          span: self.span_from(start),
        })));
      }
      if self.peek_is(Tag::RParen)? {
        self.bump()?;
        self.bump()?;
        return Ok(
          self
            .arena
            .push(Node::Grouping(GroupingSet::Empty(self.span_from(start)))),
        );
      }
    }
    if self.is_kw(word::ROLLUP) && self.peek_is(Tag::LParen)? {
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::Rollup {
        item_li,
        span: self.span_from(start),
      })));
    }
    if self.is_kw(word::CUBE) && self.peek_is(Tag::LParen)? {
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::Cube {
        item_li,
        span: self.span_from(start),
      })));
    }
    if self.is_kw(word::GROUPING) && self.peek_is_kw(word::SETS)? {
      self.bump()?;
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let item_li = self.parse_grouping_list()?;
      return Ok(self.arena.push(Node::Grouping(GroupingSet::SetList {
        item_li,
        span: self.span_from(start),
      })));
    }
    let expr = self.parse_expr()?;
    Ok(self.arena.push(Node::Grouping(GroupingSet::Expr {
      expr,
      span: self.span_from(start),
    })))
  }

  /// Parses grouping elements up to and including `)`.
  fn parse_grouping_list(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_grouping_element(true)?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(item_li))
  }

  /// Parses a `WINDOW name AS (spec), ...` list.
  pub(super) fn parse_window_clause(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let start = self.cur.span.start();
      let name = self.parse_ident()?;
      self.expect_kw(word::AS)?;
      self.expect_tag(Tag::LParen)?;
      let mut window = self.parse_window_body(start)?;
      window.name = Some(name);
      item_li.push(self.arena.push(Node::Window(window)));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses a window body after `(`, consuming the closing `)`.
  pub(crate) fn parse_window_body(&mut self, start: u32) -> Result<WindowDef<'a>> {
    let base = if self.tag() == Tag::Ident {
      Some(self.parse_ident()?)
    } else {
      None
    };
    let mut partition_li = NodeList::EMPTY;
    if self.eat_kw(word::PARTITION)? {
      self.expect_kw(word::BY)?;
      let mut expr_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      loop {
        expr_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      partition_li = self.arena.push_list(expr_li);
    }
    let mut order_li = NodeList::EMPTY;
    if self.eat_kw(word::ORDER)? {
      self.expect_kw(word::BY)?;
      order_li = self.parse_order_by()?;
    }
    let frame = if self.is_kw(word::ROWS) || self.is_kw(word::RANGE) || self.is_kw(word::GROUPS) {
      Some(self.parse_frame()?)
    } else {
      None
    };
    self.expect_tag(Tag::RParen)?;
    Ok(WindowDef {
      name: None,
      base,
      partition_li,
      order_li,
      frame,
      span: self.span_from(start),
    })
  }

  /// Parses a window frame clause.
  fn parse_frame(&mut self) -> Result<FrameClause> {
    let unit = if self.eat_kw(word::ROWS)? {
      FrameUnit::Rows
    } else if self.eat_kw(word::RANGE)? {
      FrameUnit::Range
    } else {
      self.expect_kw(word::GROUPS)?;
      FrameUnit::Groups
    };
    let (start, end) = if self.eat_kw(word::BETWEEN)? {
      let start = self.parse_frame_bound()?;
      self.expect_kw(word::AND)?;
      let end = self.parse_frame_bound()?;
      (start, Some(end))
    } else {
      (self.parse_frame_bound()?, None)
    };
    let exclusion = if self.eat_kw(word::EXCLUDE)? {
      if self.eat_kw(word::CURRENT)? {
        self.expect_kw(word::ROW)?;
        FrameExclusion::CurrentRow
      } else if self.eat_kw(word::GROUP)? {
        FrameExclusion::Group
      } else if self.eat_kw(word::TIES)? {
        FrameExclusion::Ties
      } else {
        self.expect_kw(word::NO)?;
        self.expect_kw(word::OTHERS)?;
        FrameExclusion::NoOthers
      }
    } else {
      FrameExclusion::NoOthers
    };
    Ok(FrameClause {
      unit,
      start,
      end,
      exclusion,
    })
  }

  /// Parses one window frame bound.
  fn parse_frame_bound(&mut self) -> Result<FrameBound> {
    if self.eat_kw(word::UNBOUNDED)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_kw(word::PRECEDING)? {
        return Ok(FrameBound::UnboundedPreceding);
      }
      self.expect_kw(word::FOLLOWING)?;
      return Ok(FrameBound::UnboundedFollowing);
    }
    if self.eat_kw(word::CURRENT)? {
      self.expect_kw(word::ROW)?;
      return Ok(FrameBound::CurrentRow);
    }
    let expr = self.parse_expr()?;
    if self.eat_kw(word::PRECEDING)? {
      Ok(FrameBound::Preceding(Some(expr)))
    } else {
      self.expect_kw(word::FOLLOWING)?;
      Ok(FrameBound::Following(Some(expr)))
    }
  }

  /// Parses an `ORDER BY` list.
  pub(crate) fn parse_order_by(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let start = self.cur.span.start();
      let expr = self.parse_expr()?;
      let using_op = if self.eat_kw(word::USING)? {
        Some(self.take_using_operator()?)
      } else {
        None
      };
      let dir = if using_op.is_some() {
        SortDir::Default
      } else if self.eat_kw(word::ASC)? {
        SortDir::Asc
      } else if self.eat_kw(word::DESC)? {
        SortDir::Desc
      } else {
        SortDir::Default
      };
      let null_order = if self.eat_kw(word::NULLS)? {
        if self.eat_kw(word::FIRST)? {
          NullOrder::First
        } else {
          self.expect_kw(word::LAST)?;
          NullOrder::Last
        }
      } else {
        NullOrder::Default
      };
      item_li.push(self.arena.push(Node::OrderBy(OrderByItem {
        expr,
        dir,
        null_order,
        using_op,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Takes the operator after `ORDER BY ... USING`.
  fn take_using_operator(&mut self) -> Result<LocalHipStr<'a>> {
    let op = match &self.cur.kind {
      TokenKind::Operator(text) => Some(*text),
      TokenKind::Eq => Some("="),
      TokenKind::Lt => Some("<"),
      TokenKind::Gt => Some(">"),
      TokenKind::LessEquals => Some("<="),
      TokenKind::GreaterEquals => Some(">="),
      TokenKind::NotEquals => Some("<>"),
      TokenKind::Plus => Some("+"),
      TokenKind::Minus => Some("-"),
      TokenKind::Star => Some("*"),
      TokenKind::Slash => Some("/"),
      TokenKind::Percent => Some("%"),
      TokenKind::Caret => Some("^"),
      _ => None,
    };
    let Some(op) = op else {
      return Err(self.unexpected());
    };
    self.bump()?;
    Ok(LocalHipStr::borrowed(op))
  }

  /// Parses a `FETCH FIRST/NEXT` clause.
  pub(super) fn parse_fetch(&mut self) -> Result<FetchClause> {
    let start = self.cur.span.start();
    self.expect_kw(word::FETCH)?;
    if !self.eat_kw(word::FIRST)? {
      self.expect_kw(word::NEXT)?;
    }
    let count = if self.is_kw(word::ROW)
      || self.is_kw(word::ROWS)
      || self.is_kw(word::ONLY)
      || self.is_kw(word::WITH)
    {
      None
    } else {
      Some(self.parse_expr()?)
    };
    if !self.eat_kw(word::ROW)? {
      self.expect_kw(word::ROWS)?;
    }
    let with_ties = if self.eat_kw(word::WITH)? {
      self.expect_kw(word::TIES)?;
      true
    } else {
      self.expect_kw(word::ONLY)?;
      false
    };
    Ok(FetchClause {
      count,
      with_ties,
      span: self.span_from(start),
    })
  }

  /// Parses the `FOR UPDATE/SHARE` strength shared by locking clauses and
  /// `ON CONFLICT DO SELECT`.
  pub(crate) fn parse_lock_strength(&mut self) -> Result<LockStrength> {
    self.expect_kw(word::FOR)?;
    if self.eat_kw(word::UPDATE)? {
      Ok(LockStrength::Update)
    } else if self.eat_kw(word::NO)? {
      self.expect_kw(word::KEY)?;
      self.expect_kw(word::UPDATE)?;
      Ok(LockStrength::NoKeyUpdate)
    } else if self.eat_kw(word::SHARE)? {
      Ok(LockStrength::Share)
    } else if self.eat_kw(word::KEY)? {
      self.expect_kw(word::SHARE)?;
      Ok(LockStrength::KeyShare)
    } else {
      Err(self.unexpected())
    }
  }

  /// Parses one `FOR UPDATE/SHARE` clause.
  pub(crate) fn parse_locking(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let strength = self.parse_lock_strength()?;
    let mut of_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_kw(word::OF)? {
      loop {
        let name_start = self.cur.span.start();
        let part_li = self.parse_name()?;
        let span = self.span_from(name_start);
        of_li.push(self.arena.push(Node::Name { part_li, span }));
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
    }
    let wait = if self.eat_kw(word::NOWAIT)? {
      LockWait::NoWait
    } else if self.eat_kw(word::SKIP)? {
      self.expect_kw(word::LOCKED)?;
      LockWait::SkipLocked
    } else {
      LockWait::Block
    };
    let of_li = self.arena.push_list(of_li);
    Ok(self.arena.push(Node::Locking(LockingClause {
      strength,
      wait,
      of_li,
      span: self.span_from(start),
    })))
  }
}
