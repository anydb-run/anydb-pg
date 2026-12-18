//! FROM items, join chains and table aliases.

use anydb_sql_ir::JoinKind;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  Alias, FromItem, FromKind, Ident, Join, Node, NodeId, NodeList,
  ast::select::TableSample,
  error::{Error, ErrorKind, Result},
  keyword::word,
  token::Tag,
};

impl<'a> Parser<'a> {
  /// Parses a comma-separated `FROM` list.
  pub(crate) fn parse_from_list(&mut self) -> Result<NodeList> {
    let mut item_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      item_li.push(self.parse_from_item()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(item_li))
  }

  /// Parses one `FROM` item and its join chain.
  pub(crate) fn parse_from_item(&mut self) -> Result<NodeId> {
    self.guard(|parser| parser.parse_from_item_inner())
  }

  /// Parses a `FROM` item below the depth guard.
  fn parse_from_item_inner(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let left = self.parse_from_primary()?;
    self.parse_join_chain(start, left)
  }

  /// Whether the current token begins another join.
  fn starts_join(&self) -> bool {
    self.is_kw(word::JOIN)
      || self.is_kw(word::INNER)
      || self.is_kw(word::CROSS)
      || self.is_kw(word::LEFT)
      || self.is_kw(word::RIGHT)
      || self.is_kw(word::FULL)
      || self.is_kw(word::NATURAL)
  }

  /// Parses the join chain rooted at `left` on an explicit heap work stack.
  ///
  /// `a JOIN b JOIN c ON inner ON outer` binds right, so an inner join chain
  /// becomes the right operand before the outer `ON` is consumed.
  fn parse_join_chain(&mut self, start: u32, left: NodeId) -> Result<NodeId> {
    self.check_stack()?;
    let entry_depth = self.depth;
    let res = self.parse_join_chain_loop(start, left);
    self.depth = entry_depth;
    res
  }

  /// Iterative join-chain driver bounded by `max_depth`.
  fn parse_join_chain_loop(&mut self, mut start: u32, mut left: NodeId) -> Result<NodeId> {
    const MAX_JOIN_FRAMES: usize = 4096;
    self.inc_depth()?;
    let mut frame_li: Vec<JoinChainFrame> = Vec::new();
    loop {
      if self.starts_join() {
        let join_start = self.arena.node(left).span().start();
        let (natural, kind) = self.parse_join_kind()?;
        let right = self.parse_from_primary()?;
        let frame = JoinChainFrame {
          chain_start: start,
          join_start,
          left,
          kind,
          natural,
        };
        if !natural && !matches!(kind, JoinKind::Cross) && self.starts_join() {
          if frame_li.len() >= MAX_JOIN_FRAMES {
            return Err(Error::depth(self.src, self.cur.span.start() as usize));
          }
          self.inc_depth()?;
          frame_li.push(frame);
          start = self.arena.node(right).span().start();
          left = right;
          continue;
        }
        left = self.finish_join_node(frame, right)?;
        continue;
      }
      let Some(frame) = frame_li.pop() else {
        self.dec_depth();
        return Ok(left);
      };
      self.dec_depth();
      let right = left;
      start = frame.chain_start;
      left = self.finish_join_node(frame, right)?;
    }
  }

  /// Consumes join qualifiers and keyword.
  fn parse_join_kind(&mut self) -> Result<(bool, JoinKind)> {
    let natural = self.eat_kw(word::NATURAL)?;
    let kind = if self.eat_kw(word::JOIN)? {
      JoinKind::Inner
    } else if self.eat_kw(word::INNER)? {
      self.expect_kw(word::JOIN)?;
      JoinKind::Inner
    } else if self.eat_kw(word::CROSS)? {
      self.expect_kw(word::JOIN)?;
      JoinKind::Cross
    } else if self.eat_kw(word::LEFT)? {
      self.eat_kw(word::OUTER)?;
      self.expect_kw(word::JOIN)?;
      JoinKind::Left
    } else if self.eat_kw(word::RIGHT)? {
      self.eat_kw(word::OUTER)?;
      self.expect_kw(word::JOIN)?;
      JoinKind::Right
    } else if self.eat_kw(word::FULL)? {
      self.eat_kw(word::OUTER)?;
      self.expect_kw(word::JOIN)?;
      JoinKind::Full
    } else {
      return Err(self.unexpected());
    };
    Ok((natural, kind))
  }

  /// Parses `ON` / `USING` / alias and builds the `Node::From(FromKind::Join)`.
  fn finish_join_node(&mut self, frame: JoinChainFrame, right: NodeId) -> Result<NodeId> {
    let on = if self.eat_kw(word::ON)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let mut using_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_kw(word::USING)? {
      self.expect_tag(Tag::LParen)?;
      loop {
        let column = self.parse_ident()?;
        using_li.push(self.arena.push_ident(column));
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let using_li = self.arena.push_list(using_li);
    let join = self.arena.push(Node::Join(Join {
      kind: frame.kind,
      natural: frame.natural,
      left: frame.left,
      right,
      on,
      using_li,
      span: self.span_from(frame.join_start),
    }));
    let alias = self.parse_alias_opt()?;
    Ok(self.arena.push(Node::From(FromItem {
      kind: FromKind::Join(join),
      alias,
      sample: None,
      lateral: false,
      with_ordinality: false,
      span: self.span_from(frame.chain_start),
    })))
  }

  /// Parses one `FROM` item without a following join.
  fn parse_from_primary(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let lateral = self.eat_kw(word::LATERAL)?;
    let (kind, with_ordinality) = self.parse_from_primary_kind(start)?;
    self.finish_from_item(start, kind, lateral, with_ordinality)
  }

  /// Parses the kind of a `FROM` primary item.
  #[inline(never)]
  fn parse_from_primary_kind(&mut self, start: u32) -> Result<(FromKind, bool)> {
    let mut with_ordinality = false;
    let kind = if self.eat_tag(Tag::LParen)? {
      self.parse_from_paren()?
    } else if self.is_kw(word::ROWS) && self.peek_is_kw(word::FROM)? {
      self.bump()?;
      self.bump()?;
      self.expect_tag(Tag::LParen)?;
      let mut func_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      loop {
        func_li.push(self.parse_expr()?.node());
        let _ = self.parse_alias_opt()?;
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
      if self.eat_kw(word::WITH)? {
        self.expect_word(word::ORDINALITY)?;
        with_ordinality = true;
      }
      FromKind::RowsFrom(self.arena.push_list(func_li))
    } else if self.is_kw(word::VALUES) {
      self.bump()?;
      FromKind::Values(self.parse_value(start)?)
    } else if self.starts_special_from_expr()
      || ((self.tag() == Tag::Ident || self.tag() == Tag::Keyword) && self.peek_is(Tag::LParen)?)
    {
      FromKind::Function(self.parse_expr()?)
    } else {
      let save = self.snapshot();
      self.eat_kw(word::ONLY)?;
      let relation = self.parse_name()?;
      if self.tag() == Tag::LParen {
        self.restore(save)?;
        FromKind::Function(self.parse_expr()?)
      } else {
        let _ = self.eat_tag(Tag::Star)?;
        FromKind::Relation(relation)
      }
    };
    Ok((kind, with_ordinality))
  }

  /// Parses `(...)` inside a `FROM` clause.
  #[inline(never)]
  fn parse_from_paren(&mut self) -> Result<FromKind> {
    if self.parens_start_query()? {
      let save = self.snapshot();
      let attempt = self.parse_select_stmt_id().and_then(|query| {
        self.expect_tag(Tag::RParen)?;
        Ok(query)
      });
      match attempt {
        Ok(query) => Ok(FromKind::Subquery(query)),
        Err(error) if !matches!(error.kind, ErrorKind::Limit) => {
          self.restore(save)?;
          let inner = self.parse_from_item()?;
          self.expect_tag(Tag::RParen)?;
          Ok(FromKind::Paren(inner))
        }
        Err(error) => Err(error),
      }
    } else {
      let inner = self.parse_from_item()?;
      self.expect_tag(Tag::RParen)?;
      Ok(FromKind::Paren(inner))
    }
  }

  /// Parses trailing `WITH ORDINALITY`, alias, and `TABLESAMPLE` on a `FROM` item.
  #[inline(never)]
  fn finish_from_item(
    &mut self,
    start: u32,
    kind: FromKind,
    lateral: bool,
    mut with_ordinality: bool,
  ) -> Result<NodeId> {
    if matches!(&kind, FromKind::Function(_)) && !with_ordinality && self.eat_kw(word::WITH)? {
      self.expect_word(word::ORDINALITY)?;
      with_ordinality = true;
    }
    let alias = self.parse_alias_opt()?;
    let sample = if self.eat_word(word::TABLESAMPLE)? {
      Some(self.parse_table_sample()?)
    } else {
      None
    };
    Ok(self.arena.push(Node::From(FromItem {
      kind,
      alias,
      sample,
      lateral,
      with_ordinality,
      span: self.span_from(start),
    })))
  }

  /// Parses `TABLESAMPLE method (args...) [REPEATABLE (seed)]` after the
  /// `TABLESAMPLE` keyword has been consumed.
  fn parse_table_sample(&mut self) -> Result<TableSample<'a>> {
    let start = self.cur.span.start();
    let method = self.parse_ident_any()?;
    self.expect_tag(Tag::LParen)?;
    let mut arg_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        arg_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let arg_li = self.arena.push_list(arg_li);
    let repeatable = if self.eat_word(word::REPEATABLE)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      Some(expr)
    } else {
      None
    };
    Ok(TableSample {
      method,
      arg_li,
      repeatable,
      span: self.span_from(start),
    })
  }

  /// Whether the current token starts a special expression usable as a
  /// `FROM` function item, such as `COLLATION FOR (...)` or `CURRENT_DATE`.
  fn starts_special_from_expr(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::COLLATION
        | word::CURRENT_DATE
        | word::CURRENT_TIME
        | word::CURRENT_TIMESTAMP
        | word::LOCALTIME
        | word::LOCALTIMESTAMP
        | word::DATE
        | word::TIME
        | word::TIMESTAMP
        | word::INTERVAL
        | word::CURRENT_CATALOG
        | word::CURRENT_ROLE
        | word::CURRENT_SCHEMA
        | word::CURRENT_USER
        | word::SESSION_USER
        | word::SYSTEM_USER
        | word::USER
    )
  }

  /// Parses an optional alias for DML targets, rejecting clause keywords.
  ///
  /// PostgreSQL forbids a column list on a DML target alias, so `INSERT INTO
  /// t AS alias (b, a)` must keep `(b, a)` for the INSERT column list.
  pub(crate) fn parse_dml_alias(&mut self) -> Result<Option<Alias<'a>>> {
    let start = self.cur.span.start();
    let name = if self.eat_kw(word::AS)? {
      Some(self.parse_col_label()?)
    } else if self.tag() == Tag::Ident {
      Some(self.parse_ident()?)
    } else if self.tag() == Tag::Keyword && !self.is_dml_clause_keyword() {
      Some(self.parse_ident_any()?)
    } else {
      None
    };
    Ok(name.map(|name| Alias {
      name,
      column_li: NodeList::EMPTY,
      col_type_li: NodeList::EMPTY,
      span: self.span_from(start),
    }))
  }

  /// Whether the current keyword starts a DML clause instead of an alias.
  fn is_dml_clause_keyword(&self) -> bool {
    matches!(
      self.current_word().as_deref(),
      Some(
        "set"
          | "values"
          | "default"
          | "overriding"
          | "using"
          | "on"
          | "where"
          | "returning"
          | "from"
          | "select"
          | "with"
          | "table"
      )
    )
  }

  /// Parses an optional table alias.
  pub(crate) fn parse_alias_opt(&mut self) -> Result<Option<Alias<'a>>> {
    let start = self.cur.span.start();
    let as_kw = self.eat_kw(word::AS)?;
    let name = if as_kw {
      if self.tag() == Tag::LParen {
        None
      } else {
        Some(self.parse_col_label()?)
      }
    } else if self.is_soft_kw(word::QUALIFY) {
      None
    } else if matches!(self.tag(), Tag::Ident) || self.keyword_info().is_some_and(|i| i.is_col_id())
    {
      Some(self.parse_ident()?)
    } else {
      None
    };
    let name = match name {
      Some(name) => name,
      None if as_kw && self.tag() == Tag::LParen => Ident {
        name: LocalHipStr::borrowed(""),
        quoted: false,
        span: self.cur.span,
      },
      None => return Ok(None),
    };
    let (column_li, col_type_li) = self.parse_alias_column_li()?;
    Ok(Some(Alias {
      name,
      column_li,
      col_type_li,
      span: self.span_from(start),
    }))
  }

  /// Parses an optional `(name [type], ...)` alias column list.
  ///
  /// The type list stays parallel to the name list. PostgreSQL requires an
  /// all-or-nothing column definition list, so a mixed `(a int, b)` is a
  /// syntax error instead of silently dropping the declared types.
  fn parse_alias_column_li(&mut self) -> Result<(NodeList, NodeList)> {
    if !self.eat_tag(Tag::LParen)? {
      return Ok((NodeList::EMPTY, NodeList::EMPTY));
    }
    let mut column_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let mut col_type_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let mut typed_opt: Option<bool> = None;
    loop {
      if self.eat_tag(Tag::RParen)? {
        break;
      }
      let column = self.parse_ident_any()?;
      column_li.push(self.arena.push_ident(column));
      let typed = !matches!(self.tag(), Tag::Comma | Tag::RParen);
      match typed_opt {
        None => typed_opt = Some(typed),
        Some(expected) if expected != typed => {
          return Err(Error::new(
            self.src,
            self.cur.span.start() as usize,
            ErrorKind::Syntax,
            String::from("column definition list must specify a type for every column or none"),
          ));
        }
        Some(_) => {}
      }
      if typed {
        col_type_li.push(self.parse_type_name()?);
      }
      if !self.eat_tag(Tag::Comma)? {
        self.expect_tag(Tag::RParen)?;
        break;
      }
    }
    let col_type_li = if typed_opt == Some(true) {
      self.arena.push_list(col_type_li)
    } else {
      NodeList::EMPTY
    };
    Ok((self.arena.push_list(column_li), col_type_li))
  }
}

/// Pending outer join waiting on a right-nested join chain.
struct JoinChainFrame {
  chain_start: u32,
  join_start: u32,
  left: NodeId,
  kind: JoinKind,
  natural: bool,
}
