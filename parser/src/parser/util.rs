//! Small shared parsing helpers for statement grammar.

use anydb_sql_ir::{NullOrder, SortDir};
use smallvec::SmallVec;

use super::Parser;
use crate::{
  Assign, Expr, ExprAstId, Ident, IndexElem, Literal, Node, NodeId, NodeList, Returning,
  StmtOption, StmtOptionValue,
  error::{Error, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses an expression where `DEFAULT` is also accepted.
  pub(crate) fn parse_value_expr(&mut self) -> Result<ExprAstId> {
    if self.is_kw(word::DEFAULT) {
      let span = self.cur.span;
      self.bump()?;
      return Ok(self.arena.push_expr(Expr::Default { span }));
    }
    self.parse_expr()
  }

  /// Parses a comma-separated assignment list.
  pub(crate) fn parse_assign_li(&mut self) -> Result<NodeList> {
    let mut assign_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let start = self.cur.span.start();
      let target = self.parse_expr_bp(super::BP_COMPARE + 1)?;
      if !self.eat_tag(Tag::Eq)? && !self.eat_tag(Tag::ColonEquals)? {
        return Err(self.unexpected());
      }
      let value = self.parse_value_expr()?;
      assign_li.push(self.arena.push(Node::Assign(Assign {
        target,
        value,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(assign_li))
  }

  /// Parses one `VALUES` row list: `( ... ), ( ... )`.
  pub(crate) fn parse_value_row(&mut self) -> Result<NodeList> {
    let mut row_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let row_start = self.cur.span.start();
      self.expect_tag(Tag::LParen)?;
      let mut element_li: SmallVec<[NodeId; 8]> = SmallVec::new();
      if !self.eat_tag(Tag::RParen)? {
        loop {
          element_li.push(self.parse_value_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      let element_li = self.arena.push_list(element_li);
      let row = self.arena.push_expr(Expr::Row {
        element_li,
        span: self.span_from(row_start),
      });
      row_li.push(row.node());
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(row_li))
  }

  /// Parses one index element such as `lower(a) DESC NULLS LAST`.
  pub(crate) fn parse_index_elem(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let expr = self.parse_expr()?;
    let collation = match self.arena.expr(expr) {
      Expr::Collate { collation, .. } => *collation,
      _ => NodeList::EMPTY,
    };
    let opclass = if self.is_index_opclass() {
      let opclass = self.parse_name()?;
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      opclass
    } else {
      NodeList::EMPTY
    };
    let dir = if self.eat_kw(word::ASC)? {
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
    Ok(self.arena.push(Node::IndexElem(IndexElem {
      expr,
      collation,
      opclass,
      dir,
      null_order,
      span: self.span_from(start),
    })))
  }

  /// Whether the current token names an operator class.
  fn is_index_opclass(&self) -> bool {
    matches!(self.tag(), Tag::Ident)
  }

  /// Parses a parenthesized index-element list.
  pub(crate) fn parse_index_elem_li(&mut self) -> Result<NodeList> {
    self.expect_tag(Tag::LParen)?;
    let mut elem_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      elem_li.push(self.parse_index_elem()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(elem_li))
  }

  /// Parses one generic `name [= value]` option.
  pub(crate) fn parse_stmt_option(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = self.parse_ident_any()?;
    while self.eat_tag(Tag::Dot)? {
      let _ = self.parse_ident_any()?;
    }
    let _ = self.eat_tag(Tag::Eq)?;
    let value = match &self.cur.kind {
      TokenKind::LParen => {
        self.bump()?;
        let name_li = self.parse_name_node_li()?;
        self.expect_tag(Tag::RParen)?;
        Some(StmtOptionValue::NameList(name_li))
      }
      TokenKind::String { value, kind } => {
        let value = value.clone();
        let kind = *kind;
        self.bump()?;
        Some(StmtOptionValue::Literal(Literal::String { value, kind }))
      }
      TokenKind::Number { text, kind } => {
        let text = *text;
        let kind = *kind;
        self.bump()?;
        Some(StmtOptionValue::Literal(Literal::Number { text, kind }))
      }
      TokenKind::Keyword {
        text: word::TRUE, ..
      } => {
        self.bump()?;
        Some(StmtOptionValue::Literal(Literal::Bool(true)))
      }
      TokenKind::Keyword {
        text: word::FALSE, ..
      } => {
        self.bump()?;
        Some(StmtOptionValue::Literal(Literal::Bool(false)))
      }
      TokenKind::Keyword {
        text: word::NULL, ..
      } => {
        self.bump()?;
        Some(StmtOptionValue::Literal(Literal::Null))
      }
      TokenKind::Ident { .. } | TokenKind::Keyword { .. } => {
        Some(StmtOptionValue::Name(self.parse_ident_any()?))
      }
      _ => None,
    };
    Ok(self.arena.push(Node::Option(StmtOption {
      name,
      value,
      span: self.span_from(start),
    })))
  }

  /// Collects word tokens until the statement ends, skipping punctuation and
  /// literal payloads. Used for option tails that only need to be validated.
  pub(crate) fn parse_tolerant_word_li(&mut self) -> Result<NodeList> {
    let mut word_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    while !self.at_stmt_end() {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
        let ident = self.parse_ident_any()?;
        word_li.push(self.arena.push_ident(ident));
      } else {
        self.bump()?;
      }
    }
    Ok(self.arena.push_list(word_li))
  }

  /// Consumes a balanced parenthesis group starting at the current token.
  pub(crate) fn skip_balanced_paren(&mut self) -> Result<()> {
    self.expect_tag(Tag::LParen)?;
    let mut depth = 1u32;
    while depth > 0 {
      match self.tag() {
        Tag::Eof | Tag::Semicolon => return Err(self.unexpected()),
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        _ => {}
      }
      self.bump()?;
    }
    Ok(())
  }

  /// Parses a `RETURNING` list and its optional `WITH (OLD, NEW)` aliases.
  pub(crate) fn parse_returning(&mut self) -> Result<(NodeList, Option<Returning<'a>>)> {
    if !self.is_kw(word::RETURNING) {
      return Ok((NodeList::EMPTY, None));
    }
    let start = self.cur.span.start();
    self.bump()?;
    let mut returning = None;
    if self.eat_kw(word::WITH)? {
      self.expect_tag(Tag::LParen)?;
      let mut old_alias = None;
      let mut new_alias = None;
      loop {
        let option_pos = self.cur.span.start() as usize;
        if self.eat_word(word::OLD)? {
          if old_alias.is_some() {
            return Err(Error::semantic(
              self.src,
              option_pos,
              "OLD cannot be specified multiple times",
            ));
          }
          self.expect_kw(word::AS)?;
          old_alias = Some(self.parse_ident_any()?);
        } else if self.eat_word(word::NEW)? {
          if new_alias.is_some() {
            return Err(Error::semantic(
              self.src,
              option_pos,
              "NEW cannot be specified multiple times",
            ));
          }
          self.expect_kw(word::AS)?;
          new_alias = Some(self.parse_ident_any()?);
        } else {
          return Err(self.unexpected());
        }
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
      if old_alias.is_some() || new_alias.is_some() {
        let eff_old = old_alias.as_ref().map_or("old", Ident::as_str);
        let eff_new = new_alias.as_ref().map_or("new", Ident::as_str);
        if eff_old == eff_new {
          return Err(Error::semantic(
            self.src,
            start as usize,
            format!("table name \"{eff_old}\" specified more than once"),
          ));
        }
      }
      returning = Some(Returning {
        old_alias,
        new_alias,
        span: self.span_from(start),
      });
    }
    let target_li = self.parse_target_li()?;
    Ok((target_li, returning))
  }
}
