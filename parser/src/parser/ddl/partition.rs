//! Partition declaration, bound and attach clause parsing.

use smallvec::SmallVec;

use super::Parser;
use crate::{
  ExprAstId, NodeId, NodeList, PartitionBound, PartitionBy, PartitionOf, error::Result,
  keyword::word, token::Tag,
};

impl<'a> Parser<'a> {
  /// Parses `PARTITION BY strategy (keys) [PARTITIONS n]`.
  pub(super) fn parse_partition_by_clause(&mut self) -> Result<PartitionBy> {
    let start = self.cur.span.start();
    self.expect_word(word::PARTITION)?;
    self.expect_word(word::BY)?;
    let strategy = self.parse_ident_any()?;
    let strategy_node = self.arena.push_ident(strategy);
    let strategy = self.arena.push_list([strategy_node]);
    self.expect_tag(Tag::LParen)?;
    let mut key_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        key_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    let modulus = if self.eat_word("partitions")? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(PartitionBy {
      strategy,
      key_li: self.arena.push_list(key_li),
      modulus,
      span: self.span_from(start),
    })
  }

  /// Parses `PARTITION OF parent [(cols)] bound [PARTITION BY ...]`.
  pub(super) fn parse_partition_of_clause(&mut self) -> Result<PartitionOf> {
    let start = self.cur.span.start();
    self.expect_word(word::PARTITION)?;
    self.expect_word(word::OF)?;
    let parent = self.parse_name_any()?;
    if self.tag() == Tag::LParen {
      self.skip_balanced_paren()?;
    }
    let bound = self.parse_partition_bound()?;
    let subpartition = if self.is_kw(word::PARTITION) && self.peek_is_word(word::BY)? {
      Some(self.parse_partition_by_clause()?)
    } else {
      None
    };
    Ok(PartitionOf {
      parent,
      bound,
      subpartition,
      span: self.span_from(start),
    })
  }

  /// Parses `DEFAULT` or `FOR VALUES ...`.
  pub(super) fn parse_partition_bound(&mut self) -> Result<PartitionBound> {
    if self.eat_word(word::DEFAULT)? {
      return Ok(PartitionBound::Default);
    }
    self.expect_word(word::FOR)?;
    self.expect_word(word::VALUES)?;
    if self.eat_word(word::IN)? {
      self.expect_tag(Tag::LParen)?;
      let mut value_li: SmallVec<[NodeId; 4]> = SmallVec::new();
      if !self.eat_tag(Tag::RParen)? {
        loop {
          value_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      return Ok(PartitionBound::List {
        value_li: self.arena.push_list(value_li),
      });
    }
    if self.eat_word(word::FROM)? {
      let lower_li = self.parse_partition_range_bound()?;
      self.expect_word(word::TO)?;
      let upper_li = self.parse_partition_range_bound()?;
      return Ok(PartitionBound::Range { lower_li, upper_li });
    }
    if self.eat_word(word::WITH)? {
      self.expect_tag(Tag::LParen)?;
      let mut modulus = None;
      let mut remainder = None;
      if !self.eat_tag(Tag::RParen)? {
        loop {
          if self.eat_word("modulus")? {
            modulus = self.parse_partition_bound_opt_expr()?;
          } else if self.eat_word("remainder")? {
            remainder = self.parse_partition_bound_opt_expr()?;
          } else {
            return Err(self.unexpected());
          }
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
      return Ok(PartitionBound::Hash { modulus, remainder });
    }
    Err(self.unexpected())
  }

  /// Parses one parenthesized or bare range bound value list.
  fn parse_partition_range_bound(&mut self) -> Result<NodeList> {
    let mut value_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::LParen)? {
      if !self.eat_tag(Tag::RParen)? {
        loop {
          value_li.push(self.parse_expr()?.node());
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
        self.expect_tag(Tag::RParen)?;
      }
    } else {
      value_li.push(self.parse_expr()?.node());
    }
    Ok(self.arena.push_list(value_li))
  }

  /// Parses a hash bound option value when one follows.
  fn parse_partition_bound_opt_expr(&mut self) -> Result<Option<ExprAstId>> {
    if self.at_stmt_end() || matches!(self.tag(), Tag::Comma | Tag::RParen) {
      return Ok(None);
    }
    Ok(Some(self.parse_expr()?))
  }
}
