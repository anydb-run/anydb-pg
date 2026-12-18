//! Table elements, columns, constraints and CREATE INDEX.

use anydb_sql_ir::ReferentialAction;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  ColumnDef, Constraint, IndexDef, Node, NodeId, NodeList, RefMatch, TableConstraint,
  error::Result, keyword::word, token::Tag,
};

/// Referential clauses parsed from the tail of one `REFERENCES` target.
#[derive(Default)]
struct ReferenceSpec {
  /// Declared `MATCH` type, `None` when implicit (`MATCH SIMPLE`).
  match_type: Option<RefMatch>,
  /// `ON UPDATE` action, `None` when implicit (`NO ACTION`).
  on_update: Option<ReferentialAction>,
  /// `ON DELETE` action, `None` when implicit (`NO ACTION`).
  on_delete: Option<ReferentialAction>,
}

impl<'a> Parser<'a> {
  /// Parses the parenthesized element list of `CREATE TABLE`.
  pub(super) fn parse_table_element_li(
    &mut self,
    element_li: &mut SmallVec<[NodeId; 8]>,
  ) -> Result<()> {
    if self.eat_tag(Tag::RParen)? {
      return Ok(());
    }
    loop {
      if self.is_kw(word::LIKE) {
        self.bump()?;
        let _ = self.parse_name()?;
        while !self.at_stmt_end() && !matches!(self.tag(), Tag::Comma | Tag::RParen) {
          self.bump()?;
        }
      } else if self.starts_table_constraint() {
        let constraint = self.parse_table_constraint()?;
        element_li.push(constraint);
      } else {
        let column = self.parse_column_def()?;
        element_li.push(column);
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(())
  }

  /// Whether the current token starts a table constraint.
  pub(super) fn starts_table_constraint(&self) -> bool {
    matches!(
      self.current_keyword(),
      word::CONSTRAINT
        | word::PRIMARY
        | word::UNIQUE
        | word::CHECK
        | word::FOREIGN
        | word::EXCLUDE
        | word::NOT
        | word::NULL
    )
  }

  /// Parses a parenthesized `name [= value], ...` option list.
  pub(crate) fn parse_paren_option_li(&mut self) -> Result<SmallVec<[NodeId; 4]>> {
    self.expect_tag(Tag::LParen)?;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        option_li.push(self.parse_stmt_option()?);
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    Ok(option_li)
  }

  /// Parses one column definition.
  pub(super) fn parse_column_def(&mut self) -> Result<NodeId> {
    self.guard(|parser| parser.parse_column_def_inner())
  }

  /// Parses one column definition below the nesting-depth guard.
  fn parse_column_def_inner(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = self.parse_ident_any()?;
    let type_name = self.parse_type_name()?;
    let mut constraint_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() && !matches!(self.tag(), Tag::Comma | Tag::RParen) {
      let constraint_start = self.cur.span.start();
      let constraint = self.parse_column_constraint()?;
      constraint_li.push(self.arena.push(Node::Constraint {
        node: constraint,
        span: self.span_from(constraint_start),
      }));
    }
    let span = self.span_from(start);
    let constraint_li = self.arena.push_list(constraint_li);
    Ok(self.arena.push(Node::Column(ColumnDef {
      name,
      type_name,
      constraint_li,
      span,
    })))
  }

  /// Parses one column constraint.
  pub(super) fn parse_column_constraint(&mut self) -> Result<Constraint> {
    if self.eat_kw(word::CONSTRAINT)? {
      let _ = self.parse_ident_any()?;
    }
    if self.is_kw(word::NOT) && self.peek_is_kw(word::DEFERRABLE)? {
      self.bump()?;
      self.bump()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::STORAGE)? {
      let _ = self.parse_ident_any()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::COMPRESSION)? {
      let _ = self.parse_ident_any()?;
      return Ok(Constraint::Generic);
    }
    if self.eat_kw(word::NO)? {
      self.expect_word(word::INHERIT)?;
      return Ok(Constraint::Generic);
    }
    if self.eat_word(word::ENFORCED)? {
      return Ok(Constraint::Generic);
    }
    if self.eat_kw(word::NOT)? {
      self.expect_kw(word::NULL)?;
      return Ok(Constraint::NotNull);
    }
    if self.eat_kw(word::NULL)? {
      return Ok(Constraint::Null);
    }
    if self.eat_kw(word::DEFAULT)? {
      return Ok(Constraint::Default(self.parse_expr()?));
    }
    if self.eat_kw(word::PRIMARY)? {
      self.expect_kw(word::KEY)?;
      self.skip_index_param()?;
      return Ok(Constraint::PrimaryKey);
    }
    if self.eat_kw(word::UNIQUE)? {
      self.skip_unique_param()?;
      return Ok(Constraint::Unique);
    }
    if self.eat_kw(word::CHECK)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      self.skip_no_inherit()?;
      self.skip_constraint_attribute()?;
      return Ok(Constraint::Check(expr));
    }
    if self.eat_kw(word::REFERENCES)? {
      let table = self.parse_name()?;
      let column_li = self.parse_paren_name_li()?;
      let spec = self.parse_reference_option()?;
      return Ok(Constraint::References {
        table,
        column_li,
        match_type: spec.match_type,
        on_update: spec.on_update,
        on_delete: spec.on_delete,
      });
    }
    if self.eat_kw(word::GENERATED)? {
      return self.parse_generated();
    }
    if self.eat_kw(word::COLLATE)? {
      return Ok(Constraint::Collate(self.parse_name()?));
    }
    if self.eat_kw(word::DEFERRABLE)? {
      return Ok(Constraint::Generic);
    }
    if self.is_kw(word::INITIALLY) {
      self.bump()?;
      self.bump()?;
      return Ok(Constraint::Generic);
    }
    Err(self.unexpected())
  }

  /// Parses a `GENERATED ...` column constraint.
  fn parse_generated(&mut self) -> Result<Constraint> {
    let always = self.eat_kw(word::ALWAYS)?;
    if !always {
      self.eat_word(word::BY)?;
      self.eat_kw(word::DEFAULT)?;
    }
    self.expect_kw(word::AS)?;
    if self.eat_word(word::IDENTITY)? {
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      return Ok(Constraint::Identity { always });
    }
    self.expect_tag(Tag::LParen)?;
    let expr = self.parse_expr()?;
    self.expect_tag(Tag::RParen)?;
    let stored = if self.eat_word(word::STORED)? {
      Some(true)
    } else if self.eat_word(word::VIRTUAL)? {
      Some(false)
    } else {
      None
    };
    Ok(Constraint::Generated { expr, stored })
  }

  /// Skips `WITH (...)`, `INCLUDE (...)` and `USING INDEX ...` clauses.
  fn skip_index_param(&mut self) -> Result<()> {
    loop {
      if self.eat_word(word::WITH)? {
        if self.tag() == Tag::LParen {
          self.skip_balanced_paren()?;
        }
      } else if self.eat_word(word::INCLUDE)? {
        self.skip_balanced_paren()?;
      } else if self.eat_word(word::USING)? {
        self.expect_word(word::INDEX)?;
        if self.eat_word(word::TABLESPACE)? {
          let _ = self.parse_name_any()?;
        }
      } else {
        return Ok(());
      }
    }
  }

  /// Skips `NULLS [NOT] DISTINCT` and index parameters after `UNIQUE`.
  fn skip_unique_param(&mut self) -> Result<()> {
    if self.eat_word(word::NULLS)? {
      self.eat_word(word::NOT)?;
      self.expect_word(word::DISTINCT)?;
    }
    self.skip_index_param()
  }

  /// Parses the optional column name of a `NOT NULL` table constraint.
  fn parse_constraint_column(&mut self) -> Result<NodeList> {
    if self.at_stmt_end() || matches!(self.tag(), Tag::Comma | Tag::RParen) {
      return Ok(NodeList::EMPTY);
    }
    let start = self.cur.span.start();
    let part_li = self.parse_name()?;
    let span = self.span_from(start);
    let node = self.arena.push(Node::Name { part_li, span });
    Ok(self.arena.push_list([node]))
  }

  /// Skips `DEFERRABLE`, `NOT VALID`, `ENFORCED` and related attributes.
  fn skip_constraint_attribute(&mut self) -> Result<()> {
    loop {
      if self.eat_word(word::DEFERRABLE)? {
        continue;
      }
      if self.is_kw(word::INITIALLY) {
        self.bump()?;
        self.bump()?;
      } else if self.is_kw(word::NOT) {
        self.bump()?;
        if !self.eat_word(word::DEFERRABLE)? {
          self.eat_word(word::VALID)?;
          self.eat_word(word::ENFORCED)?;
        }
      } else if self.eat_word(word::ENFORCED)? {
        continue;
      } else if self.eat_kw(word::NO)? {
        let _ = self.eat_word(word::INHERIT)?;
      } else {
        return Ok(());
      }
    }
  }

  /// Skips `NO INHERIT` after a `CHECK` constraint.
  fn skip_no_inherit(&mut self) -> Result<()> {
    if self.eat_word(word::NO)? {
      self.expect_word(word::INHERIT)?;
    }
    Ok(())
  }

  /// Parses the referential clauses and attributes after a `REFERENCES`
  /// target. Unrecognized or repeated clauses error out instead of being
  /// dropped silently.
  fn parse_reference_option(&mut self) -> Result<ReferenceSpec> {
    let mut spec = ReferenceSpec::default();
    loop {
      if self.eat_kw(word::MATCH)? {
        if spec.match_type.is_some() {
          return Err(self.unexpected());
        }
        spec.match_type = Some(self.parse_ref_match()?);
      } else if self.eat_kw(word::ON)? {
        if self.eat_kw(word::UPDATE)? {
          if spec.on_update.is_some() {
            return Err(self.unexpected());
          }
          spec.on_update = Some(self.parse_ref_action()?);
        } else if self.eat_kw(word::DELETE)? {
          if spec.on_delete.is_some() {
            return Err(self.unexpected());
          }
          spec.on_delete = Some(self.parse_ref_action()?);
        } else {
          return Err(self.unexpected());
        }
      } else if self.eat_word(word::DEFERRABLE)? {
        continue;
      } else if self.is_kw(word::INITIALLY) {
        self.bump()?;
        if !self.eat_word(word::DEFERRED)? && !self.eat_word(word::IMMEDIATE)? {
          return Err(self.unexpected());
        }
      } else if self.is_kw(word::NOT) && self.peek_is_kw(word::DEFERRABLE)? {
        self.bump()?;
        self.bump()?;
      } else if self.is_kw(word::NOT) && self.peek_is_kw(word::VALID)? {
        // PostgreSQL accepts `NOT VALID` on a `REFERENCES` clause; the
        // catalog model has no carrier for it yet, so both tokens are
        // consumed but not stored (same policy as the `SET NULL (col_li)`
        // list).
        self.bump()?;
        self.bump()?;
      } else {
        return Ok(spec);
      }
    }
  }

  /// Parses `MATCH FULL`, `MATCH PARTIAL` or `MATCH SIMPLE`.
  fn parse_ref_match(&mut self) -> Result<RefMatch> {
    if self.eat_word(word::FULL)? {
      return Ok(RefMatch::Full);
    }
    if self.eat_word(word::PARTIAL)? {
      return Ok(RefMatch::Partial);
    }
    if self.eat_word(word::SIMPLE)? {
      return Ok(RefMatch::Simple);
    }
    Err(self.unexpected())
  }

  /// Parses one referential action after `ON UPDATE` or `ON DELETE`.
  fn parse_ref_action(&mut self) -> Result<ReferentialAction> {
    if self.eat_word(word::CASCADE)? {
      return Ok(ReferentialAction::Cascade);
    }
    if self.eat_word(word::RESTRICT)? {
      return Ok(ReferentialAction::Restrict);
    }
    if self.eat_kw(word::SET)? {
      let action = if self.eat_kw(word::NULL)? {
        ReferentialAction::SetNull
      } else if self.eat_kw(word::DEFAULT)? {
        ReferentialAction::SetDefault
      } else {
        return Err(self.unexpected());
      };
      // PostgreSQL 15 accepts an explicit column list after `SET NULL` or
      // `SET DEFAULT`; the catalog model has no carrier for it yet, so the
      // list is consumed but not stored.
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      return Ok(action);
    }
    if self.eat_kw(word::NO)? {
      self.expect_word(word::ACTION)?;
      return Ok(ReferentialAction::NoAction);
    }
    Err(self.unexpected())
  }

  /// Parses one table constraint.
  pub(super) fn parse_table_constraint(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = if self.eat_kw(word::CONSTRAINT)? {
      Some(self.parse_ident_any()?)
    } else {
      None
    };
    let mut column_li = NodeList::EMPTY;
    let constraint = if self.eat_kw(word::NOT)? {
      self.expect_kw(word::NULL)?;
      column_li = self.parse_constraint_column()?;
      self.skip_constraint_attribute()?;
      Constraint::NotNull
    } else if self.eat_kw(word::NULL)? {
      column_li = self.parse_constraint_column()?;
      self.skip_constraint_attribute()?;
      Constraint::Null
    } else if self.eat_kw(word::PRIMARY)? {
      self.expect_kw(word::KEY)?;
      column_li = self.parse_paren_name_li()?;
      self.skip_index_param()?;
      self.skip_constraint_attribute()?;
      Constraint::PrimaryKey
    } else if self.eat_kw(word::UNIQUE)? {
      if self.eat_word(word::NULLS)? {
        self.eat_word(word::NOT)?;
        self.expect_word(word::DISTINCT)?;
      }
      column_li = self.parse_paren_name_li()?;
      self.skip_index_param()?;
      self.skip_constraint_attribute()?;
      Constraint::Unique
    } else if self.eat_kw(word::CHECK)? {
      self.expect_tag(Tag::LParen)?;
      let expr = self.parse_expr()?;
      self.expect_tag(Tag::RParen)?;
      self.skip_no_inherit()?;
      self.skip_constraint_attribute()?;
      Constraint::Check(expr)
    } else if self.eat_kw(word::FOREIGN)? {
      self.expect_kw(word::KEY)?;
      column_li = self.parse_paren_name_li()?;
      self.expect_kw(word::REFERENCES)?;
      let table = self.parse_name()?;
      let ref_column_li = self.parse_paren_name_li()?;
      let spec = self.parse_reference_option()?;
      self.skip_constraint_attribute()?;
      Constraint::References {
        table,
        column_li: ref_column_li,
        match_type: spec.match_type,
        on_update: spec.on_update,
        on_delete: spec.on_delete,
      }
    } else if self.eat_word(word::EXCLUDE)? {
      if self.eat_word(word::USING)? {
        let _ = self.parse_name_any()?;
      }
      if self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_word(word::INCLUDE)? {
        self.skip_balanced_paren()?;
      }
      if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
        self.skip_balanced_paren()?;
      }
      if self.eat_kw(word::WHERE)? {
        let _ = self.parse_expr()?;
      }
      self.skip_constraint_attribute()?;
      Constraint::Generic
    } else {
      return Err(self.unexpected());
    };
    Ok(self.arena.push(Node::TableConstraint(TableConstraint {
      name,
      constraint,
      column_li,
      span: self.span_from(start),
    })))
  }

  /// Parses `CREATE INDEX`.
  pub(super) fn parse_create_index(&mut self, unique: bool) -> Result<IndexDef> {
    let start = self.cur.span.start();
    self.expect_word(word::INDEX)?;
    let concurrently = self.eat_word(word::CONCURRENTLY)?;
    let if_not_exists = self.eat_if_not_exists()?;
    let name = if self.is_kw(word::ON) {
      None
    } else {
      Some(self.parse_name_any()?)
    };
    self.expect_kw(word::ON)?;
    let only = self.eat_kw(word::ONLY)?;
    let table = self.parse_name()?;
    let method = if self.eat_kw(word::USING)? {
      self.parse_name_any()?
    } else {
      NodeList::EMPTY
    };
    let element_li = self.parse_index_elem_li()?;
    let nulls_not_distinct = if self.eat_word(word::NULLS)? {
      let not = self.eat_word(word::NOT)?;
      self.expect_word(word::DISTINCT)?;
      not
    } else {
      false
    };
    let include_li = if self.eat_word(word::INCLUDE)? {
      self.parse_paren_name_li()?
    } else {
      NodeList::EMPTY
    };
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_word(word::WITH)? && self.tag() == Tag::LParen {
      option_li.extend(self.parse_paren_option_li()?);
    }
    if self.eat_word(word::TABLESPACE)? {
      let _ = self.parse_name_any()?;
    }
    let where_clause = if self.eat_word(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    Ok(IndexDef {
      name,
      if_not_exists,
      table,
      only,
      unique,
      concurrently,
      nulls_not_distinct,
      method,
      element_li,
      include_li,
      where_clause,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }
}
