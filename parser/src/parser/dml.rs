//! Data-modification statements: INSERT, UPDATE, DELETE, MERGE and COPY.

use anydb_sql_ir::MergeMatch;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::Parser;
use crate::{
  ConflictAction, ConflictTarget, CopyDirection, CopyOption, CopyStmt, CopyTarget, CopyValue,
  DeleteStmt, Ident, InsertSource, InsertStmt, MergeAction, MergeSource, MergeStmt, MergeWhen,
  Node, NodeId, NodeList, OnConflict, Stmt, StmtId, UpdateStmt, WithClause,
  error::{Error, Result},
  keyword::word,
  token::{Tag, TokenKind},
};

impl<'a> Parser<'a> {
  /// Parses `INSERT`.
  pub(crate) fn parse_insert_stmt(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<StmtId> {
    self.expect_kw(word::INSERT)?;
    self.expect_kw(word::INTO)?;
    let relation = self.parse_name()?;
    let alias = self.parse_dml_alias()?;
    let query_source = self.tag() == Tag::LParen && self.peek_starts_query()?;
    let column_li = if query_source {
      NodeList::EMPTY
    } else {
      self.parse_insert_column_li()?
    };
    if self.eat_word(word::OVERRIDING)? {
      self.eat_word(word::SYSTEM)?;
      self.eat_word(word::USER)?;
      self.expect_word(word::VALUE)?;
    }
    let source = if self.eat_kw(word::DEFAULT)? {
      self.expect_kw(word::VALUES)?;
      InsertSource::DefaultValues
    } else if self.eat_kw(word::VALUES)? {
      InsertSource::Values(self.parse_value_row()?)
    } else {
      InsertSource::Query(self.parse_select_stmt_id()?)
    };
    let on_conflict = if self.is_kw(word::ON) {
      let begin = self.snapshot();
      let on_start = self.cur.span.start();
      self.bump()?;
      if self.eat_kw(word::CONFLICT)? {
        Some(self.parse_on_conflict(on_start)?)
      } else {
        self.restore(begin)?;
        None
      }
    } else {
      None
    };
    let (returning_li, returning) = self.parse_returning()?;
    self.check_on_conflict_select(&on_conflict, returning_li)?;
    Ok(self.arena.push_stmt(Stmt::Insert(Box::new(InsertStmt {
      with,
      relation,
      alias,
      column_li,
      source,
      on_conflict,
      returning_li,
      returning,
      span: self.span_from(start),
    }))))
  }

  /// Whether the token after the current `(` begins a query.
  ///
  /// `(VALUES (...))` is a parenthesized query, but `(values)` is a column
  /// named `values`, so only a following `(` confirms the query form.
  fn peek_starts_query(&mut self) -> Result<bool> {
    let token = self.peek()?;
    if matches!(
      &token.kind,
      TokenKind::Keyword {
        text: word::SELECT | word::WITH | word::TABLE,
        ..
      } | TokenKind::LParen
    ) {
      return Ok(true);
    }
    if !matches!(
      &token.kind,
      TokenKind::Keyword {
        text: word::VALUES,
        ..
      }
    ) {
      return Ok(false);
    }
    let begin = self.snapshot();
    self.bump()?;
    self.bump()?;
    let next_is_paren = self.tag() == Tag::LParen;
    self.restore(begin)?;
    Ok(next_is_paren)
  }

  /// Parses an `INSERT` column list, allowing subscripts and field selection.
  fn parse_insert_column_li(&mut self) -> Result<NodeList> {
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    let mut column_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::RParen)? {
      loop {
        column_li.push(self.parse_expr()?.node());
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.expect_tag(Tag::RParen)?;
    }
    Ok(self.arena.push_list(column_li))
  }

  /// Parses the body of `ON CONFLICT`, anchored at its `ON` keyword.
  fn parse_on_conflict(&mut self, start: u32) -> Result<OnConflict> {
    let target = if self.eat_kw(word::ON)? {
      self.expect_kw(word::CONSTRAINT)?;
      ConflictTarget::Constraint(self.parse_name()?)
    } else if self.tag() == Tag::LParen {
      ConflictTarget::Column(self.parse_index_elem_li()?)
    } else {
      ConflictTarget::None
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.expect_kw(word::DO_KW)?;
    let action = if self.eat_kw(word::NOTHING)? {
      ConflictAction::Nothing
    } else if self.eat_kw(word::SELECT)? {
      let lock_mode = if self.is_kw(word::FOR) {
        Some(self.parse_lock_strength()?)
      } else {
        None
      };
      ConflictAction::Select {
        lock_mode,
        where_clause: if self.eat_kw(word::WHERE)? {
          Some(self.parse_expr()?)
        } else {
          None
        },
      }
    } else {
      self.expect_kw(word::UPDATE)?;
      self.expect_kw(word::SET)?;
      let set_li = self.parse_assign_li()?;
      let where_clause = if self.eat_kw(word::WHERE)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      ConflictAction::Update {
        set_li,
        where_clause,
      }
    };
    Ok(OnConflict {
      target,
      where_clause,
      action,
      span: self.span_from(start),
    })
  }

  /// Applies the PostgreSQL 19 `ON CONFLICT DO SELECT` grammar gates.
  fn check_on_conflict_select(
    &self,
    on_conflict: &Option<OnConflict>,
    returning_li: NodeList,
  ) -> Result<()> {
    let Some(on_conflict) = on_conflict.as_ref() else {
      return Ok(());
    };
    if !matches!(&on_conflict.action, ConflictAction::Select { .. }) {
      return Ok(());
    }
    let pos = on_conflict.span.0 as usize;
    if returning_li.is_empty() {
      return Err(Error::semantic(
        self.src,
        pos,
        "ON CONFLICT DO SELECT requires a RETURNING clause",
      ));
    }
    if matches!(on_conflict.target, ConflictTarget::None) {
      return Err(Error::semantic(
        self.src,
        pos,
        "ON CONFLICT DO SELECT requires inference specification or constraint name",
      ));
    }
    Ok(())
  }

  /// Parses `UPDATE`.
  pub(crate) fn parse_update_stmt(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<StmtId> {
    self.expect_kw(word::UPDATE)?;
    self.eat_kw(word::ONLY)?;
    let relation = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let alias = self.parse_dml_alias()?;
    self.expect_kw(word::SET)?;
    let set_li = self.parse_assign_li()?;
    let from_li = if self.eat_kw(word::FROM)? {
      self.parse_from_list()?
    } else {
      NodeList::EMPTY
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let (returning_li, returning) = self.parse_returning()?;
    Ok(self.arena.push_stmt(Stmt::Update(Box::new(UpdateStmt {
      with,
      relation,
      alias,
      set_li,
      from_li,
      where_clause,
      returning_li,
      returning,
      span: self.span_from(start),
    }))))
  }

  /// Parses `DELETE`.
  pub(crate) fn parse_delete_stmt(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<StmtId> {
    self.expect_kw(word::DELETE)?;
    self.expect_kw(word::FROM)?;
    self.eat_kw(word::ONLY)?;
    let relation = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let alias = self.parse_dml_alias()?;
    let using_li = if self.eat_kw(word::USING)? {
      self.parse_from_list()?
    } else {
      NodeList::EMPTY
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let (returning_li, returning) = self.parse_returning()?;
    Ok(self.arena.push_stmt(Stmt::Delete(Box::new(DeleteStmt {
      with,
      relation,
      alias,
      using_li,
      where_clause,
      returning_li,
      returning,
      span: self.span_from(start),
    }))))
  }

  /// Parses `MERGE`.
  pub(crate) fn parse_merge_stmt(
    &mut self,
    with: Option<WithClause>,
    start: u32,
  ) -> Result<StmtId> {
    self.expect_kw(word::MERGE)?;
    self.expect_kw(word::INTO)?;
    self.eat_kw(word::ONLY)?;
    let target = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let target_alias = self.parse_dml_alias()?;
    self.expect_kw(word::USING)?;
    let source_item = self.parse_from_item();
    let source = MergeSource::Item(source_item?);
    let source_alias = None;
    self.expect_kw(word::ON)?;
    let on = self.parse_expr()?;
    let mut when_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while self.eat_kw(word::WHEN)? {
      when_li.push(self.parse_merge_when()?);
    }
    let (returning_li, returning) = self.parse_returning()?;
    let when_li = self.arena.push_list(when_li);
    Ok(self.arena.push_stmt(Stmt::Merge(Box::new(MergeStmt {
      with,
      target,
      target_alias,
      source,
      source_alias,
      on,
      when_li,
      returning_li,
      returning,
      span: self.span_from(start),
    }))))
  }

  /// Parses one `WHEN` clause of `MERGE`.
  fn parse_merge_when(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let matched = if self.eat_kw(word::MATCHED)? {
      MergeMatch::Matched
    } else {
      self.expect_kw(word::NOT)?;
      self.expect_kw(word::MATCHED)?;
      if self.eat_kw(word::BY)? {
        if self.eat_word(word::SOURCE)? {
          MergeMatch::NotMatchedBySource
        } else {
          self.expect_word(word::TARGET)?;
          MergeMatch::NotMatchedByTarget
        }
      } else {
        MergeMatch::NotMatchedByTarget
      }
    };
    let condition = if self.eat_kw(word::AND)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    self.expect_kw(word::THEN)?;
    let action = if self.eat_kw(word::DO_KW)? {
      self.expect_kw(word::NOTHING)?;
      MergeAction::DoNothing
    } else if self.eat_kw(word::UPDATE)? {
      self.expect_kw(word::SET)?;
      MergeAction::Update(self.parse_assign_li()?)
    } else if self.eat_kw(word::DELETE)? {
      MergeAction::Delete
    } else {
      self.expect_kw(word::INSERT)?;
      let column_li = self.parse_insert_column_li()?;
      if self.eat_word(word::OVERRIDING)? {
        self.eat_word(word::SYSTEM)?;
        self.eat_word(word::USER)?;
        self.expect_word(word::VALUE)?;
      }
      if self.eat_kw(word::DEFAULT)? {
        self.expect_kw(word::VALUES)?;
        MergeAction::Insert {
          column_li,
          value_li: NodeList::EMPTY,
          default_values: true,
        }
      } else {
        self.expect_kw(word::VALUES)?;
        self.expect_tag(Tag::LParen)?;
        let mut value_li: SmallVec<[NodeId; 8]> = SmallVec::new();
        if !self.eat_tag(Tag::RParen)? {
          loop {
            value_li.push(self.parse_value_expr()?.node());
            if !self.eat_tag(Tag::Comma)? {
              break;
            }
          }
          self.expect_tag(Tag::RParen)?;
        }
        MergeAction::Insert {
          column_li,
          value_li: self.arena.push_list(value_li),
          default_values: false,
        }
      }
    };
    Ok(self.arena.push(Node::MergeWhen(MergeWhen {
      matched,
      condition,
      action,
      span: self.span_from(start),
    })))
  }

  /// Parses `COPY`.
  pub(crate) fn parse_copy_stmt(&mut self, start: u32) -> Result<StmtId> {
    self.expect_kw(word::COPY)?;
    let legacy_binary = self.eat_word(word::BINARY)?;
    let mut relation = None;
    let mut query = None;
    let mut column_li = NodeList::EMPTY;
    if self.eat_tag(Tag::LParen)? {
      query = Some(self.parse_stmt()?);
      self.expect_tag(Tag::RParen)?;
    } else {
      relation = Some(self.parse_name()?);
      column_li = self.parse_paren_name_li()?;
    }
    let direction = if self.eat_kw(word::FROM)? {
      CopyDirection::From
    } else {
      self.expect_kw(word::TO)?;
      CopyDirection::To
    };
    let target = if self.eat_word(word::STDIN)? {
      CopyTarget::Stdin
    } else if self.eat_word(word::STDOUT)? {
      CopyTarget::Stdout
    } else if self.eat_word(word::PROGRAM)? {
      CopyTarget::Program(self.parse_expr()?)
    } else {
      CopyTarget::File(self.parse_expr()?)
    };
    let option_li = if self.is_kw(word::WHERE) {
      NodeList::EMPTY
    } else if self.eat_tag(Tag::LParen)? {
      let option_li = self.parse_copy_option_li(true)?;
      self.expect_tag(Tag::RParen)?;
      option_li
    } else {
      self.eat_kw(word::WITH)?;
      if self.tag() == Tag::LParen {
        self.bump()?;
        let option_li = self.parse_copy_option_li(true)?;
        self.expect_tag(Tag::RParen)?;
        option_li
      } else if self.at_stmt_end() {
        NodeList::EMPTY
      } else {
        self.parse_copy_option_li(false)?
      }
    };
    let where_clause = if self.eat_kw(word::WHERE)? {
      Some(self.parse_expr()?)
    } else {
      None
    };
    let option_li = if legacy_binary {
      let binary = self.arena.push(Node::CopyOption(CopyOption {
        name: Ident {
          name: LocalHipStr::borrowed("binary"),
          quoted: false,
          span: self.span_from(start),
        },
        value: None,
        span: self.span_from(start),
      }));
      let mut option_li_li: SmallVec<[NodeId; 5]> = SmallVec::new();
      option_li_li.push(binary);
      option_li_li.extend_from_slice(self.arena.list_slice(option_li));
      self.arena.push_list(option_li_li)
    } else {
      option_li
    };
    Ok(self.arena.push_stmt(Stmt::Copy(Box::new(CopyStmt {
      relation,
      query,
      column_li,
      direction,
      target,
      option_li,
      where_clause,
      span: self.span_from(start),
    }))))
  }

  /// Parses `COPY` options, comma-separated in parentheses or whitespace-separated.
  fn parse_copy_option_li(&mut self, parenthesized: bool) -> Result<NodeList> {
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      option_li.push(self.parse_copy_option(parenthesized)?);
      if parenthesized {
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      } else if self.at_stmt_end() {
        break;
      }
    }
    Ok(self.arena.push_list(option_li))
  }

  /// Parses one `COPY` option.
  fn parse_copy_option(&mut self, parenthesized: bool) -> Result<NodeId> {
    let start = self.cur.span.start();
    let name = self.parse_ident_any()?;
    let value = match &self.cur.kind {
      TokenKind::LParen => {
        self.bump()?;
        let column_li = self.parse_column_name_li()?;
        self.expect_tag(Tag::RParen)?;
        Some(CopyValue::Column(column_li))
      }
      TokenKind::String { value, .. } => {
        let value = value.clone();
        self.bump()?;
        Some(CopyValue::String(value))
      }
      TokenKind::Number { text, .. } => {
        let text = *text;
        self.bump()?;
        Some(CopyValue::Number(text))
      }
      TokenKind::Star => {
        self.bump()?;
        Some(CopyValue::Name(Ident {
          name: LocalHipStr::borrowed("*"),
          quoted: false,
          span: self.span_from(start),
        }))
      }
      TokenKind::Keyword {
        text: word::TRUE, ..
      } => {
        self.bump()?;
        Some(CopyValue::Bool(true))
      }
      TokenKind::Keyword {
        text: word::FALSE, ..
      } => {
        self.bump()?;
        Some(CopyValue::Bool(false))
      }
      TokenKind::Ident { .. } | TokenKind::Keyword { .. }
        if parenthesized
          && !self.matches_tag(Tag::Comma)
          && !self.matches_tag(Tag::RParen)
          && !self.at_stmt_end() =>
      {
        Some(CopyValue::Name(self.parse_ident_any()?))
      }
      _ => None,
    };
    Ok(self.arena.push(Node::CopyOption(CopyOption {
      name,
      value,
      span: self.span_from(start),
    })))
  }

  /// Whether the current token has `tag`.
  fn matches_tag(&self, tag: Tag) -> bool {
    self.tag() == tag
  }
}
