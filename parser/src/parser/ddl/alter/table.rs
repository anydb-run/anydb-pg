//! ALTER TABLE action parsing.

use super::*;

impl<'a> Parser<'a> {
  /// Parses the body of `ALTER TABLE` and index/view/sequence variants.
  pub(super) fn parse_alter_table(&mut self) -> Result<(AlterTable, bool)> {
    let start = self.cur.span.start();
    self.bump()?;
    let mut if_exists = false;
    if self.is_kw(word::IF) {
      self.bump()?;
      self.expect_word(word::EXISTS)?;
      if_exists = true;
    }
    self.eat_kw(word::ONLY)?;
    let name = self.parse_name()?;
    let _ = self.eat_tag(Tag::Star)?;
    let action_li = self.parse_alter_action_li()?;
    Ok((
      AlterTable {
        name,
        action_li,
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses comma-separated `ALTER TABLE` actions.
  fn parse_alter_action_li(&mut self) -> Result<NodeList> {
    let mut action_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      action_li.push(self.parse_alter_action()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(action_li))
  }

  /// Parses one `ALTER TABLE` action.
  fn parse_alter_action(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let (kind, name, definition, detail) = if self.eat_kw(word::ADD)? {
      if self.eat_kw(word::COLUMN)? {
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_kw(word::NOT)?;
          self.expect_word(word::EXISTS)?;
        }
        let definition = Some(self.parse_column_def()?);
        (
          AlterActionKind::AddColumn,
          NodeList::EMPTY,
          definition,
          AlterActionDetail::None,
        )
      } else if self.starts_table_constraint() {
        let name = NodeList::EMPTY;
        let definition = Some(self.parse_table_constraint()?);
        (
          AlterActionKind::AddConstraint,
          name,
          definition,
          AlterActionDetail::None,
        )
      } else if self.is_kw(word::VALUE) && self.peek_starts_enum_value()? {
        let detail = self.parse_add_enum_value()?;
        (AlterActionKind::Generic, NodeList::EMPTY, None, detail)
      } else {
        (
          AlterActionKind::Generic,
          NodeList::EMPTY,
          None,
          AlterActionDetail::None,
        )
      }
    } else if self.eat_kw(word::DROP)? {
      if self.eat_kw(word::CONSTRAINT)? {
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_word(word::EXISTS)?;
        }
        let ident = self.parse_ident_any()?;
        let node = self.arena.push_ident(ident);
        (
          AlterActionKind::DropConstraint,
          self.arena.push_list([node]),
          None,
          AlterActionDetail::None,
        )
      } else {
        self.eat_kw(word::COLUMN)?;
        if self.is_kw(word::IF) {
          self.bump()?;
          self.expect_word(word::EXISTS)?;
        }
        let ident = self.parse_ident_any()?;
        let node = self.arena.push_ident(ident);
        (
          AlterActionKind::DropColumn,
          self.arena.push_list([node]),
          None,
          AlterActionDetail::None,
        )
      }
    } else if self.eat_kw(word::ALTER)? {
      self.eat_kw(word::COLUMN)?;
      let node = self.parse_alter_column_name()?;
      let (definition, detail) = if self.eat_kw(word::TYPE)? {
        (Some(self.parse_type_name()?), AlterActionDetail::None)
      } else if self.eat_word(word::DATA)? {
        self.expect_word(word::TYPE)?;
        (Some(self.parse_type_name()?), AlterActionDetail::None)
      } else if self.is_kw(word::SET) && self.peek_is_kw(word::DEFAULT)? {
        self.bump()?;
        self.bump()?;
        let expr = self.parse_expr()?;
        (Some(expr.node()), AlterActionDetail::SetDefault(expr))
      } else {
        // Clause words after the column name stay in the tail; the markers
        // below classify them from the lookahead without consuming.
        let detail = if self.is_kw(word::SET) {
          if self.peek_is_kw(word::NOT)? {
            AlterActionDetail::SetNotNull
          } else {
            AlterActionDetail::None
          }
        } else if self.is_kw(word::DROP) {
          if self.peek_is_kw(word::DEFAULT)? {
            AlterActionDetail::DropDefault
          } else if self.peek_is_kw(word::NOT)? {
            AlterActionDetail::DropNotNull
          } else {
            AlterActionDetail::None
          }
        } else {
          AlterActionDetail::None
        };
        (None, detail)
      };
      (
        AlterActionKind::AlterColumn,
        self.arena.push_list([node]),
        definition,
        detail,
      )
    } else if self.eat_word(word::ENABLE)? {
      self.finish_enable_disable(true)?
    } else if self.eat_word(word::DISABLE)? {
      self.finish_enable_disable(false)?
    } else if self.eat_word(word::FORCE)? {
      self.finish_row_security(RlsToggle::Force)?
    } else if self.eat_kw(word::NO)? {
      // `NO FORCE ROW LEVEL SECURITY`; a bare `NO ROW ...` keeps its legacy
      // shape with no structured toggle.
      if self.eat_word(word::FORCE)? {
        self.finish_row_security(RlsToggle::NoForce)?
      } else {
        let kind = self.finish_bare_row_security()?;
        (kind, NodeList::EMPTY, None, AlterActionDetail::None)
      }
    } else if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      let role = self.parse_name_any()?;
      (
        AlterActionKind::Owner,
        NodeList::EMPTY,
        None,
        AlterActionDetail::Owner(role),
      )
    } else if self.eat_word("attach")? {
      self.expect_word(word::PARTITION)?;
      let child = self.parse_name_any()?;
      let bound = if self.is_kw(word::FOR) || self.is_kw(word::DEFAULT) {
        Some(self.parse_partition_bound()?)
      } else {
        None
      };
      (
        AlterActionKind::AttachPartition,
        NodeList::EMPTY,
        None,
        AlterActionDetail::AttachPartition { child, bound },
      )
    } else if self.eat_word("detach")? {
      self.expect_word(word::PARTITION)?;
      let child = self.parse_name_any()?;
      (
        AlterActionKind::DetachPartition,
        NodeList::EMPTY,
        None,
        AlterActionDetail::DetachPartition { child },
      )
    } else if self.eat_word(word::VALIDATE)? {
      self.expect_word(word::CONSTRAINT)?;
      let ident = self.parse_ident_any()?;
      let node = self.arena.push_ident(ident);
      (
        AlterActionKind::ValidateConstraint,
        self.arena.push_list([node]),
        None,
        AlterActionDetail::None,
      )
    } else if self.eat_word(word::RENAME)? {
      let detail = if self.is_kw(word::VALUE) {
        self.parse_rename_enum_value()?
      } else {
        AlterActionDetail::None
      };
      (AlterActionKind::Rename, NodeList::EMPTY, None, detail)
    } else if self.eat_kw(word::SET)? {
      (
        AlterActionKind::Set,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    } else if self.eat_kw(word::RESET)? {
      (
        AlterActionKind::Reset,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    } else {
      (
        AlterActionKind::Generic,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      )
    };
    let tail_start = self.cur.span.start() as usize;
    self.skip_action_tail()?;
    let tail = self
      .src
      .get(tail_start..self.last_end as usize)
      .unwrap_or("")
      .trim()
      .to_owned();
    Ok(self.arena.push(Node::AlterAction(AlterAction {
      kind,
      name,
      definition,
      detail,
      tail,
      span: self.span_from(start),
    })))
  }

  /// Completes `ENABLE`/`DISABLE` for `ROW LEVEL SECURITY` or `TRIGGER`.
  fn finish_enable_disable(&mut self, is_enable: bool) -> Result<AlterActionParts> {
    if self.eat_kw(word::ROW)? {
      self.expect_word(word::LEVEL)?;
      self.expect_word(word::SECURITY)?;
      return Ok((
        AlterActionKind::RowLevelSecurity,
        NodeList::EMPTY,
        None,
        AlterActionDetail::RowLevelSecurity(if is_enable {
          RlsToggle::Enable
        } else {
          RlsToggle::Disable
        }),
      ));
    }
    let trigger_enable = if is_enable {
      if self.eat_word(word::REPLICA)? {
        self.expect_word(word::TRIGGER)?;
        Some(TriggerEnable::Replica)
      } else if self.eat_word(word::ALWAYS)? {
        self.expect_word(word::TRIGGER)?;
        Some(TriggerEnable::Always)
      } else if self.eat_word(word::TRIGGER)? {
        Some(TriggerEnable::Origin)
      } else {
        None
      }
    } else if self.eat_word(word::TRIGGER)? {
      Some(TriggerEnable::Disabled)
    } else {
      None
    };
    if let Some(enable) = trigger_enable {
      let (name, target) = if self.eat_kw(word::ALL)? {
        (NodeList::EMPTY, TriggerTarget::All)
      } else if self.eat_kw(word::USER)? {
        (NodeList::EMPTY, TriggerTarget::User)
      } else {
        let ident = self.parse_ident_any()?;
        let node = self.arena.push_ident(ident);
        (self.arena.push_list([node]), TriggerTarget::Named)
      };
      return Ok((
        AlterActionKind::TriggerState,
        name,
        None,
        AlterActionDetail::TriggerState { enable, target },
      ));
    }
    Ok((
      AlterActionKind::TriggerState,
      NodeList::EMPTY,
      None,
      AlterActionDetail::None,
    ))
  }

  /// Completes a `FORCE ROW LEVEL SECURITY` or `NO FORCE ROW LEVEL SECURITY` sequence.
  fn finish_row_security(&mut self, toggle: RlsToggle) -> Result<AlterActionParts> {
    if self.eat_kw(word::ROW)? {
      self.expect_word(word::LEVEL)?;
      self.expect_word(word::SECURITY)?;
      Ok((
        AlterActionKind::RowLevelSecurity,
        NodeList::EMPTY,
        None,
        AlterActionDetail::RowLevelSecurity(toggle),
      ))
    } else {
      Ok((
        AlterActionKind::TriggerState,
        NodeList::EMPTY,
        None,
        AlterActionDetail::None,
      ))
    }
  }

  /// Completes a bare `NO ROW LEVEL SECURITY` sequence without a toggle.
  fn finish_bare_row_security(&mut self) -> Result<AlterActionKind> {
    if self.eat_kw(word::ROW)? {
      self.expect_word(word::LEVEL)?;
      self.expect_word(word::SECURITY)?;
      Ok(AlterActionKind::RowLevelSecurity)
    } else {
      Ok(AlterActionKind::TriggerState)
    }
  }

  /// Whether the token after a leading `VALUE` starts an enum label clause.
  ///
  /// A bare `ADD value ...` that names a column keeps the legacy tail shape.
  fn peek_starts_enum_value(&mut self) -> Result<bool> {
    let next = self.peek()?;
    Ok(matches!(
      &next.kind,
      TokenKind::String { .. } | TokenKind::Keyword { text: word::IF, .. }
    ))
  }

  /// Parses `ADD VALUE [IF NOT EXISTS] 'label' [BEFORE|AFTER 'anchor']`.
  fn parse_add_enum_value(&mut self) -> Result<AlterActionDetail> {
    self.bump()?;
    let mut if_not_exists = false;
    if self.is_kw(word::IF) {
      self.bump()?;
      let has_not = self.eat_kw(word::NOT)?;
      let has_exists = self.eat_word(word::EXISTS)?;
      if_not_exists = has_not && has_exists;
    }
    let label = self.string_literal_opt()?;
    let anchor = if self.eat_kw(word::BEFORE)? {
      Some(EnumAnchor {
        label: self.string_literal_opt()?,
        after: false,
      })
    } else if self.eat_kw(word::AFTER)? {
      Some(EnumAnchor {
        label: self.string_literal_opt()?,
        after: true,
      })
    } else {
      None
    };
    Ok(AlterActionDetail::AddEnumValue {
      if_not_exists,
      label,
      anchor,
    })
  }

  /// Parses `RENAME VALUE 'old' TO 'new'`.
  fn parse_rename_enum_value(&mut self) -> Result<AlterActionDetail> {
    self.bump()?;
    let old = self.string_literal_opt()?;
    let new = if self.eat_kw(word::TO)? {
      self.string_literal_opt()?
    } else {
      None
    };
    Ok(AlterActionDetail::RenameEnumValue { old, new })
  }

  /// Borrows the current token as a string literal when it is one.
  fn string_literal_opt(&mut self) -> Result<Option<ExprAstId>> {
    if matches!(self.tag(), Tag::String) {
      Ok(Some(self.parse_literal()?))
    } else {
      Ok(None)
    }
  }

  /// Parses a column name or ordinal position in an `ALTER` action.
  fn parse_alter_column_name(&mut self) -> Result<NodeId> {
    if matches!(self.tag(), Tag::Number) {
      let expr = self.parse_literal()?;
      return Ok(expr.node());
    }
    let ident = self.parse_ident_any()?;
    Ok(self.arena.push_ident(ident))
  }

  /// Skips the remainder of one comma-separated action.
  fn skip_action_tail(&mut self) -> Result<()> {
    let mut depth = 0u32;
    while !self.at_stmt_end() {
      match self.tag() {
        Tag::Comma if depth == 0 => return Ok(()),
        Tag::LParen | Tag::LBracket => depth += 1,
        Tag::RParen | Tag::RBracket => depth = depth.saturating_sub(1),
        _ => {}
      }
      self.bump()?;
    }
    Ok(())
  }
}
