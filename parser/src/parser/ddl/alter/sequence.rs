//! ALTER SEQUENCE and ALTER DEFAULT PRIVILEGES parsing.

use super::*;

impl<'a> Parser<'a> {
  /// Parses the body of `ALTER SEQUENCE` as structured option actions.
  pub(super) fn parse_alter_sequence(&mut self) -> Result<(AlterTable, bool)> {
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
    let mut action_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() {
      let action_start = self.cur.span.start();
      let (kind, detail) = self.parse_sequence_action()?;
      action_li.push(self.arena.push(Node::AlterAction(AlterAction {
        kind,
        name: NodeList::EMPTY,
        definition: None,
        detail,
        tail: String::new(),
        span: self.span_from(action_start),
      })));
      let _ = self.eat_tag(Tag::Comma)?;
    }
    Ok((
      AlterTable {
        name,
        action_li: self.arena.push_list(action_li),
        span: self.span_from(start),
      },
      if_exists,
    ))
  }

  /// Parses one structured `ALTER SEQUENCE` option.
  fn parse_sequence_action(&mut self) -> Result<(AlterActionKind, AlterActionDetail)> {
    if self.eat_word(word::OWNER)? {
      self.expect_kw(word::TO)?;
      return Ok((
        AlterActionKind::Owner,
        AlterActionDetail::Owner(self.parse_name_any()?),
      ));
    }
    if self.eat_word(word::INCREMENT)? {
      let _ = self.eat_kw(word::BY)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceIncrement(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::MINVALUE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceMinValue(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::MAXVALUE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceMaxValue(self.parse_expr()?),
      ));
    }
    if self.eat_kw(word::NO)? {
      if self.eat_word(word::MINVALUE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceNoMinValue,
        ));
      }
      if self.eat_word(word::MAXVALUE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceNoMaxValue,
        ));
      }
      self.expect_word(word::CYCLE)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCycle(false),
      ));
    }
    if self.eat_word(word::START)? {
      let _ = self.eat_kw(word::WITH)?;
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceStart(self.parse_expr()?),
      ));
    }
    if self.eat_word(word::CACHE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCache(self.parse_expr()?),
      ));
    }
    if self.eat_kw(word::CYCLE)? {
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceCycle(true),
      ));
    }
    if self.eat_word(word::RESTART)? {
      let value =
        if self.eat_kw(word::WITH)? || matches!(self.tag(), Tag::Number | Tag::Minus | Tag::Plus) {
          Some(self.parse_expr()?)
        } else {
          None
        };
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceRestart(value),
      ));
    }
    if self.eat_word(word::OWNED)? {
      self.expect_word(word::BY)?;
      if self.eat_kw(word::NONE)? {
        return Ok((
          AlterActionKind::Generic,
          AlterActionDetail::SequenceOwnedBy(None),
        ));
      }
      return Ok((
        AlterActionKind::Generic,
        AlterActionDetail::SequenceOwnedBy(Some(self.parse_name_any()?)),
      ));
    }
    if self.eat_kw(word::AS)? {
      let _ = self.parse_type_name()?;
      return Ok((AlterActionKind::Generic, AlterActionDetail::None));
    }
    Err(self.unexpected())
  }

  /// Parses `ALTER DEFAULT PRIVILEGES ...`.
  pub(super) fn parse_alter_default_privileges(&mut self) -> Result<AlterDefaultPrivileges> {
    let start = self.cur.span.start();
    self.bump()?;
    self.expect_word(word::PRIVILEGES)?;
    let mut owner_role = None;
    let mut schema = None;
    loop {
      if self.eat_kw(word::FOR)? {
        if !self.eat_word(word::ROLE)? {
          self.expect_kw(word::USER)?;
        }
        owner_role = Some(self.parse_name_any()?);
      } else if self.eat_kw(word::IN)? {
        self.expect_word(word::SCHEMA)?;
        schema = Some(self.parse_name_any()?);
      } else {
        break;
      }
    }
    let revoke = if self.eat_kw(word::GRANT)? {
      false
    } else {
      self.expect_kw(word::REVOKE)?;
      if self.eat_kw(word::GRANT)? {
        self.expect_kw(word::OPTION)?;
        self.expect_kw(word::FOR)?;
      }
      true
    };
    let mut privilege_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      let seg_start = self.cur.span.start();
      let mut words: Vec<String> = Vec::new();
      while !self.at_stmt_end() && !self.is_kw(word::ON) && self.tag() != Tag::Comma {
        if matches!(self.tag(), Tag::Ident | Tag::Keyword) {
          let ident = self.parse_ident_any()?;
          words.push(ident.name.as_str().to_owned());
        } else {
          self.bump()?;
        }
      }
      if !words.is_empty() {
        let joined = words.join(" ").to_ascii_lowercase();
        let span = self.span_from(seg_start);
        let ident = Ident {
          name: LocalHipStr::from(joined),
          quoted: false,
          span,
        };
        privilege_li.push(self.arena.push_ident(ident));
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_kw(word::ON)?;
    let object = if self.eat_word(word::TABLES)? {
      DefaultPrivilegeObject::Table
    } else if self.eat_word(word::SEQUENCES)? {
      DefaultPrivilegeObject::Sequence
    } else if self.eat_word(word::FUNCTIONS)? || self.eat_word(word::ROUTINES)? {
      DefaultPrivilegeObject::Routine
    } else {
      return Err(self.unexpected());
    };
    if revoke {
      self.expect_kw(word::FROM)?;
    } else {
      self.expect_kw(word::TO)?;
    }
    let mut grantee_li: SmallVec<[NodeId; 8]> = SmallVec::new();
    loop {
      if matches!(self.tag(), Tag::Ident | Tag::Keyword)
        && !(self.is_kw(word::WITH) || self.is_kw(word::CASCADE) || self.is_kw(word::RESTRICT))
      {
        let ident = self.parse_ident_any()?;
        grantee_li.push(self.arena.push_ident(ident));
      } else {
        break;
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    if self.eat_kw(word::WITH)? {
      self.expect_kw(word::GRANT)?;
      self.expect_kw(word::OPTION)?;
    } else if !self.eat_kw(word::CASCADE)? {
      let _ = self.eat_kw(word::RESTRICT)?;
    }
    if !self.at_stmt_end() {
      return Err(self.unexpected());
    }
    Ok(AlterDefaultPrivileges {
      owner_role,
      schema,
      revoke,
      privilege_li: self.arena.push_list(privilege_li),
      object,
      grantee_li: self.arena.push_list(grantee_li),
      span: self.span_from(start),
    })
  }
}
