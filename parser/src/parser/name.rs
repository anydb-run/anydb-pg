use super::*;

impl<'a> Parser<'a> {
  /// Parses an identifier accepting every keyword.
  pub(crate) fn parse_ident_any(&mut self) -> Result<Ident<'a>> {
    self.parse_ident_where(|_| true)
  }

  /// Parses a dotted name accepting every keyword.
  pub(crate) fn parse_name_any(&mut self) -> Result<NodeList> {
    let mut part_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    let first = self.parse_ident_any()?;
    part_li.push(self.arena.push_ident(first));
    while self.eat_tag(Tag::Dot)? {
      let part = self.parse_ident_any()?;
      part_li.push(self.arena.push_ident(part));
    }
    Ok(self.arena.push_list(part_li))
  }

  /// Parses a dotted name and wraps it in a [`Node::Name`].
  pub(crate) fn parse_name_node(&mut self) -> Result<NodeId> {
    let start = self.cur.span.start();
    let part_li = self.parse_name()?;
    Ok(self.arena.push(Node::Name {
      part_li,
      span: self.span_from(start),
    }))
  }

  /// Consumes the current token when it is an unquoted word equal to `text`.
  pub(crate) fn eat_word(&mut self, text: &str) -> Result<bool> {
    let matches_word = match &self.cur.kind {
      TokenKind::Keyword { text: cur, .. } => *cur == text,
      TokenKind::Ident { name, quoted } => !*quoted && name.as_str() == text,
      _ => false,
    };
    if matches_word {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  /// Requires the current token to be the unquoted word `text`.
  pub(crate) fn expect_word(&mut self, text: &str) -> Result<()> {
    if self.eat_word(text)? {
      Ok(())
    } else {
      Err(self.unexpected())
    }
  }

  /// Whether the current token ends the statement.
  pub(crate) fn at_stmt_end(&self) -> bool {
    matches!(self.tag(), Tag::Semicolon | Tag::Eof)
  }

  /// Consumes tokens through the statement terminator without interpreting them.
  ///
  /// Parenthesis depth is tracked so rule bodies and other parenthesized
  /// statement lists keep their internal semicolons. Unbalanced input is
  /// rejected instead of being accepted as a truncated generic statement.
  pub(crate) fn skip_statement_tail(&mut self) -> Result<()> {
    let mut depth = 0u32;
    loop {
      match self.tag() {
        Tag::Eof if depth == 0 => return Ok(()),
        Tag::Eof => return Err(self.unexpected()),
        Tag::Semicolon if depth == 0 => return Ok(()),
        Tag::LParen | Tag::LBracket => depth += 1,
        Tag::RParen | Tag::RBracket if depth == 0 => return Err(self.unexpected()),
        Tag::RParen | Tag::RBracket => depth -= 1,
        _ => {}
      }
      self.bump()?;
    }
  }

  /// Parses a comma-separated list of dotted names into [`Node::Name`] nodes.
  pub(crate) fn parse_name_node_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      name_li.push(self.parse_name_node()?);
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(name_li))
  }

  /// Parses a comma-separated list of bare column names.
  pub(crate) fn parse_column_name_li(&mut self) -> Result<NodeList> {
    let mut name_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    loop {
      let _ = self.eat_word(word::PERIOD)?;
      let name = self.parse_ident()?;
      name_li.push(self.arena.push_ident(name));
      if self.eat_word(word::WITHOUT)? {
        self.expect_word(word::OVERLAPS)?;
      }
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(self.arena.push_list(name_li))
  }

  /// Parses `( column, ... )` when present.
  pub(crate) fn parse_paren_name_li(&mut self) -> Result<NodeList> {
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    let name_li = self.parse_column_name_li()?;
    self.expect_tag(Tag::RParen)?;
    Ok(name_li)
  }

  /// Pushes an identifier node for an interned keyword spelling.
  pub(crate) fn push_word_ident(&mut self, text: &'static str) -> NodeId {
    let span = Span(self.last_end, self.last_end);
    self.arena.push_ident(Ident {
      name: LocalHipStr::borrowed(text),
      quoted: false,
      span,
    })
  }

  /// Returns the current token as a borrowed word when it is a bare identifier.
  pub(crate) fn current_word(&self) -> Option<LocalHipStr<'a>> {
    match &self.cur.kind {
      TokenKind::Keyword { text, .. } => Some(LocalHipStr::borrowed(text)),
      TokenKind::Ident { name, quoted } if !*quoted => Some(name.clone()),
      _ => None,
    }
  }
}
