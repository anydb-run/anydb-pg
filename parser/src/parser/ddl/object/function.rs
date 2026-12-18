use super::*;

impl<'a> Parser<'a> {
  /// Parses `CREATE [OR REPLACE] FUNCTION|PROCEDURE`.
  pub(in super::super) fn parse_create_function(
    &mut self,
    or_replace: bool,
  ) -> Result<FunctionDef> {
    let start = self.cur.span.start();
    self.bump()?;
    let name = self.parse_name()?;
    let arg_li = self.parse_function_arg_li()?;
    let mut return_type = None;
    let mut returns_set = false;
    if self.eat_kw(word::RETURNS)? {
      if self.eat_word(word::TABLE)? {
        returns_set = true;
        if self.tag() == Tag::LParen {
          self.skip_balanced_paren()?;
        }
      } else {
        returns_set = self.eat_word(word::SETOF)?;
        return_type = Some(self.parse_type_name()?);
      }
    }
    let mut language = NodeList::EMPTY;
    let mut body = None;
    let mut link_symbol = None;
    let mut strict = false;
    let mut security_definer = false;
    let mut volatility = 2u8;
    let mut option_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    while !self.at_stmt_end() {
      if self.eat_word(word::LANGUAGE)? {
        language = if matches!(self.tag(), Tag::String) {
          let literal = self.parse_literal()?;
          self.arena.push_list([literal.node()])
        } else {
          self.parse_name_any()?
        };
      } else if self.eat_kw(word::AS)? {
        body = Some(self.parse_expr()?);
        if self.eat_tag(Tag::Comma)? {
          link_symbol = Some(self.parse_expr()?);
        }
      } else if self.eat_word(word::RETURN)? {
        body = Some(self.parse_expr()?);
      } else if self.is_kw(word::BEGIN) {
        self.skip_atomic_body()?;
      } else if self.tag() == Tag::LParen {
        option_li.extend(self.parse_paren_option_li()?);
      } else {
        let cur_kw = self.current_keyword();
        if let Some(definer) = self.parse_create_function_option()? {
          security_definer = definer;
        }
        match cur_kw {
          word::IMMUTABLE => volatility = 0,
          word::STABLE => volatility = 1,
          word::VOLATILE => volatility = 2,
          word::STRICT => strict = true,
          word::RETURNS => strict = true,
          word::CALLED => strict = false,
          _ => {}
        }
      }
    }
    Ok(FunctionDef {
      or_replace,
      name,
      arg_li,
      arg_list_present: true,
      owner: None,
      return_type,
      returns_set,
      language,
      body,
      link_symbol,
      strict,
      security_definer,
      volatility,
      option_li: self.arena.push_list(option_li),
      span: self.span_from(start),
    })
  }

  /// Validates one `CREATE FUNCTION` option that carries no AST node.
  ///
  /// Returns the `SECURITY DEFINER` flag when the option is a security clause
  /// so the caller records it on the function definition.
  fn parse_create_function_option(&mut self) -> Result<Option<bool>> {
    if matches!(
      self.current_keyword(),
      word::IMMUTABLE
        | word::STABLE
        | word::VOLATILE
        | word::STRICT
        | word::WINDOW
        | word::LEAKPROOF
    ) {
      self.bump()?;
      return Ok(None);
    }
    if self.eat_word(word::NOT)? {
      self.expect_word(word::LEAKPROOF)?;
      return Ok(None);
    }
    if self.eat_word(word::CALLED)? {
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(None);
    }
    if self.eat_word(word::RETURNS)? {
      self.expect_word(word::NULL)?;
      self.expect_kw(word::ON)?;
      self.expect_word(word::NULL)?;
      self.expect_word(word::INPUT)?;
      return Ok(None);
    }
    if self.eat_word("external")? {
      self.expect_kw(word::SECURITY)?;
      return self.expect_security_mode().map(Some);
    }
    if self.eat_kw(word::SECURITY)? {
      return self.expect_security_mode().map(Some);
    }
    if self.eat_word(word::PARALLEL)? {
      let _ = self.parse_ident_any()?;
      return Ok(None);
    }
    if self.eat_word(word::SUPPORT)? {
      let _ = self.parse_name()?;
      return Ok(None);
    }
    if self.eat_word(word::TRANSFORM)? {
      loop {
        self.expect_word(word::FOR)?;
        self.expect_kw(word::TYPE)?;
        let _ = self.parse_type_name()?;
        if !self.eat_tag(Tag::Comma)? {
          break;
        }
      }
      return Ok(None);
    }
    if self.eat_word(word::COST)? || self.eat_word(word::ROWS)? {
      let _ = self.parse_expr()?;
      return Ok(None);
    }
    if self.eat_kw(word::SET)? {
      let _ = self.parse_name_any()?;
      if self.eat_kw(word::FROM)? {
        self.expect_kw(word::CURRENT)?;
      } else {
        if !self.eat_kw(word::TO)? {
          let _ = self.eat_tag(Tag::Eq)?;
        }
        loop {
          let _ = self.parse_expr()?;
          if !self.eat_tag(Tag::Comma)? {
            break;
          }
        }
      }
      return Ok(None);
    }
    if self.eat_kw(word::RESET)? {
      let _ = self.parse_name_any()?;
      return Ok(None);
    }
    Err(self.unexpected())
  }

  /// Consumes the `DEFINER` or `INVOKER` word after `SECURITY`.
  fn expect_security_mode(&mut self) -> Result<bool> {
    if self.eat_word(word::DEFINER)? {
      Ok(true)
    } else {
      self.expect_word(word::INVOKER)?;
      Ok(false)
    }
  }

  /// Skips a SQL-standard `BEGIN ATOMIC ... END` body, including its inner
  /// semicolons and `CASE ... END` expressions.
  fn skip_atomic_body(&mut self) -> Result<()> {
    self.bump()?;
    let mut depth = 1u32;
    let mut paren_depth = 0u32;
    while depth > 0 {
      match self.tag() {
        Tag::Eof => return Err(self.unexpected()),
        Tag::LParen => {
          paren_depth += 1;
          self.bump()?;
        }
        Tag::RParen if paren_depth == 0 => return Err(self.unexpected()),
        Tag::RParen => {
          paren_depth -= 1;
          self.bump()?;
        }
        _ if self.is_kw(word::BEGIN) || self.is_kw(word::CASE) => {
          depth += 1;
          self.bump()?;
        }
        _ if self.is_kw(word::END) => {
          depth -= 1;
          self.bump()?;
        }
        _ => {
          self.bump()?;
        }
      }
    }
    if paren_depth != 0 {
      return Err(self.unexpected());
    }
    Ok(())
  }

  /// Parses a function argument list.
  fn parse_function_arg_li(&mut self) -> Result<NodeList> {
    let mut arg_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if !self.eat_tag(Tag::LParen)? {
      return Ok(NodeList::EMPTY);
    }
    if self.eat_tag(Tag::RParen)? {
      return Ok(NodeList::EMPTY);
    }
    loop {
      let start = self.cur.span.start();
      let mode = if self.eat_kw(word::IN)? {
        Some(self.ident_from_static(word::IN))
      } else if self.eat_word(word::OUT)? {
        Some(self.ident_from_static(word::OUT))
      } else if self.eat_word(word::INOUT)? {
        Some(self.ident_from_static(word::INOUT))
      } else if self.eat_kw(word::VARIADIC)? {
        Some(self.ident_from_static(word::VARIADIC))
      } else {
        None
      };
      let name = if matches!(self.tag(), Tag::Ident | Tag::Keyword)
        && self.is_followed_by_type()?
        && !self.starts_complete_type_name()?
      {
        Some(self.parse_ident_any()?)
      } else {
        None
      };
      let mode = if name.is_some() {
        if self.eat_kw(word::IN)? {
          Some(self.ident_from_static(word::IN))
        } else if self.eat_word(word::OUT)? {
          Some(self.ident_from_static(word::OUT))
        } else if self.eat_word(word::INOUT)? {
          Some(self.ident_from_static(word::INOUT))
        } else if self.eat_kw(word::VARIADIC)? {
          Some(self.ident_from_static(word::VARIADIC))
        } else {
          mode
        }
      } else {
        mode
      };
      let type_name = self.parse_type_name()?;
      let default = if self.eat_kw(word::DEFAULT)? || self.eat_tag(Tag::Eq)? {
        Some(self.parse_expr()?)
      } else {
        None
      };
      arg_li.push(self.arena.push(Node::FuncArg(FunctionArg {
        mode,
        name,
        type_name,
        default,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(arg_li))
  }

  /// Parses a routine signature argument list `( [IN|OUT|INOUT|VARIADIC] [name] type, ... )`.
  ///
  /// Used by `DROP FUNCTION` and `ALTER FUNCTION` signatures, where argument
  /// types are kept as AST type nodes and an unparseable type suffix falls back
  /// to an opaque unknown type name so resolution can report `42704`.
  pub(in super::super) fn parse_routine_arg_li(&mut self) -> Result<NodeList> {
    let mut arg_li: SmallVec<[NodeId; 4]> = SmallVec::new();
    if self.eat_tag(Tag::RParen)? {
      return Ok(self.arena.push_list(arg_li));
    }
    loop {
      let start = self.cur.span.start();
      let mode = if self.eat_kw(word::IN)? {
        Some(self.ident_from_static(word::IN))
      } else if self.eat_word(word::OUT)? {
        Some(self.ident_from_static(word::OUT))
      } else if self.eat_word(word::INOUT)? {
        Some(self.ident_from_static(word::INOUT))
      } else if self.eat_kw(word::VARIADIC)? {
        Some(self.ident_from_static(word::VARIADIC))
      } else {
        None
      };
      let name = if matches!(self.tag(), Tag::Ident | Tag::Keyword)
        && self.is_followed_by_type()?
        && !self.starts_complete_type_name()?
      {
        Some(self.parse_ident_any()?)
      } else {
        None
      };
      let mode = if name.is_some() {
        if self.eat_kw(word::IN)? {
          Some(self.ident_from_static(word::IN))
        } else if self.eat_word(word::OUT)? {
          Some(self.ident_from_static(word::OUT))
        } else if self.eat_word(word::INOUT)? {
          Some(self.ident_from_static(word::INOUT))
        } else if self.eat_kw(word::VARIADIC)? {
          Some(self.ident_from_static(word::VARIADIC))
        } else {
          mode
        }
      } else {
        mode
      };
      let type_name = self.parse_routine_arg_type_name()?;
      arg_li.push(self.arena.push(Node::FuncArg(FunctionArg {
        mode,
        name,
        type_name,
        default: None,
        span: self.span_from(start),
      })));
      if !self.eat_tag(Tag::Comma)? {
        break;
      }
    }
    self.expect_tag(Tag::RParen)?;
    Ok(self.arena.push_list(arg_li))
  }

  /// Whether the current token can be parsed as a complete type name followed
  /// by an argument delimiter, so a multi-word type is not split into a name
  /// and a shorter type.
  fn starts_complete_type_name(&mut self) -> Result<bool> {
    let save = self.snapshot();
    let complete = match self.parse_type_name() {
      Ok(_) => matches!(self.tag(), Tag::Comma | Tag::RParen),
      Err(error) if matches!(error.kind, ErrorKind::Limit) => return Err(error),
      Err(_) => false,
    };
    self.restore(save)?;
    Ok(complete)
  }

  /// Parses one routine signature type, preserving malformed suffix text as
  /// an opaque unknown type node.
  fn parse_routine_arg_type_name(&mut self) -> Result<NodeId> {
    let save = self.snapshot();
    match self.parse_type_name() {
      Ok(id) => Ok(id),
      Err(error) if matches!(error.kind, ErrorKind::Limit) => Err(error),
      Err(_) => {
        self.restore(save)?;
        let start = self.cur.span.start();
        let mut depth = 0_u32;
        while !self.at_stmt_end() {
          match self.tag() {
            Tag::Comma | Tag::RParen if depth == 0 => break,
            Tag::LParen => depth = depth.saturating_add(1),
            Tag::RParen => depth = depth.saturating_sub(1),
            _ => {}
          }
          self.bump()?;
        }
        let span = self.span_from(start);
        let raw = span.slice(self.src).trim();
        if raw.is_empty() {
          return Err(self.unexpected());
        }
        let ident = Ident {
          name: LocalHipStr::from(raw.to_owned()),
          quoted: false,
          span,
        };
        let ident_id = self.arena.push_ident(ident);
        let name = self.arena.push_list([ident_id]);
        Ok(self.push_type(name, NodeList::EMPTY, 0, span))
      }
    }
  }

  /// Whether the token after the current word starts a type rather than ending the argument.
  fn is_followed_by_type(&mut self) -> Result<bool> {
    let next = self.peek()?;
    Ok(match &next.kind {
      TokenKind::Ident { .. } => true,
      TokenKind::Keyword { text, .. } => !matches!(*text, word::DEFAULT | word::COLLATE),
      _ => false,
    })
  }
}
