//! Token cursor over the shared PostgreSQL scanner.
//!
//! PL/pgSQL reuses `db/pg/parser`'s scanner so keywords, string escapes and
//! dollar quoting behave exactly like the surrounding SQL. The cursor keeps a
//! three-token window, which is enough for `record.field := ...` and
//! `FOR i IN REVERSE 1..10`.

use core::mem;

use anydb_pg_parser::{
  Error as ParseError, ErrorKind as ParseErrorKind, Lexer, Span, Tag, Token, TokenKind,
};

use crate::error::{Error, Result};

/// A scanner with one token of history and two tokens of lookahead.
pub struct Cursor<'a> {
  src: &'a str,
  lexer: Lexer<'a>,
  cur: Token<'a>,
  next: Token<'a>,
  next2: Token<'a>,
}

impl<'a> Cursor<'a> {
  /// Creates a cursor positioned on the first token.
  pub fn new(src: &'a str) -> Result<Self> {
    let mut lexer = Lexer::new(src);
    let cur = lexer.next_token()?;
    let next = lexer.next_token()?;
    let next2 = lexer.next_token()?;
    Ok(Self {
      src,
      lexer,
      cur,
      next,
      next2,
    })
  }

  /// Current token.
  #[inline]
  pub fn cur(&self) -> &Token<'a> {
    &self.cur
  }

  /// Advances one token.
  pub fn bump(&mut self) -> Result<Token<'a>> {
    let current = mem::replace(&mut self.cur, self.next.clone());
    self.next = self.next2.clone();
    self.next2 = self.lexer.next_token()?;
    Ok(current)
  }

  /// Current token tag.
  #[inline]
  pub fn tag(&self) -> Tag {
    self.cur.tag()
  }

  /// First lookahead tag.
  #[inline]
  pub fn peek_tag(&self) -> Tag {
    self.next.tag()
  }

  /// Whether the scanner reached end of input.
  #[inline]
  pub fn eof(&self) -> bool {
    self.tag() == Tag::Eof
  }

  /// Source span of the current token.
  #[inline]
  pub fn span(&self) -> Span {
    self.cur.span
  }

  /// Source text of the current token.
  #[inline]
  pub fn text(&self) -> &'a str {
    self.cur.span.slice(self.src)
  }

  /// Identifier-shaped text of the current token.
  ///
  /// Keywords and identifiers both qualify; quoted identifiers are returned
  /// with their contents but [`Cursor::is_quoted`] stays true.
  pub fn word(&self) -> Option<&str> {
    match &self.cur.kind {
      TokenKind::Ident { name, .. } => Some(name.as_str()),
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    }
  }

  /// Word text of the second lookahead token.
  pub fn peek_word(&self) -> Option<&str> {
    match &self.next.kind {
      TokenKind::Ident { name, .. } => Some(name.as_str()),
      TokenKind::Keyword { text, .. } => Some(text),
      _ => None,
    }
  }

  /// Whether the current identifier was double-quoted.
  pub fn is_quoted(&self) -> bool {
    matches!(&self.cur.kind, TokenKind::Ident { quoted: true, .. })
  }

  /// Case-insensitive match against one keyword, ignoring quoted identifiers.
  pub fn is_word(&self, word: &str) -> bool {
    !self.is_quoted()
      && self
        .word()
        .is_some_and(|text| text.eq_ignore_ascii_case(word))
  }

  /// Consumes the current token when it matches `word`.
  pub fn eat_word(&mut self, word: &str) -> Result<bool> {
    if !self.is_word(word) {
      return Ok(false);
    }
    self.bump()?;
    Ok(true)
  }

  /// Requires `word` and advances.
  pub fn expect_word(&mut self, word: &str) -> Result<()> {
    if self.eat_word(word)? {
      Ok(())
    } else {
      Err(self.syntax(&format!("syntax error at or near \"{}\"", self.near())))
    }
  }

  /// Consumes the current token when it has `tag`.
  pub fn eat_tag(&mut self, tag: Tag) -> Result<bool> {
    if self.tag() != tag {
      return Ok(false);
    }
    self.bump()?;
    Ok(true)
  }

  /// Requires `tag` and advances.
  pub fn expect_tag(&mut self, tag: Tag) -> Result<()> {
    if self.eat_tag(tag)? {
      Ok(())
    } else {
      Err(self.syntax(&format!("syntax error at or near \"{}\"", self.near())))
    }
  }

  /// Requires an identifier-like token and returns its spelling.
  pub fn expect_ident(&mut self) -> Result<String> {
    let Some(word) = self.word() else {
      return Err(self.syntax(&format!("syntax error at or near \"{}\"", self.near())));
    };
    let name = word.to_owned();
    self.bump()?;
    Ok(name)
  }

  /// User-operator text of the current token.
  pub fn operator(&self) -> Option<&str> {
    match &self.cur.kind {
      TokenKind::Operator(text) => Some(text),
      _ => None,
    }
  }

  /// Current token text used by `syntax error at or near`.
  pub fn near(&self) -> &'a str {
    if self.eof() { "" } else { self.text() }
  }

  /// Builds a syntax error anchored at the current token.
  pub fn syntax(&self, message: &str) -> Error {
    Error::Parse(ParseError::new(
      self.src,
      self.span().start() as usize,
      ParseErrorKind::Syntax,
      message.to_owned(),
    ))
  }

  /// Original source text.
  #[inline]
  pub fn src(&self) -> &'a str {
    self.src
  }
}
