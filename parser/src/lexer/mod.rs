//! Single-pass PostgreSQL 19 lexical scanner.
//!
//! The scanner never backtracks: every byte is consumed exactly once. Keyword
//! recognition folds into a stack buffer and probes a compile-time `phf` map,
//! and string literals borrow the source unless escapes or continuation force
//! decoding.

use core::str;

use hipstr::LocalHipStr;
use memchr::{memchr, memchr2};
use smallvec::SmallVec;

use crate::{
  error::{Error, ErrorKind, Result},
  keyword::{self, word},
  span::Span,
  token::{StrKind, Token, TokenKind},
};

mod number;
mod string;

/// Maximum identifier raw including the terminating NUL, as in PostgreSQL.
const NAMEDATALEN: usize = 64;
/// Longest accepted identifier or operator body in raw.
const MAX_IDENT_LEN: usize = NAMEDATALEN - 1;

/// Characters that may form a multi-character user operator.
#[inline]
const fn is_op_char(b: u8) -> bool {
  matches!(
    b,
    b'~'
      | b'!'
      | b'@'
      | b'#'
      | b'^'
      | b'&'
      | b'|'
      | b'`'
      | b'?'
      | b'+'
      | b'-'
      | b'*'
      | b'/'
      | b'%'
      | b'<'
      | b'>'
      | b'='
  )
}

/// Whether `b` opens an unquoted identifier.
#[inline]
const fn is_ident_start(b: u8) -> bool {
  b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// Whether `b` continues an unquoted identifier.
#[inline]
const fn is_ident_cont(b: u8) -> bool {
  is_ident_start(b) || b.is_ascii_digit() || b == b'$'
}

/// ASCII hex value.
#[inline]
const fn hex_val(b: u8) -> Option<u32> {
  match b {
    b'0'..=b'9' => Some((b - b'0') as u32),
    b'a'..=b'f' => Some((b - b'a' + 10) as u32),
    b'A'..=b'F' => Some((b - b'A' + 10) as u32),
    _ => None,
  }
}

/// PostgreSQL scanner over one SQL string.
pub struct Lexer<'a> {
  src: &'a str,
  raw: &'a [u8],
  pos: usize,
  /// Whether `:` may introduce `:name`; false directly after an operand.
  named_param_ok: bool,
  /// Inside `[...]`, `:` is an array-slice separator.
  bracket_depth: u32,
}

impl<'a> Lexer<'a> {
  /// Token-context state that a parser rewind must restore.
  #[inline]
  pub(crate) fn state(&self) -> (bool, u32) {
    (self.named_param_ok, self.bracket_depth)
  }

  /// Restores the token-context state captured by [`Lexer::state`].
  #[inline]
  pub(crate) fn restore_state(&mut self, named_param_ok: bool, bracket_depth: u32) {
    self.named_param_ok = named_param_ok;
    self.bracket_depth = bracket_depth;
  }

  /// Creates a scanner over `src`.
  #[inline]
  pub const fn new(src: &'a str) -> Self {
    Self {
      src,
      raw: src.as_bytes(),
      pos: 0,
      named_param_ok: true,
      bracket_depth: 0,
    }
  }

  /// Creates a scanner positioned at byte offset `pos`.
  #[inline]
  pub(crate) const fn at(src: &'a str, pos: usize) -> Self {
    Self {
      src,
      raw: src.as_bytes(),
      pos,
      named_param_ok: true,
      bracket_depth: 0,
    }
  }

  /// Byte offset of the next unscanned token.
  #[inline]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Scans the next token, including the final [`TokenKind::Eof`].
  pub fn next_token(&mut self) -> Result<Token<'a>> {
    self.skip_trivia()?;
    let start = self.pos;
    let Some(b) = self.byte(0) else {
      return Ok(self.emit(TokenKind::Eof, start, start));
    };
    let kind = match b {
      b'\'' => self.scan_standard_string(start)?,
      b'"' => self.scan_quoted_ident(start)?,
      b'$' => self.scan_dollar(start)?,
      b':' => self.scan_colon()?,
      b'.' => {
        if self.byte(1) == Some(b'.') {
          self.pos += 2;
          TokenKind::DotDot
        } else if self.byte(1).is_some_and(|n| n.is_ascii_digit()) {
          self.scan_number(start)?
        } else {
          self.pos += 1;
          TokenKind::Dot
        }
      }
      b',' => self.single(TokenKind::Comma),
      b'(' => self.single(TokenKind::LParen),
      b')' => self.single(TokenKind::RParen),
      b'[' => self.single(TokenKind::LBracket),
      b']' => self.single(TokenKind::RBracket),
      b';' => self.single(TokenKind::Semicolon),
      b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'<' | b'>' | b'=' => self.scan_operator(start)?,
      b'E' | b'e' if self.byte(1) == Some(b'\'') => self.scan_escape_string(start)?,
      b'U' | b'u' if self.byte(1) == Some(b'&') && self.byte(2) == Some(b'\'') => {
        self.scan_unicode_string(start)?
      }
      b'U' | b'u' if self.byte(1) == Some(b'&') && self.byte(2) == Some(b'"') => {
        self.scan_unicode_ident(start)?
      }
      b'B' | b'b' if self.byte(1) == Some(b'\'') => {
        self.scan_bit_string(start, StrKind::Bit, "unterminated bit string literal")?
      }
      b'X' | b'x' if self.byte(1) == Some(b'\'') => self.scan_bit_string(
        start,
        StrKind::Hex,
        "unterminated hexadecimal string literal",
      )?,
      b'N' | b'n' if self.byte(1) == Some(b'\'') => {
        self.pos += 1;
        let info = keyword::lookup(word::NCHAR)
          .map(|(_, info)| info)
          .unwrap_or_else(|| keyword::KeywordInfo::new(keyword::KeywordCategory::ColName, true));
        TokenKind::Keyword {
          text: word::NCHAR,
          info,
        }
      }
      b'0'..=b'9' => self.scan_number(start)?,
      _ if is_ident_start(b) => self.scan_ident(start),
      _ if is_op_char(b) => self.scan_operator(start)?,
      _ => {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Syntax,
          format!(
            "unexpected character \"{}\"",
            self.src[start..].chars().next().unwrap_or('\0')
          ),
        ));
      }
    };
    Ok(self.emit(kind, start, self.pos))
  }

  /// Borrows the byte at `offset` from the current position.
  #[inline]
  fn byte(&self, offset: usize) -> Option<u8> {
    self.raw.get(self.pos + offset).copied()
  }

  /// Advances past one single-character token.
  #[inline]
  fn single(&mut self, kind: TokenKind<'a>) -> TokenKind<'a> {
    self.pos += 1;
    kind
  }

  /// Updates the context used to disambiguate `:name` from `:`.
  fn emit(&mut self, kind: TokenKind<'a>, start: usize, end: usize) -> Token<'a> {
    if matches!(kind, TokenKind::LBracket) {
      self.bracket_depth += 1;
    } else if matches!(kind, TokenKind::RBracket) {
      self.bracket_depth = self.bracket_depth.saturating_sub(1);
    }
    self.named_param_ok = match &kind {
      TokenKind::Ident { name, quoted } => !*quoted && name.as_str() == word::QUALIFY,
      TokenKind::Number { .. }
      | TokenKind::String { .. }
      | TokenKind::Param(_)
      | TokenKind::NamedParam(_)
      | TokenKind::RParen
      | TokenKind::RBracket => false,
      TokenKind::Keyword { text, .. } => {
        !matches!(*text, word::TRUE | word::FALSE | word::NULL | word::END)
      }
      _ => true,
    };
    Token {
      kind,
      span: Span(start as u32, end as u32),
    }
  }

  /// Skips whitespace, `--` comments and nested `/* ... */` comments.
  fn skip_trivia(&mut self) -> Result<()> {
    loop {
      let Some(b) = self.byte(0) else {
        return Ok(());
      };
      match b {
        b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => self.pos += 1,
        b'-' if self.byte(1) == Some(b'-') => {
          self.pos += 2;
          match memchr2(b'\n', b'\r', &self.raw[self.pos..]) {
            Some(at) => self.pos += at,
            None => self.pos = self.raw.len(),
          }
        }
        b'/' if self.byte(1) == Some(b'*') => self.skip_block_comment()?,
        _ => return Ok(()),
      }
    }
  }

  /// Skips a block comment, honouring PostgreSQL's nesting rule.
  fn skip_block_comment(&mut self) -> Result<()> {
    let start = self.pos;
    self.pos += 2;
    let mut depth = 1u32;
    while depth > 0 {
      let Some(at) = memchr2(b'*', b'/', &self.raw[self.pos..]) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated /* comment".to_owned(),
        ));
      };
      let at = self.pos + at;
      match (self.raw[at], self.raw.get(at + 1).copied()) {
        (b'*', Some(b'/')) => {
          depth -= 1;
          self.pos = at + 2;
        }
        (b'/', Some(b'*')) => {
          depth += 1;
          self.pos = at + 2;
        }
        _ => self.pos = at + 1,
      }
    }
    Ok(())
  }

  /// Scans an unquoted identifier or keyword.
  fn scan_ident(&mut self, start: usize) -> TokenKind<'a> {
    self.pos += 1;
    while self.byte(0).is_some_and(is_ident_cont) {
      self.pos += 1;
    }
    let raw = &self.src[start..self.pos];
    let upper = raw.as_bytes().iter().any(|b| b.is_ascii_uppercase());
    if upper {
      let mut buf: SmallVec<[u8; NAMEDATALEN]> =
        SmallVec::with_capacity(raw.len().min(NAMEDATALEN));
      buf.extend(raw.as_bytes().iter().map(|b| b.to_ascii_lowercase()));
      let folded = truncate_byte(&buf);
      if let Some((text, info)) = keyword::lookup(folded) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::from(folded.to_owned()),
        quoted: false,
      }
    } else {
      let name = truncate_byte(raw.as_bytes());
      if let Some((text, info)) = keyword::lookup(name) {
        return TokenKind::Keyword { text, info };
      }
      TokenKind::Ident {
        name: LocalHipStr::borrowed(name),
        quoted: false,
      }
    }
  }
}

impl<'a> Lexer<'a> {
  /// Scans `:`, `::`, `:=` or a `:name` named parameter.
  fn scan_colon(&mut self) -> Result<TokenKind<'a>> {
    match self.byte(1) {
      Some(b':') => {
        self.pos += 2;
        Ok(TokenKind::Typecast)
      }
      Some(b'=') => {
        self.pos += 2;
        Ok(TokenKind::ColonEquals)
      }
      Some(next) if self.named_param_ok && self.bracket_depth == 0 && is_ident_start(next) => {
        self.pos += 1;
        let name_start = self.pos;
        while self.byte(0).is_some_and(is_ident_cont) {
          self.pos += 1;
        }
        Ok(TokenKind::NamedParam(LocalHipStr::borrowed(
          &self.src[name_start..self.pos],
        )))
      }
      Some(quote @ (b'\'' | b'"')) if self.bracket_depth == 0 => {
        self.pos += 1;
        let name_start = self.pos + 1;
        let Some(at) = memchr(quote, &self.raw[name_start..]).map(|at| name_start + at) else {
          return Err(unterminated_string(self.src, self.pos - 1, quote));
        };
        self.pos = at + 1;
        Ok(TokenKind::NamedParam(LocalHipStr::borrowed(
          &self.src[name_start..at],
        )))
      }
      _ => {
        self.pos += 1;
        Ok(TokenKind::Colon)
      }
    }
  }
  /// Scans an operator run, stopping before an embedded comment start.
  fn scan_operator(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let mut run_end = start;
    while self.raw.get(run_end).is_some_and(|&b| is_op_char(b)) {
      run_end += 1;
    }
    let mut end = run_end;
    let mut at = start;
    while at + 1 < run_end {
      if (self.raw[at] == b'/' && self.raw[at + 1] == b'*')
        || (self.raw[at] == b'-' && self.raw[at + 1] == b'-')
      {
        end = at;
        break;
      }
      at += 1;
    }
    let mut width = end - start;
    if width > 1 && matches!(self.raw[end - 1], b'+' | b'-') {
      let qualified = self.raw[start..end - 1].iter().any(|&b| {
        matches!(
          b,
          b'~' | b'!' | b'@' | b'#' | b'^' | b'&' | b'|' | b'`' | b'?' | b'%'
        )
      });
      if !qualified {
        while width > 1 && matches!(self.raw[start + width - 1], b'+' | b'-') {
          width -= 1;
        }
        end = start + width;
      }
    }
    self.pos = end;
    if width == 1
      && let Some(kind) = self_char_token(self.raw[start])
    {
      return Ok(kind);
    }
    if width == 2 {
      match (self.raw[start], self.raw[start + 1]) {
        (b'=', b'>') => return Ok(TokenKind::EqualsGreater),
        (b'>', b'=') => return Ok(TokenKind::GreaterEquals),
        (b'<', b'=') => return Ok(TokenKind::LessEquals),
        (b'<', b'>') => return Ok(TokenKind::NotEquals),
        (b'!', b'=') => return Ok(TokenKind::NotEquals),
        _ => {}
      }
    }
    if width >= NAMEDATALEN {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Syntax,
        "operator too long".to_owned(),
      ));
    }
    Ok(TokenKind::Operator(&self.src[start..end]))
  }
}

/// Builds a `zero-length delimited identifier` error.
fn zero_ident(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::Syntax,
    "zero-length delimited identifier".to_owned(),
  )
}

/// Builds an unterminated-string error for the requested quote style.
fn unterminated_string(src: &str, pos: usize, quote: u8) -> Error {
  let message = if quote == b'"' {
    "unterminated quoted identifier"
  } else {
    "unterminated quoted string"
  };
  Error::new(src, pos, ErrorKind::Unterminated, message.to_owned())
}

/// Builds an `invalid Unicode surrogate pair` error.
fn invalid_surrogate(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadEscape,
    "invalid Unicode surrogate pair".to_owned(),
  )
}

/// Builds an `invalid Unicode escape` error.
fn invalid_unicode(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadEscape,
    "invalid Unicode escape".to_owned(),
  )
}

/// Builds a `trailing junk after numeric literal` error.
fn trailing_junk(src: &str, pos: usize) -> Error {
  Error::new(
    src,
    pos,
    ErrorKind::BadNumber,
    "trailing junk after numeric literal".to_owned(),
  )
}

/// Truncates at a UTF-8 boundary no longer than [`MAX_IDENT_LEN`].
fn truncate_byte(raw: &[u8]) -> &str {
  let mut end = raw.len().min(MAX_IDENT_LEN);
  while end > 0 && !is_char_boundary(raw, end) {
    end -= 1;
  }
  // SAFETY: the input is a valid UTF-8 slice and `end` was moved back onto a
  // character boundary, so the prefix is valid UTF-8.
  unsafe { str::from_utf8_unchecked(&raw[..end]) }
}

/// Truncates an owned string on a UTF-8 boundary.
fn truncate_owned(mut value: String) -> String {
  if value.len() > MAX_IDENT_LEN {
    let mut end = MAX_IDENT_LEN;
    while end > 0 && !value.is_char_boundary(end) {
      end -= 1;
    }
    value.truncate(end);
  }
  value
}

/// Whether `at` is a UTF-8 boundary in `raw`.
#[inline]
fn is_char_boundary(raw: &[u8], at: usize) -> bool {
  at == raw.len() || (raw[at] & 0b1100_0000) != 0b1000_0000
}

/// Maps a one-byte self character to its token kind.
#[inline]
fn self_char_token(b: u8) -> Option<TokenKind<'static>> {
  Some(match b {
    b',' => TokenKind::Comma,
    b'(' => TokenKind::LParen,
    b')' => TokenKind::RParen,
    b'[' => TokenKind::LBracket,
    b']' => TokenKind::RBracket,
    b'.' => TokenKind::Dot,
    b';' => TokenKind::Semicolon,
    b':' => TokenKind::Colon,
    b'+' => TokenKind::Plus,
    b'-' => TokenKind::Minus,
    b'*' => TokenKind::Star,
    b'/' => TokenKind::Slash,
    b'%' => TokenKind::Percent,
    b'^' => TokenKind::Caret,
    b'<' => TokenKind::Lt,
    b'>' => TokenKind::Gt,
    b'=' => TokenKind::Eq,
    _ => return None,
  })
}
