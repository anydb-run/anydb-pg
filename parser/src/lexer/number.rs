//! Numeric literal scanning.

use super::{Lexer, is_ident_start, trailing_junk};
use crate::{
  error::{Error, ErrorKind, Result},
  token::{NumKind, TokenKind},
};

impl<'a> Lexer<'a> {
  /// Scans a numeric literal, rejecting the junk suffixes PostgreSQL rejects.
  pub(super) fn scan_number(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let mut float = self.raw[start] == b'.';
    if let Some(base) = match (self.raw[start], self.byte(1)) {
      (b'0', Some(b'x' | b'X')) => Some((16, NumKind::Hex, "invalid hexadecimal integer")),
      (b'0', Some(b'o' | b'O')) => Some((8, NumKind::Oct, "invalid octal integer")),
      (b'0', Some(b'b' | b'B')) => Some((2, NumKind::Bin, "invalid binary integer")),
      _ => None,
    } {
      return self.scan_radix(start, base.0, base.1, base.2);
    }

    self.pos = start;
    if self.raw[start] == b'.' {
      self.pos += 1;
    }
    self.scan_dec_digit();
    if self.byte(0) == Some(b'.') && self.byte(1) != Some(b'.') {
      float = true;
      self.pos += 1;
      self.scan_dec_digit();
    }
    if matches!(self.byte(0), Some(b'e' | b'E')) {
      float = true;
      self.pos += 1;
      if matches!(self.byte(0), Some(b'+' | b'-')) {
        self.pos += 1;
      }
      if !self.byte(0).is_some_and(|b| b.is_ascii_digit()) {
        return Err(trailing_junk(self.src, start));
      }
      self.scan_dec_digit();
    }
    self.check_number_junk(start)?;
    Ok(TokenKind::Number {
      text: &self.src[start..self.pos],
      kind: if float { NumKind::Float } else { NumKind::Int },
    })
  }

  /// Scans a base-prefixed integer such as `0xFF_FF`.
  fn scan_radix(
    &mut self,
    start: usize,
    base: u32,
    kind: NumKind,
    message: &'static str,
  ) -> Result<TokenKind<'a>> {
    self.pos = start + 2;
    let valid = |b: u8| match base {
      16 => b.is_ascii_hexdigit(),
      8 => (b'0'..=b'7').contains(&b),
      _ => matches!(b, b'0' | b'1'),
    };
    let mut digit_count = 0usize;
    loop {
      match self.byte(0) {
        Some(b) if valid(b) => {
          digit_count += 1;
          self.pos += 1;
        }
        Some(b'_') if self.byte(1).is_some_and(valid) => self.pos += 1,
        _ => break,
      }
    }
    if digit_count == 0 {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::BadNumber,
        message.to_owned(),
      ));
    }
    self.check_number_junk(start)?;
    Ok(TokenKind::Number {
      text: &self.src[start..self.pos],
      kind,
    })
  }

  /// Consumes `(_?digit)*` starting with an optional dot.
  fn scan_dec_digit(&mut self) {
    loop {
      match self.byte(0) {
        Some(b) if b.is_ascii_digit() => self.pos += 1,
        Some(b'_') if self.byte(1).is_some_and(|n| n.is_ascii_digit()) => self.pos += 1,
        _ => break,
      }
    }
  }

  /// Rejects an identifier glued to a numeric literal.
  fn check_number_junk(&self, start: usize) -> Result<()> {
    // A digit right after a radix or float literal is trailing junk too:
    // `0b102`, `0o78` and `1.2e3.4` must not split into two tokens.
    if self
      .byte(0)
      .is_some_and(|b| is_ident_start(b) || b.is_ascii_digit())
    {
      return Err(trailing_junk(self.src, start));
    }
    Ok(())
  }
}
