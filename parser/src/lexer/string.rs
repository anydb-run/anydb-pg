//! String, identifier, dollar-quote and escape scanning.

use core::str;

use hipstr::LocalHipStr;
use memchr::{memchr, memchr2};

use super::{
  Lexer, invalid_surrogate, invalid_unicode, is_ident_start, truncate_byte,
  truncate_owned, unterminated_string, zero_ident,
};
use crate::{
  error::{Error, ErrorKind, Result},
  token::{StrKind, TokenKind},
};

impl<'a> Lexer<'a> {
  /// Scans a `"..."` quoted identifier, including `""` escapes.
  pub(super) fn scan_quoted_ident(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = self.pos + 1;
    self.pos = content_start;
    let mut decoded: Option<String> = None;
    let mut chunk = content_start;
    loop {
      let Some(at) = memchr(b'"', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated quoted identifier".to_owned(),
        ));
      };
      if self.raw.get(at + 1) == Some(&b'"') {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        out.push('"');
        self.pos = at + 2;
        chunk = self.pos;
      } else {
        if let Some(mut out) = decoded {
          out.push_str(&self.src[chunk..at]);
          let name = truncate_owned(out);
          self.pos = at + 1;
          if name.is_empty() {
            return Err(zero_ident(self.src, start));
          }
          return Ok(TokenKind::Ident {
            name: LocalHipStr::from(name),
            quoted: true,
          });
        }
        let name = truncate_byte(&self.raw[content_start..at]);
        self.pos = at + 1;
        if name.is_empty() {
          return Err(zero_ident(self.src, start));
        }
        return Ok(TokenKind::Ident {
          name: LocalHipStr::borrowed(name),
          quoted: true,
        });
      }
    }
  }

  /// Scans `U&"..."` with `\XXXX` and `\+XXXXXX` escapes.
  pub(super) fn scan_unicode_ident(&mut self, start: usize) -> Result<TokenKind<'a>> {
    self.pos = start + 3;
    let content_start = self.pos;
    let mut name = String::new();
    loop {
      match self.next_unicode_char(content_start, b'"')? {
        Some(ch) => name.push(ch),
        None => {
          if name.is_empty() {
            return Err(zero_ident(self.src, start));
          }
          return Ok(TokenKind::Ident {
            name: LocalHipStr::from(truncate_owned(name)),
            quoted: true,
          });
        }
      }
    }
  }

  /// Scans `U&'...'` with Unicode escapes.
  pub(super) fn scan_unicode_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    self.pos = start + 3;
    let content_start = self.pos;
    let mut value = String::new();
    loop {
      match self.next_unicode_char(content_start, b'\'')? {
        Some(ch) => value.push(ch),
        None => {
          if let Some((at, true)) = self.try_string_continue(self.pos)
            && self.raw.get(at) == Some(&b'\'')
          {
            self.pos = at + 1;
            continue;
          }
          return Ok(TokenKind::String {
            value: LocalHipStr::from(value),
            kind: StrKind::Unicode,
          });
        }
      }
    }
  }

  /// Reads one character of a Unicode string/identifier.
  ///
  /// Returns `None` at the closing `quote`, with `self.pos` just past it.
  fn next_unicode_char(&mut self, token_start: usize, quote: u8) -> Result<Option<char>> {
    let Some(b) = self.byte(0) else {
      return Err(unterminated_string(self.src, token_start, quote));
    };
    if b == quote {
      if self.byte(1) == Some(quote) {
        self.pos += 2;
        return Ok(Some(quote as char));
      }
      self.pos += 1;
      return Ok(None);
    }
    if b != b'\\' {
      let ch = self.src[self.pos..].chars().next().unwrap_or('\0');
      self.pos += ch.len_utf8();
      return Ok(Some(ch));
    }
    if self.byte(1) == Some(b'\\') {
      self.pos += 2;
      return Ok(Some('\\'));
    }
    self.pos += 1;
    if self.byte(0) != Some(b'+') && self.byte(0).and_then(pg_bytea::hex_digit).is_none() {
      return Ok(Some('\\'));
    }
    let mut digit = 4;
    if self.byte(0) == Some(b'+') {
      digit = 6;
      self.pos += 1;
    }
    let mut value = 0u32;
    for _ in 0..digit {
      let Some(b) = self.byte(0) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      let Some(digit) = pg_bytea::hex_digit(b) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      value = value * 16 + u32::from(digit);
      self.pos += 1;
    }
    match char::from_u32(value) {
      Some(ch) => Ok(Some(ch)),
      None => Err(Error::new(
        self.src,
        token_start,
        ErrorKind::BadEscape,
        "invalid Unicode escape".to_owned(),
      )),
    }
  }

  /// Scans a standard `'...'` string, honouring `''` and newline continuation.
  pub(super) fn scan_standard_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = self.pos + 1;
    self.pos = content_start;
    let mut decoded: Option<String> = None;
    let mut chunk = content_start;
    loop {
      let Some(at) = memchr(b'\'', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(unterminated_string(self.src, start, b'\''));
      };
      if self.raw.get(at + 1) == Some(&b'\'') {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        out.push('\'');
        self.pos = at + 2;
        chunk = self.pos;
        continue;
      }
      if self.continues_after(at)? {
        let out = decoded.get_or_insert_with(String::new);
        out.push_str(&self.src[chunk..at]);
        chunk = self.pos;
        continue;
      }
      if let Some(mut out) = decoded {
        out.push_str(&self.src[chunk..at]);
        self.pos = at + 1;
        return Ok(TokenKind::String {
          value: LocalHipStr::from(out),
          kind: StrKind::Standard,
        });
      }
      self.pos = at + 1;
      return Ok(TokenKind::String {
        value: LocalHipStr::borrowed(&self.src[content_start..at]),
        kind: StrKind::Standard,
      });
    }
  }

  /// Scans `E'...'`, decoding backslash escapes.
  pub(super) fn scan_escape_string(&mut self, start: usize) -> Result<TokenKind<'a>> {
    let content_start = start + 2;
    if memchr(b'\\', &self.raw[content_start..]).is_none() {
      self.pos = start + 1;
      let kind = self.scan_standard_string(start)?;
      let TokenKind::String { value, .. } = kind else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Syntax,
          "expected a string literal".to_owned(),
        ));
      };
      return Ok(TokenKind::String {
        value,
        kind: StrKind::Escape,
      });
    }
    self.pos = content_start;
    let mut value = String::new();
    let mut pending = Vec::new();
    let mut chunk = self.pos;
    loop {
      let Some(at) = memchr2(b'\'', b'\\', &self.raw[self.pos..]).map(|at| self.pos + at) else {
        return Err(unterminated_string(self.src, start, b'\''));
      };
      match self.raw[at] {
        b'\'' => {
          if self.raw.get(at + 1) == Some(&b'\'') {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
            value.push('\'');
            self.pos = at + 2;
            chunk = self.pos;
          } else {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
            if self.continues_after(at)? {
              chunk = self.pos;
            } else {
              self.pos = at + 1;
              return Ok(TokenKind::String {
                value: LocalHipStr::from(value),
                kind: StrKind::Escape,
              });
            }
          }
        }
        _ => {
          // Only flush buffered bytes before literal text; adjacent byte
          // escapes must stay in one UTF-8 sequence.
          if chunk < at {
            self.flush_escape_bytes(&mut pending, &mut value, start)?;
            value.push_str(&self.src[chunk..at]);
          }
          self.pos = at;
          self.decode_escape(&mut value, &mut pending, start)?;
          chunk = self.pos;
        }
      }
    }
  }

  /// Decodes one backslash escape, leaving `self.pos` after it.
  ///
  /// Octal and `\x` escapes produce bytes: PostgreSQL concatenates adjacent
  /// byte escapes into one UTF-8 sequence, so they buffer until text or a
  /// codepoint escape flushes them.
  fn decode_escape(
    &mut self,
    out: &mut String,
    pending: &mut Vec<u8>,
    token_start: usize,
  ) -> Result<()> {
    self.pos += 1;
    let Some(b) = self.byte(0) else {
      return Err(unterminated_string(self.src, token_start, b'\''));
    };
    match b {
      b'b' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\u{0008}');
        self.pos += 1;
      }
      b'f' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\u{000c}');
        self.pos += 1;
      }
      b'n' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\n');
        self.pos += 1;
      }
      b'r' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\r');
        self.pos += 1;
      }
      b't' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push('\t');
        self.pos += 1;
      }
      b'\\' | b'\'' | b'"' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        out.push(b as char);
        self.pos += 1;
      }
      b'0'..=b'7' => {
        let mut value = 0u32;
        for _ in 0..3 {
          let Some(digit @ b'0'..=b'7') = self.byte(0) else {
            break;
          };
          value = value * 8 + (digit - b'0') as u32;
          self.pos += 1;
        }
        pending.push(value as u8);
      }
      b'x' => {
        // Only lower-case `\x` starts a hexadecimal byte escape.
        self.pos += 1;
        let mut value = 0u32;
        let mut count = 0;
        for _ in 0..2 {
          let Some(digit) = self.byte(0).and_then(pg_bytea::hex_digit) else {
            break;
          };
          value = value * 16 + u32::from(digit);
          self.pos += 1;
          count += 1;
        }
        if count == 0 {
          self.flush_escape_bytes(pending, out, token_start)?;
          out.push('x');
        } else {
          pending.push(value as u8);
        }
      }
      b'u' | b'U' => {
        self.flush_escape_bytes(pending, out, token_start)?;
        let digit = if b == b'u' { 4 } else { 8 };
        self.pos += 1;
        let value = self.read_escape_hex(digit, token_start)?;
        let codepoint = if (0xd800..=0xdbff).contains(&value) {
          if self.byte(0) != Some(b'\\') || !matches!(self.byte(1), Some(b'u' | b'U')) {
            return Err(invalid_surrogate(self.src, token_start));
          }
          let low_digit = if self.byte(1) == Some(b'u') { 4 } else { 8 };
          self.pos += 2;
          let low = self.read_escape_hex(low_digit, token_start)?;
          if !(0xdc00..=0xdfff).contains(&low) {
            return Err(invalid_surrogate(self.src, token_start));
          }
          0x1_0000 + ((value - 0xd800) << 10) + (low - 0xdc00)
        } else if (0xdc00..=0xdfff).contains(&value) {
          return Err(invalid_surrogate(self.src, token_start));
        } else {
          value
        };
        if codepoint == 0 {
          return Err(invalid_unicode(self.src, token_start));
        }
        match char::from_u32(codepoint) {
          Some(ch) => out.push(ch),
          None => return Err(invalid_unicode(self.src, token_start)),
        }
      }
      _ => {
        self.flush_escape_bytes(pending, out, token_start)?;
        let ch = self.src[self.pos..].chars().next().unwrap_or('\0');
        if ch == '\0' {
          return Err(invalid_unicode(self.src, token_start));
        }
        out.push(ch);
        self.pos += ch.len_utf8();
      }
    }
    Ok(())
  }

  /// Decodes buffered octal/hex bytes as UTF-8, rejecting NUL and invalid
  /// sequences.
  fn flush_escape_bytes(
    &self,
    pending: &mut Vec<u8>,
    out: &mut String,
    token_start: usize,
  ) -> Result<()> {
    if pending.is_empty() {
      return Ok(());
    }
    if pending.contains(&0) {
      pending.clear();
      return Err(invalid_unicode(self.src, token_start));
    }
    match str::from_utf8(pending) {
      Ok(text) => {
        out.push_str(text);
        pending.clear();
        Ok(())
      }
      Err(_) => {
        pending.clear();
        Err(invalid_unicode(self.src, token_start))
      }
    }
  }

  /// Reads exactly `digit` hexadecimal digits of an escape sequence.
  fn read_escape_hex(&mut self, digit: usize, token_start: usize) -> Result<u32> {
    let mut value = 0u32;
    for _ in 0..digit {
      let Some(digit) = self.byte(0).and_then(pg_bytea::hex_digit) else {
        return Err(invalid_unicode(self.src, token_start));
      };
      value = value * 16 + u32::from(digit);
      self.pos += 1;
    }
    Ok(value)
  }

  /// Scans a `B'...'` or `X'...'` bit-string literal.
  pub(super) fn scan_bit_string(
    &mut self,
    start: usize,
    kind: StrKind,
    message: &'static str,
  ) -> Result<TokenKind<'a>> {
    let content_start = start + 2;
    let Some(at) = memchr(b'\'', &self.raw[content_start..]).map(|at| content_start + at) else {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Unterminated,
        message.to_owned(),
      ));
    };
    self.pos = at + 1;
    Ok(TokenKind::String {
      value: LocalHipStr::borrowed(&self.src[content_start..at]),
      kind,
    })
  }

  /// Scans `$n` parameters and `$tag$...$tag$` dollar-quoted strings.
  pub(super) fn scan_dollar(&mut self, start: usize) -> Result<TokenKind<'a>> {
    if self.byte(1).is_some_and(|b| b.is_ascii_digit()) {
      self.pos += 1;
      let digit_start = self.pos;
      while self.byte(0).is_some_and(|b| b.is_ascii_digit()) {
        self.pos += 1;
      }
      if self.byte(0).is_some_and(is_ident_start) {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::BadNumber,
          "trailing junk after parameter".to_owned(),
        ));
      }
      let mut value = 0u64;
      for &digit in &self.raw[digit_start..self.pos] {
        value = value * 10 + u64::from(digit - b'0');
        if value > i32::MAX as u64 {
          return Err(Error::new(
            self.src,
            start,
            ErrorKind::BadNumber,
            "parameter number too large".to_owned(),
          ));
        }
      }
      return Ok(TokenKind::Param(value as u32));
    }

    let mut tag = start + 1;
    if self.raw.get(tag).is_some_and(|&b| is_ident_start(b)) {
      tag += 1;
      while self
        .raw
        .get(tag)
        .is_some_and(|&b| is_ident_start(b) || b.is_ascii_digit())
      {
        tag += 1;
      }
    }
    if self.raw.get(tag) != Some(&b'$') {
      return Err(Error::new(
        self.src,
        start,
        ErrorKind::Syntax,
        "syntax error at or near \"$\"".to_owned(),
      ));
    }
    let delim_end = tag + 1;
    let delim = &self.src[start..delim_end];
    let content_start = delim_end;
    let mut scan = content_start;
    loop {
      let Some(at) = memchr(b'$', &self.raw[scan..]).map(|at| scan + at) else {
        return Err(Error::new(
          self.src,
          start,
          ErrorKind::Unterminated,
          "unterminated dollar-quoted string".to_owned(),
        ));
      };
      if self.src[at..].starts_with(delim) {
        self.pos = at + delim.len();
        return Ok(TokenKind::String {
          value: LocalHipStr::borrowed(&self.src[content_start..at]),
          kind: StrKind::Standard,
        });
      }
      scan = at + 1;
    }
  }
  /// Skips whitespace after a closing quote and reports newline continuation.
  ///
  /// Leaves `self.pos` after the skipped trivia when a continuation applies,
  /// otherwise leaves it untouched.
  fn continues_after(&mut self, quote_at: usize) -> Result<bool> {
    let Some((at, newline)) = self.try_string_continue(quote_at + 1) else {
      return Ok(false);
    };
    if !newline || self.raw.get(at) != Some(&b'\'') {
      return Ok(false);
    }
    self.pos = at + 1;
    Ok(true)
  }

  /// Looks ahead for `whitespace-with-newline` after a quote.
  fn try_string_continue(&self, mut at: usize) -> Option<(usize, bool)> {
    let mut newline = false;
    loop {
      match self.raw.get(at).copied() {
        Some(b' ' | b'\t' | 0x0b | 0x0c) => at += 1,
        Some(b'\n' | b'\r') => {
          newline = true;
          at += 1;
        }
        Some(b'-') if self.raw.get(at + 1) == Some(&b'-') => {
          at += 2;
          match memchr2(b'\n', b'\r', &self.raw[at..]) {
            Some(skip) => at += skip,
            None => return Some((self.raw.len(), newline)),
          }
        }
        Some(b'/') if self.raw.get(at + 1) == Some(&b'*') => {
          let mut depth = 1u32;
          at += 2;
          while depth > 0 {
            let skip = memchr2(b'*', b'/', &self.raw[at..])?;
            at += skip;
            match (self.raw[at], self.raw.get(at + 1).copied()) {
              (b'*', Some(b'/')) => {
                depth -= 1;
                at += 2;
              }
              (b'/', Some(b'*')) => {
                depth += 1;
                at += 2;
              }
              _ => at += 1,
            }
          }
        }
        _ => return Some((at, newline)),
      }
    }
  }
}
