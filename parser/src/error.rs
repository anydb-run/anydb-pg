//! Lexer and parser diagnostics with PostgreSQL-style positions.

use core::result;

use anydb_base::{PgDiag, SQLSTATE_STATEMENT_TOO_COMPLEX};
use anydb_pg_err::{SQLSTATE_INVALID_ESCAPE_SEQUENCE, SQLSTATE_SYNTAX_ERROR};
use thiserror::Error;

use crate::span::Span;

/// Result alias carrying [`struct@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Broad diagnostic class, used to pick the SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
  /// Input does not match the grammar.
  Syntax,
  /// A quote, comment or dollar delimiter is not closed.
  Unterminated,
  /// A numeric or positional-parameter literal is malformed.
  BadNumber,
  /// An escape sequence is malformed.
  BadEscape,
  /// A parser limit such as nesting depth was exceeded.
  Limit,
}

/// One lexical or syntactic failure anchored at a byte offset.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message} at line {line}, column {column}")]
pub struct Error {
  /// Diagnostic class.
  pub kind: ErrorKind,
  /// PostgreSQL-style primary message.
  pub message: String,
  /// One-based line number.
  pub line: u32,
  /// One-based character column on that line.
  pub column: u32,
  /// Zero-based byte offset into the source.
  pub pos: u32,
  /// One-based character offset from the start of the source.
  pub char_pos: u32,
}

impl Error {
  /// Builds an error from a byte offset, computing line and column.
  pub fn new(src: &str, pos: usize, kind: ErrorKind, message: String) -> Self {
    let (line, column, char_pos) = line_col(src, pos);
    Self {
      kind,
      message,
      line,
      column,
      pos: pos as u32,
      char_pos,
    }
  }

  /// `syntax error at or near "..."`.
  pub fn syntax(src: &str, span: Span, near: &str) -> Self {
    let message = if near.is_empty() {
      "syntax error at end of input".to_owned()
    } else {
      format!("syntax error at or near \"{near}\"")
    };
    Self::new(src, span.0 as usize, ErrorKind::Syntax, message)
  }

  /// `syntax error at end of input`.
  pub fn unexpected_end(src: &str) -> Self {
    Self::new(
      src,
      src.len(),
      ErrorKind::Syntax,
      "syntax error at end of input".to_owned(),
    )
  }

  /// Rejects input beyond the `u32` span limit.
  pub fn too_large(src: &str) -> Self {
    Self::new(
      src,
      0,
      ErrorKind::Limit,
      "statement exceeds 4 GiB".to_owned(),
    )
  }

  /// Nesting depth guard tripped.
  pub fn depth(src: &str, pos: usize) -> Self {
    Self::new(
      src,
      pos,
      ErrorKind::Limit,
      "stack depth limit exceeded".to_owned(),
    )
  }

  /// The arena node or link budget was exceeded.
  pub fn budget(src: &str, pos: usize) -> Self {
    Self::new(
      src,
      pos,
      ErrorKind::Limit,
      "statement is too complex: parse budget exceeded".to_owned(),
    )
  }

  /// Builds a grammar-level rejection whose SQLSTATE is `42601`.
  pub fn semantic(src: &str, pos: usize, message: impl Into<String>) -> Self {
    Self::new(src, pos, ErrorKind::Syntax, message.into())
  }

  /// PostgreSQL SQLSTATE for this diagnostic.
  pub const fn sqlstate(&self) -> &'static str {
    match self.kind {
      ErrorKind::Limit => SQLSTATE_STATEMENT_TOO_COMPLEX,
      ErrorKind::BadEscape => SQLSTATE_INVALID_ESCAPE_SEQUENCE,
      _ => SQLSTATE_SYNTAX_ERROR,
    }
  }

  /// PostgreSQL v3 diagnostic anchored at the failing character.
  pub fn to_pg_diag(&self) -> PgDiag {
    PgDiag::new(self.sqlstate(), self.message.clone()).with_position(self.char_pos)
  }
}

/// One-based line, character column and absolute character offset of a byte
/// offset.
fn line_col(src: &str, pos: usize) -> (u32, u32, u32) {
  let prefix = &src[..pos];
  let line = prefix.bytes().filter(|&b| b == b'\n').count() as u32 + 1;
  let line_start = prefix.rfind('\n').map_or(0, |at| at + 1);
  let char_cnt = prefix.chars().count() as u32;
  let column = prefix[line_start..].chars().count() as u32 + 1;
  (line, column, char_cnt + 1)
}
