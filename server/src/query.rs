//! Simple-query splitting and prepared-statement bookkeeping.
//!
//! A `SimpleQuery` may carry several statements. The splitter walks the
//! `anydb_pg_parser` lexer once, so semicolons inside quoted strings, dollar
//! quoted bodies, comments and escape strings never split a statement. Each
//! fragment keeps its byte offset so an engine diagnostic can report a position
//! relative to the original query text.

use anydb_base::Oid;
use anydb_pg_err::PgDiag;
use anydb_pg_parser::{Lexer, Tag, TokenKind};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::session::text::{contains_set_config, is_set_local, sql_syncs_guc};

/// One top-level statement of a simple query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fragment<'a> {
  /// Statement text without surrounding whitespace.
  pub text: &'a str,
  /// Number of characters before the fragment in the original query.
  pub char_base: u32,
}

/// Incremental byte-to-character cursor for statement offsets.
#[derive(Default)]
struct CharCursor {
  /// Byte offset already converted.
  off: usize,
  /// Characters before `off`.
  cnt: u32,
}

/// Incremental splitter of one simple-query string.
///
/// The protocol layer drives this one fragment at a time so a long batch never
/// pays a full upfront lex before the first statement receives its execution
/// budget. The lexer state is preserved between calls, so each byte of the
/// query is scanned once in increasing order.
pub struct SimpleSplitter<'a> {
  sql: &'a str,
  lexer: Lexer<'a>,
  start: usize,
  has_token: bool,
  cursor: CharCursor,
  done: bool,
}

impl<'a> SimpleSplitter<'a> {
  /// Starts splitting `sql` at the first top-level statement.
  #[must_use]
  pub fn new(sql: &'a str) -> Self {
    Self {
      sql,
      lexer: Lexer::new(sql),
      start: 0,
      has_token: false,
      cursor: CharCursor::default(),
      done: false,
    }
  }

  /// Returns the next non-empty statement fragment.
  ///
  /// # Errors
  ///
  /// Returns the lexer diagnostic when a quote, dollar delimiter or comment is
  /// not terminated, so the client sees PostgreSQL's `42601` instead of a
  /// truncated batch.
  pub fn next_fragment(&mut self) -> Result<Option<Fragment<'a>>, Box<PgDiag>> {
    if self.done {
      return Ok(None);
    }
    loop {
      let token = self.lexer.next_token().map_err(|err| {
        Box::new(
          PgDiag::new(err.sqlstate(), err.message.clone()).with_position(err.char_pos.max(1)),
        )
      })?;
      match token.tag() {
        Tag::Semicolon => {
          let end = token.span.start() as usize;
          let frag = make_fragment(self.sql, self.start, end, self.has_token, &mut self.cursor);
          self.has_token = false;
          self.start = token.span.end() as usize;
          if frag.is_some() {
            return Ok(frag);
          }
        }
        Tag::Eof => {
          self.done = true;
          return Ok(make_fragment(
            self.sql,
            self.start,
            self.sql.len(),
            self.has_token,
            &mut self.cursor,
          ));
        }
        _ => self.has_token = true,
      }
    }
  }
}

/// Builds one trimmed fragment and advances the character cursor.
fn make_fragment<'a>(
  sql: &'a str,
  start: usize,
  end: usize,
  has_token: bool,
  cursor: &mut CharCursor,
) -> Option<Fragment<'a>> {
  if !has_token {
    return None;
  }
  let raw = &sql[start..end];
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  let lead = raw.len() - raw.trim_start().len();
  let frag_start = start + lead;
  // Fragments are emitted in increasing byte order, so the character count is
  // advanced once per byte instead of rescanning the whole prefix.
  cursor.cnt = cursor
    .cnt
    .saturating_add(u32::try_from(sql[cursor.off..frag_start].chars().count()).unwrap_or(u32::MAX));
  cursor.off = frag_start;
  Some(Fragment {
    text: trimmed,
    char_base: cursor.cnt,
  })
}

/// One prepared statement remembered by the wire front end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepEntry {
  /// Original SQL text.
  pub sql: String,
  /// Parameter type OIDs supplied by `Parse`.
  pub param_oid_li: Vec<Oid>,
  /// Cached verdict: whether executing this statement can mutate session GUCs or timeouts.
  pub syncs_guc: bool,
  /// Cached verdict: whether this statement is `SET LOCAL`.
  pub is_set_local: bool,
}

impl PrepEntry {
  /// Builds a prepared statement entry with precomputed GUC and `SET LOCAL` flags.
  #[must_use]
  pub fn new(sql: String, param_oid_li: Vec<Oid>) -> Self {
    let syncs_guc = sql_syncs_guc(&sql) || contains_set_config(&sql);
    let is_set_local = syncs_guc && is_set_local(&sql);
    Self {
      sql,
      param_oid_li,
      syncs_guc,
      is_set_local,
    }
  }
}

/// Prepared statements of one session, keyed by the wire name.
pub type PrepTable = HashMap<LocalHipStr<'static>, PrepEntry>;

/// Shifts a diagnostic position so it points inside the full simple query.
#[must_use]
pub fn offset_diag(mut diag: PgDiag, char_base: u32) -> PgDiag {
  if let Some(position) = diag.position {
    diag.position = Some(position.saturating_add(char_base));
  }
  diag
}

/// Extracts the snapshot identifier of `SET TRANSACTION SNAPSHOT '<id>'`.
///
/// The engine executes the statement; the server recognizes it so the session
/// can associate the snapshot with the transaction boundary and reject a
/// statement outside a transaction block with PostgreSQL's `25001`.
#[must_use]
pub fn set_transaction_snapshot(sql: &str) -> Option<String> {
  let head = sql.trim_start();
  let bytes = head.as_bytes();
  if bytes.len() < 4 || !bytes[..3].eq_ignore_ascii_case(b"set") || !bytes[3].is_ascii_whitespace()
  {
    return None;
  }
  let mut lexer = Lexer::new(sql);
  for expected in ["set", "transaction", "snapshot"] {
    let token = lexer.next_token().ok()?;
    let matched = match &token.kind {
      TokenKind::Keyword { text, .. } => text.eq_ignore_ascii_case(expected),
      TokenKind::Ident { name, .. } => name.as_str().eq_ignore_ascii_case(expected),
      _ => return None,
    };
    if !matched {
      return None;
    }
  }
  let token = lexer.next_token().ok()?;
  match token.kind {
    TokenKind::String { value, .. } => Some(value.as_str().to_owned()),
    _ => None,
  }
}
