//! SQL text scanning and AST/lexer option parsing shared by database and role DDL.

use anydb_base::TimeoutKind;
use anydb_pg_err::SQLSTATE_SYNTAX_ERROR;
use anydb_pg_parser::{AstArena, Lexer, RoleDef, Token, TokenKind};
use anydb_pg_proto::{PgResult, pg_error};

use crate::sql::util::parse_duration_ms;

/// Parsed attributes and defaults from a [`RoleDef`] AST node.
#[derive(Default)]
pub(super) struct RoleOptSpec {
  pub is_user: bool,
  pub superuser: Option<bool>,
  pub can_create_db: Option<bool>,
  pub can_create_role: Option<bool>,
  pub can_login: Option<bool>,
  pub can_replicate: Option<bool>,
  pub bypass_rls: Option<bool>,
  pub password: Option<Option<String>>,
  pub in_database: Option<String>,
  pub set_role: Option<String>,
  pub timeout_li: Vec<(TimeoutKind, u64)>,
}

impl RoleOptSpec {
  /// Whether any privilege-gating role attribute was explicitly named.
  pub(super) const fn touches_role_attr(&self) -> bool {
    self.can_create_db.is_some()
      || self.can_create_role.is_some()
      || self.can_login.is_some()
      || self.can_replicate.is_some()
  }
}

/// Parses `CREATE ROLE/USER` or `ALTER ROLE/USER` options anchored at `def`.
pub(super) fn parse_role_def_opt(
  arena: &AstArena<'_>,
  def: &RoleDef,
  sql: &str,
) -> PgResult<RoleOptSpec> {
  let mut spec = RoleOptSpec::default();
  if let Ok(tok) = Lexer::new(def.span.slice(sql)).next_token()
    && word_ci(&tok).is_some_and(|w| w.eq_ignore_ascii_case("user"))
  {
    spec.is_user = true;
  }
  let opt_start = arena
    .list_slice(def.name)
    .last()
    .map_or(def.span.start() as usize, |id| {
      arena.node(*id).span().end() as usize
    });
  let opt_end = (def.span.end() as usize).min(sql.len());
  let option_sql = sql.get(opt_start.min(opt_end)..opt_end).unwrap_or_default();
  if option_sql.trim().is_empty() {
    return Ok(spec);
  }
  let token_li = lex_stmt_token_li(option_sql)?;
  let mut idx = usize::from(
    token_li
      .first()
      .and_then(word_ci)
      .is_some_and(|w| w.eq_ignore_ascii_case("with")),
  );
  while idx < token_li.len() {
    let Some(word) = word_ci(&token_li[idx]) else {
      idx += 1;
      continue;
    };
    if word.eq_ignore_ascii_case("superuser") {
      spec.superuser = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nosuperuser") {
      spec.superuser = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("createdb") {
      spec.can_create_db = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nocreatedb") {
      spec.can_create_db = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("createrole") {
      spec.can_create_role = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nocreaterole") {
      spec.can_create_role = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("login") {
      spec.can_login = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nologin") {
      spec.can_login = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("replication") {
      spec.can_replicate = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("noreplication") {
      spec.can_replicate = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("bypassrls") {
      spec.bypass_rls = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nobypassrls") {
      spec.bypass_rls = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("inherit")
      || word.eq_ignore_ascii_case("noinherit")
      || word.eq_ignore_ascii_case("encrypted")
      || word.eq_ignore_ascii_case("unencrypted")
    {
      idx += 1;
    } else if word.eq_ignore_ascii_case("password") {
      idx += 1;
      let Some(tok) = token_li.get(idx) else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "PASSWORD requires a string literal or NULL",
        ));
      };
      match &tok.kind {
        TokenKind::String { value, .. } => {
          spec.password = Some(Some(value.to_string()));
          idx += 1;
        }
        _ if word_ci(tok).is_some_and(|w| w.eq_ignore_ascii_case("null")) => {
          spec.password = Some(None);
          idx += 1;
        }
        _ => {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "PASSWORD requires a string literal or NULL",
          ));
        }
      }
    } else if word.eq_ignore_ascii_case("in")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("database"))
      && let Some(db_name) = token_li.get(idx + 2).and_then(ident_text)
    {
      spec.in_database = Some(db_name);
      idx += 3;
    } else if word.eq_ignore_ascii_case("set") {
      let Some(guc) = token_li.get(idx + 1).and_then(ident_text) else {
        idx += 1;
        continue;
      };
      idx += 2;
      if let Some(op) = token_li.get(idx) {
        if matches!(op.kind, TokenKind::Eq)
          || word_ci(op).is_some_and(|w| w.eq_ignore_ascii_case("to"))
        {
          idx += 1;
        } else if word_ci(op).is_some_and(|w| w.eq_ignore_ascii_case("from"))
          && token_li
            .get(idx + 1)
            .and_then(word_ci)
            .is_some_and(|w| w.eq_ignore_ascii_case("current"))
        {
          idx += 2;
          continue;
        }
      }
      if guc.eq_ignore_ascii_case("role") {
        if let Some(tok) = token_li.get(idx) {
          let val = match &tok.kind {
            TokenKind::String { value, .. } => Some(value.to_string()),
            _ => ident_text(tok),
          };
          if let Some(val) = val {
            spec.set_role = Some(val);
            idx += 1;
          }
        }
      } else if let Some(kind) = timeout_kind_of(&guc) {
        if let Some((ms, consumed)) = parse_timeout_token_li(&token_li[idx..]) {
          spec.timeout_li.push((kind, ms));
          idx += consumed;
        }
      } else if token_li.get(idx).is_some() {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("reset") {
      if let Some(guc) = token_li.get(idx + 1).and_then(ident_text) {
        if guc.eq_ignore_ascii_case("role") {
          spec.set_role = Some(String::from("default"));
        } else if let Some(kind) = timeout_kind_of(&guc) {
          spec.timeout_li.push((kind, 0));
        } else if guc.eq_ignore_ascii_case("all") {
          spec.set_role = Some(String::from("default"));
          spec.timeout_li.push((TimeoutKind::Statement, 0));
          spec.timeout_li.push((TimeoutKind::Transaction, 0));
          spec.timeout_li.push((TimeoutKind::Lock, 0));
        }
        idx += 2;
      } else {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("connection")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("limit"))
    {
      idx += 2;
      if matches!(token_li.get(idx).map(|t| &t.kind), Some(TokenKind::Minus)) {
        idx += 1;
      }
      if matches!(
        token_li.get(idx).map(|t| &t.kind),
        Some(TokenKind::Number { .. })
      ) {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("valid")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("until"))
    {
      idx += 2;
      if matches!(
        token_li.get(idx).map(|t| &t.kind),
        Some(TokenKind::String { .. })
      ) {
        idx += 1;
      }
    } else {
      idx += 1;
    }
  }
  Ok(spec)
}

/// Extracts timeout ceiling assignments from `ALTER DATABASE ... SET <timeout> ...`.
pub(super) fn parse_timeout_set_li(sql: &str) -> Vec<(TimeoutKind, u64)> {
  let Ok(token_li) = lex_stmt_token_li(sql) else {
    return Vec::new();
  };
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < token_li.len() {
    let Some(word) = word_ci(&token_li[idx]) else {
      idx += 1;
      continue;
    };
    if let Some(kind) = timeout_kind_of(word) {
      let mut pos = idx + 1;
      if let Some(tok) = token_li.get(pos)
        && (matches!(tok.kind, TokenKind::Eq)
          || word_ci(tok).is_some_and(|w| w.eq_ignore_ascii_case("to")))
      {
        pos += 1;
      }
      if let Some((ms, consumed)) = parse_timeout_token_li(&token_li[pos..]) {
        out.push((kind, ms));
        idx = pos + consumed;
        continue;
      }
    }
    idx += 1;
  }
  out
}

/// Whether `word` appears as a standalone identifier token in `text`.
pub(super) fn has_word_ci(text: &str, word: &str) -> bool {
  find_word_ci(text, word).is_some()
}

/// Returns the first byte offset of `word` as a standalone token.
pub(super) fn find_word_ci(text: &str, word: &str) -> Option<usize> {
  let bytes = text.as_bytes();
  let pat = word.as_bytes();
  if pat.is_empty() || bytes.len() < pat.len() {
    return None;
  }
  let last = bytes.len() - pat.len();
  for pos in 0..=last {
    if !bytes[pos..pos + pat.len()].eq_ignore_ascii_case(pat) {
      continue;
    }
    let before_ok = pos == 0 || !is_ident_byte(bytes[pos - 1]);
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|byte| !is_ident_byte(*byte));
    if before_ok && after_ok {
      return Some(pos);
    }
  }
  None
}

fn is_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Parses a `TEMPLATE` or `OWNER` identifier option from `CREATE DATABASE`.
pub(super) fn parse_db_ident_opt(sql: &str, key: &str) -> Option<String> {
  let token_li = lex_stmt_token_li(sql).ok()?;
  for (idx, tok) in token_li.iter().enumerate() {
    if word_ci(tok).is_some_and(|w| w.eq_ignore_ascii_case(key)) {
      let mut pos = idx + 1;
      if token_li
        .get(pos)
        .is_some_and(|next| matches!(next.kind, TokenKind::Eq))
      {
        pos += 1;
      }
      if let Some(ident) = token_li.get(pos).and_then(ident_text) {
        return Some(ident);
      }
    }
  }
  None
}

/// Parses a boolean `ALTER DATABASE` option such as `ALLOW_CONNECTIONS = false`.
pub(super) fn parse_db_bool_opt(sql: &str, key: &str) -> Option<bool> {
  let token_li = lex_stmt_token_li(sql).ok()?;
  for (idx, tok) in token_li.iter().enumerate() {
    if word_ci(tok).is_some_and(|w| w.eq_ignore_ascii_case(key)) {
      let mut pos = idx + 1;
      if token_li
        .get(pos)
        .is_some_and(|next| matches!(next.kind, TokenKind::Eq))
      {
        pos += 1;
      }
      if let Some(val) = token_li.get(pos).and_then(ident_text) {
        return match val.to_ascii_lowercase().as_str() {
          "true" | "on" | "yes" | "1" => Some(true),
          "false" | "off" | "no" | "0" => Some(false),
          _ => None,
        };
      }
      if let Some(TokenKind::Number { text, .. }) = token_li.get(pos).map(|t| &t.kind) {
        return match *text {
          "1" => Some(true),
          "0" => Some(false),
          _ => None,
        };
      }
    }
  }
  None
}

/// Whether the statement carries a `WITH (FORCE)` clause outside literals.
pub(super) fn sql_has_with_force(sql: &str) -> bool {
  let Ok(token_li) = lex_stmt_token_li(sql) else {
    return false;
  };
  let mut has_with = false;
  let mut has_force = false;
  for tok in &token_li {
    if let Some(word) = word_ci(tok) {
      if word.eq_ignore_ascii_case("with") {
        has_with = true;
      } else if word.eq_ignore_ascii_case("force") {
        has_force = true;
      }
    }
  }
  has_with && has_force
}

fn lex_stmt_token_li(sql: &str) -> PgResult<Vec<Token<'_>>> {
  let mut lexer = Lexer::new(sql);
  let mut out = Vec::new();
  loop {
    let tok = lexer
      .next_token()
      .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    if matches!(tok.kind, TokenKind::Eof | TokenKind::Semicolon) {
      break;
    }
    out.push(tok);
  }
  Ok(out)
}

fn word_ci<'a>(tok: &'a Token<'a>) -> Option<&'a str> {
  match &tok.kind {
    TokenKind::Keyword { text, .. } => Some(*text),
    TokenKind::Ident {
      name,
      quoted: false,
    } => Some(name.as_str()),
    _ => None,
  }
}

fn ident_text(tok: &Token<'_>) -> Option<String> {
  match &tok.kind {
    TokenKind::Keyword { text, .. } => Some((*text).to_owned()),
    TokenKind::Ident { name, .. } => Some(name.to_string()),
    _ => None,
  }
}

fn timeout_kind_of(name: &str) -> Option<TimeoutKind> {
  if name.eq_ignore_ascii_case("statement_timeout") {
    Some(TimeoutKind::Statement)
  } else if name.eq_ignore_ascii_case("transaction_timeout") {
    Some(TimeoutKind::Transaction)
  } else if name.eq_ignore_ascii_case("lock_timeout") {
    Some(TimeoutKind::Lock)
  } else {
    None
  }
}

fn parse_timeout_token_li(tail: &[Token<'_>]) -> Option<(u64, usize)> {
  let first = tail.first()?;
  match &first.kind {
    TokenKind::String { value, .. } => parse_duration_ms(value.as_str()).ok().map(|ms| (ms, 1)),
    TokenKind::Number { text, .. } => {
      if let Some(unit) = tail.get(1).and_then(word_ci) {
        let joined = format!("{text}{unit}");
        if let Ok(ms) = parse_duration_ms(&joined) {
          return Some((ms, 2));
        }
      }
      parse_duration_ms(text).ok().map(|ms| (ms, 1))
    }
    _ if word_ci(first).is_some_and(|w| w.eq_ignore_ascii_case("default")) => Some((0, 1)),
    _ => None,
  }
}
