//! Recursive-descent PL/pgSQL parser.
//!
//! The parser owns only syntax. Embedded SQL is split into text and candidate
//! variable references so the compiler can bind the latter to compile-time
//! slots; the statement text itself is prepared by the host unchanged.

mod block;
mod expr;
mod sql;

use anydb_base::OwnedDatum;
use anydb_pg_parser::{NumKind, Tag, Token, TokenKind};

pub(crate) use self::sql::infer_dynamic_out_col_li;
use crate::{
  ast::{
    BlockAst, ColAst, FunctionAst, FunctionKind, ParamAst, ParamMode, ReturnAst, SqlAst, Volatility,
  },
  error::{Error, Result},
  lex::Cursor,
};

/// Words that introduce a SQL statement rather than an assignment.
const SQL_STARTER: &[&str] = &[
  "select",
  "with",
  "values",
  "insert",
  "update",
  "delete",
  "merge",
  "call",
  "truncate",
  "create",
  "alter",
  "drop",
  "grant",
  "revoke",
  "comment",
  "analyze",
  "analyse",
  "vacuum",
  "copy",
  "listen",
  "unlisten",
  "notify",
  "reset",
  "set",
  "show",
  "explain",
  "prepare",
  "deallocate",
  "discard",
  "reindex",
  "cluster",
  "checkpoint",
  "lock",
  "refresh",
];

/// Words that can terminate a type name at depth zero.
const FUNCTION_OPTION: &[&str] = &[
  "language",
  "as",
  "immutable",
  "stable",
  "volatile",
  "strict",
  "security",
  "cost",
  "rows",
  "parallel",
  "leakproof",
  "window",
  "support",
  "transform",
  "called",
  "returns",
  "set",
];

/// Words after which a name is a relation, not a PL/pgSQL variable.
const RELATION_POSITION: &[&str] = &[
  "from",
  "join",
  "update",
  "insert",
  "into",
  "table",
  "on",
  "using",
  "delete",
  "truncate",
  "references",
  "call",
];

/// Words that can begin a clause after `SELECT ... INTO target`.
const SELECT_BOUNDARY: &[&str] = &[
  "from",
  "where",
  "group",
  "having",
  "order",
  "limit",
  "offset",
  "union",
  "intersect",
  "except",
  "window",
  "fetch",
  "for",
  "into",
  "returning",
];

/// Parses one `CREATE [OR REPLACE] FUNCTION / PROCEDURE` statement.
pub fn parse_function(src: &str) -> Result<FunctionAst> {
  let mut parser = Parser::new(src)?;
  parser.parse_create()
}

/// Parses one anonymous `DO` block.
pub fn parse_do(src: &str) -> Result<FunctionAst> {
  let mut parser = Parser::new(src)?;
  parser.parse_do()
}

/// Parses a bare PL/pgSQL body, as used by tests and by the cache loader.
pub fn parse_body(src: &str) -> Result<BlockAst> {
  let mut parser = Parser::new(src)?;
  let block = parser.parse_block(None, false)?;
  if !parser.cursor.eof() {
    return Err(parser.cursor.syntax("unexpected text after block"));
  }
  Ok(block)
}
/// Parser state.
/// Hard cap on parser recursion; matches the compiler and evaluator.
const MAX_RECURSION_DEPTH: u16 = 256;

struct Parser<'a> {
  cursor: Cursor<'a>,
  depth: u16,
}

impl<'a> Parser<'a> {
  pub(super) fn new(src: &'a str) -> Result<Self> {
    Ok(Self {
      cursor: Cursor::new(src)?,
      depth: 0,
    })
  }

  /// Runs `body` one recursion level deeper, rejecting excessive nesting.
  pub(super) fn guard<T>(&mut self, body: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.depth = self.depth.saturating_add(1);
    if self.depth > MAX_RECURSION_DEPTH {
      self.depth -= 1;
      return Err(Error::DepthLimit);
    }
    let out = body(&mut *self);
    self.depth -= 1;
    out
  }

  // ---------------------------------------------------------------- header

  pub(super) fn parse_create(&mut self) -> Result<FunctionAst> {
    self.cursor.expect_word("create")?;
    let replace = self.cursor.eat_word("or")?;
    if replace {
      self.cursor.expect_word("replace")?;
    }
    let kind = if self.cursor.eat_word("function")? {
      FunctionKind::Function
    } else if self.cursor.eat_word("procedure")? {
      FunctionKind::Procedure
    } else {
      return Err(self.cursor.syntax("expected FUNCTION or PROCEDURE"));
    };
    let name = self.parse_qualified_name()?;
    let arg_li = if self.cursor.eat_tag(Tag::LParen)? {
      let arg_li = self.parse_param_li()?;
      self.cursor.expect_tag(Tag::RParen)?;
      arg_li
    } else {
      Vec::new()
    };
    let has_output = arg_li.iter().any(|param| param.mode.is_output());
    let ret = if kind == FunctionKind::Procedure {
      ReturnAst::Void
    } else if self.cursor.is_word("returns") {
      self.cursor.bump()?;
      self.parse_return_ast()?
    } else if has_output {
      // PostgreSQL derives a record result from OUT / INOUT parameters.
      ReturnAst::Void
    } else {
      return Err(self.cursor.syntax("expected RETURNS"));
    };

    let mut volatility = Volatility::default();
    let mut lang = String::from("plpgsql");
    let mut strict = false;
    let mut security_definer = false;
    let mut set_guc = false;
    let mut body_src: Option<String> = None;
    while !self.cursor.eof() {
      if self.cursor.eat_word("language")? {
        lang = self.parse_language()?;
      } else if self.cursor.eat_word("immutable")? {
        volatility = Volatility::Immutable;
      } else if self.cursor.eat_word("stable")? {
        volatility = Volatility::Stable;
      } else if self.cursor.eat_word("volatile")? {
        volatility = Volatility::Volatile;
      } else if self.cursor.eat_word("strict")? {
        strict = true;
      } else if self.cursor.eat_word("called")? {
        self.skip_word(&["on", "null", "input"])?;
        strict = false;
      } else if self.cursor.eat_word("returns")? {
        self.skip_word(&["null", "on", "null", "input"])?;
        strict = true;
      } else if self.cursor.eat_word("security")? {
        security_definer = self.cursor.eat_word("definer")?;
        if !security_definer {
          let _ = self.cursor.eat_word("invoker")?;
        }
      } else if self.cursor.eat_word("set")? {
        set_guc = true;
        self.skip_set_clause()?;
      } else if self.cursor.eat_word("as")? {
        let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() else {
          return Err(self.cursor.syntax("expected string body after AS"));
        };
        body_src = Some(value.to_string());
        self.cursor.bump()?;
        // A second string is the C symbol of a non-PLSQL function.
        if matches!(self.cursor.cur().kind, TokenKind::String { .. }) {
          self.cursor.bump()?;
        }
      } else if self.cursor.eat_word("cost")?
        || self.cursor.eat_word("rows")?
        || self.cursor.eat_word("parallel")?
      {
        self.cursor.bump()?;
      } else if self.cursor.eat_word("leakproof")? || self.cursor.eat_word("window")? {
        // Flags with no argument.
      } else if self.cursor.eat_word("not")? {
        let _ = self.cursor.eat_word("leakproof")?;
      } else if self.cursor.eat_word("support")? || self.cursor.eat_word("transform")? {
        self.skip_to_option_boundary()?;
      } else if self.cursor.eat_tag(Tag::Semicolon)? {
        if !self.cursor.eof() {
          return Err(
            self
              .cursor
              .syntax("unexpected text after function definition"),
          );
        }
        break;
      } else {
        return Err(
          self
            .cursor
            .syntax("unexpected token in function definition"),
        );
      }
    }
    if lang != "plpgsql" {
      return Err(Error::Unsupported("only LANGUAGE plpgsql is compiled here"));
    }
    let Some(body_src) = body_src else {
      return Err(Error::Unsupported("function body is missing"));
    };
    let body = parse_body(&body_src)?;
    Ok(FunctionAst {
      name,
      kind,
      param_li: arg_li,
      ret,
      lang,
      volatility,
      strict,
      security_definer,
      set_guc,
      body,
      body_src,
    })
  }

  /// Reads a language name given as an identifier or a string literal.
  pub(super) fn parse_language(&mut self) -> Result<String> {
    if let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() {
      self.cursor.bump()?;
      Ok(value.as_str().to_ascii_lowercase())
    } else {
      Ok(self.cursor.expect_ident()?.to_ascii_lowercase())
    }
  }

  pub(super) fn parse_do(&mut self) -> Result<FunctionAst> {
    self.cursor.expect_word("do")?;
    let mut lang = String::from("plpgsql");
    let mut body_src: Option<String> = None;
    while !self.cursor.eof() {
      if self.cursor.eat_word("language")? {
        lang = self.parse_language()?;
      } else if self.cursor.eat_word("as")? {
        continue;
      } else if let TokenKind::String { value, .. } = self.cursor.cur().kind.clone() {
        if body_src.is_some() {
          return Err(self.cursor.syntax("duplicate DO body"));
        }
        body_src = Some(value.to_string());
        self.cursor.bump()?;
      } else if self.cursor.eat_tag(Tag::Semicolon)? {
        if !self.cursor.eof() {
          return Err(self.cursor.syntax("unexpected text after DO block"));
        }
        break;
      } else {
        return Err(self.cursor.syntax("unexpected token in DO block"));
      }
    }
    if lang != "plpgsql" {
      return Err(Error::Unsupported("only LANGUAGE plpgsql is compiled here"));
    }
    let Some(body_src) = body_src else {
      return Err(Error::Unsupported("DO body is missing"));
    };
    let body = parse_body(&body_src)?;
    Ok(FunctionAst {
      name: String::new(),
      kind: FunctionKind::Do,
      param_li: Vec::new(),
      ret: ReturnAst::Void,
      lang,
      volatility: Volatility::Volatile,
      strict: false,
      security_definer: false,
      set_guc: false,
      body,
      body_src,
    })
  }

  pub(super) fn parse_qualified_name(&mut self) -> Result<String> {
    let mut name = self.cursor.expect_ident()?;
    while self.cursor.eat_tag(Tag::Dot)? {
      name.push('.');
      name.push_str(&self.cursor.expect_ident()?);
    }
    Ok(name)
  }

  pub(super) fn parse_return_ast(&mut self) -> Result<ReturnAst> {
    if self.cursor.eat_word("table")? {
      self.cursor.expect_tag(Tag::LParen)?;
      let mut col_li = Vec::new();
      loop {
        let name = self.cursor.expect_ident()?;
        let type_name = self.collect_type(&[])?;
        if type_name.is_empty() {
          return Err(self.cursor.syntax("expected a column type"));
        }
        col_li.push(ColAst { name, type_name });
        if !self.cursor.eat_tag(Tag::Comma)? {
          break;
        }
      }
      self.cursor.expect_tag(Tag::RParen)?;
      return Ok(ReturnAst::Table(col_li));
    }
    if self.cursor.eat_word("setof")? {
      let type_name = self.collect_type(FUNCTION_OPTION)?;
      if type_name.is_empty() {
        return Err(self.cursor.syntax("expected SETOF type"));
      }
      return Ok(ReturnAst::SetOf(type_name));
    }
    let type_name = self.collect_type(FUNCTION_OPTION)?;
    if type_name.is_empty() {
      return Err(self.cursor.syntax("expected return type"));
    }
    if type_name.eq_ignore_ascii_case("void") {
      Ok(ReturnAst::Void)
    } else {
      Ok(ReturnAst::One(type_name))
    }
  }

  pub(super) fn parse_param_li(&mut self) -> Result<Vec<ParamAst>> {
    let mut param_li = Vec::new();
    if self.cursor.tag() == Tag::RParen {
      return Ok(param_li);
    }
    loop {
      let mode = if self.cursor.eat_word("out")? {
        ParamMode::Out
      } else if self.cursor.eat_word("inout")? {
        ParamMode::InOut
      } else if self.cursor.eat_word("variadic")? {
        ParamMode::Variadic
      } else {
        let _ = self.cursor.eat_word("in")?;
        ParamMode::In
      };
      let name = self.param_name()?;
      let type_name = self.collect_type(&["default"])?;
      if type_name.is_empty() {
        return Err(self.cursor.syntax("expected a parameter type"));
      }
      let default = if self.cursor.eat_word("default")?
        || self.cursor.eat_tag(Tag::ColonEquals)?
        || self.cursor.eat_tag(Tag::Eq)?
      {
        Some(self.parse_expr()?)
      } else {
        None
      };
      param_li.push(ParamAst {
        name,
        mode,
        type_name,
        default,
      });
      if !self.cursor.eat_tag(Tag::Comma)? {
        break;
      }
    }
    Ok(param_li)
  }

  /// Distinguishes `arg integer` from an unnamed `integer` parameter.
  pub(super) fn param_name(&mut self) -> Result<Option<String>> {
    let Some(word) = self.cursor.word().map(str::to_owned) else {
      return Ok(None);
    };
    let quoted = self.cursor.is_quoted();
    let separator_next = matches!(
      self.cursor.peek_tag(),
      Tag::Comma | Tag::RParen | Tag::ColonEquals | Tag::Eq
    ) || self.cursor.peek_is_word_any(&["default"]);
    let starts_type = !quoted
      && (is_type_word(&word)
        || separator_next
        || self.cursor.peek_tag() == Tag::Dot
        || self.cursor.peek_tag() == Tag::LParen);
    if starts_type {
      return Ok(None);
    }
    self.cursor.bump()?;
    Ok(Some(word))
  }

  pub(super) fn skip_word(&mut self, word_li: &[&str]) -> Result<()> {
    for word in word_li {
      if !self.cursor.eat_word(word)? {
        break;
      }
    }
    Ok(())
  }

  /// Skips a function-level `SET name TO value` clause.
  pub(super) fn skip_set_clause(&mut self) -> Result<()> {
    let mut depth = 0i32;
    while !self.cursor.eof() {
      if depth == 0
        && self.cursor.word().is_some_and(|word| {
          FUNCTION_OPTION
            .iter()
            .any(|opt| word.eq_ignore_ascii_case(opt))
        })
      {
        return Ok(());
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => depth -= 1,
        Tag::Semicolon if depth == 0 => return Ok(()),
        _ => {}
      }
      self.cursor.bump()?;
    }
    Ok(())
  }

  pub(super) fn skip_to_option_boundary(&mut self) -> Result<()> {
    while !self.cursor.eof() {
      if self.cursor.word().is_some_and(|word| {
        FUNCTION_OPTION
          .iter()
          .any(|opt| word.eq_ignore_ascii_case(opt))
      }) {
        return Ok(());
      }
      self.cursor.bump()?;
    }
    Ok(())
  }
  // ------------------------------------------------------------------ types

  /// Collects a type name until a depth-zero terminator.
  pub(super) fn collect_type(&mut self, stop_word_li: &[&str]) -> Result<String> {
    let start = self.cursor.span().start();
    let mut end = start;
    let mut depth = 0i32;
    loop {
      if self.cursor.eof() {
        break;
      }
      if depth == 0 {
        if stop_word_li.iter().any(|word| self.cursor.is_word(word)) {
          break;
        }
        match self.cursor.tag() {
          Tag::Semicolon | Tag::Comma | Tag::RParen | Tag::ColonEquals | Tag::Eq => break,
          _ => {}
        }
      }
      match self.cursor.tag() {
        Tag::LParen => depth += 1,
        Tag::RParen => {
          if depth == 0 {
            break;
          }
          depth -= 1;
        }
        _ => {}
      }
      end = self.cursor.span().end();
      self.cursor.bump()?;
    }
    Ok(
      self.cursor.src()[start as usize..end as usize]
        .trim()
        .to_owned(),
    )
  }
}
impl Cursor<'_> {
  /// Case-insensitive match against the first lookahead token.
  pub(super) fn peek_is_word_any(&self, word_li: &[&str]) -> bool {
    self
      .peek_word()
      .is_some_and(|word| word_li.iter().any(|item| word.eq_ignore_ascii_case(item)))
  }
}
/// Extracts the identifier text of a token.
fn token_word<'t>(token: &'t Token<'_>) -> Option<&'t str> {
  match &token.kind {
    TokenKind::Ident { name, .. } => Some(name.as_str()),
    TokenKind::Keyword { text, .. } => Some(text),
    _ => None,
  }
}

/// Builds a constant from a numeric literal.
fn parse_number(text: &str, kind: NumKind) -> Result<OwnedDatum> {
  let clean: String = text.chars().filter(|ch| *ch != '_').collect();
  match kind {
    NumKind::Int => {
      let value = clean
        .parse::<i64>()
        .map_err(|_| Error::raise("22003", "bigint out of range"))?;
      if let Ok(value) = i32::try_from(value) {
        Ok(OwnedDatum::Int4(value))
      } else {
        Ok(OwnedDatum::Int8(value))
      }
    }
    NumKind::Hex | NumKind::Oct | NumKind::Bin => {
      let (radix, digits) = match &clean[..2] {
        "0x" | "0X" => (16, &clean[2..]),
        "0o" | "0O" => (8, &clean[2..]),
        _ => (2, &clean[2..]),
      };
      let value = i64::from_str_radix(digits, radix)
        .map_err(|_| Error::raise("22003", "bigint out of range"))?;
      Ok(OwnedDatum::Int8(value))
    }
    NumKind::Float => {
      let value = clean
        .parse::<f64>()
        .map_err(|_| Error::raise("22P02", "invalid input syntax for type numeric"))?;
      Ok(OwnedDatum::Float8(value))
    }
  }
}

/// Whether a word names a built-in type, used to tell `arg int` from `int`.
fn is_type_word(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "int"
      | "int2"
      | "int4"
      | "int8"
      | "integer"
      | "smallint"
      | "bigint"
      | "serial"
      | "bigserial"
      | "text"
      | "varchar"
      | "char"
      | "character"
      | "boolean"
      | "bool"
      | "numeric"
      | "decimal"
      | "real"
      | "float"
      | "float4"
      | "float8"
      | "double"
      | "date"
      | "time"
      | "timestamp"
      | "timestamptz"
      | "interval"
      | "uuid"
      | "json"
      | "jsonb"
      | "bytea"
      | "inet"
      | "cidr"
      | "oid"
      | "record"
      | "vector"
      | "void"
      | "anyelement"
      | "anyarray"
      | "anycompatible"
      | "anycompatiblearray"
  )
}

/// An empty embedded statement.
fn empty_sql() -> SqlAst {
  SqlAst {
    piece_li: Vec::new(),
    into: None,
    out_col_li: Vec::new(),
  }
}
