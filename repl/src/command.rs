//! Single-pass parser for the replication half of the PostgreSQL protocol.
//!
//! A `replication=database` session interleaves ordinary SQL with replication
//! commands such as `IDENTIFY_SYSTEM`, `CREATE_REPLICATION_SLOT`,
//! `START_REPLICATION` and `DROP_REPLICATION_SLOT`. This module only accepts the
//! commands the publisher implements; physical backup commands are rejected so
//! a stray `BASE_BACKUP` never reaches the logical stream.

use core::str::FromStr;
use std::borrow::Cow;

use anydb_pg_proto::{PgLsn, PgOutputVersion};

use crate::{
  error::{Error, Result},
  snapshot::SnapshotAction,
};

/// One parsed replication command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplCommand<'a> {
  /// `IDENTIFY_SYSTEM`.
  IdentifySystem,
  /// `TIMELINE_HISTORY <tli>`.
  TimelineHistory {
    /// Requested timeline.
    timeline: u32,
  },
  /// `CREATE_REPLICATION_SLOT <slot> [TEMPORARY] LOGICAL <plugin> [(...)]`.
  CreateSlot(CreateSlotReq<'a>),
  /// `DROP_REPLICATION_SLOT <slot> [WAIT]`.
  DropSlot {
    /// Slot name.
    name: Cow<'a, str>,
    /// Whether to wait for the slot to become inactive.
    wait: bool,
  },
  /// `READ_REPLICATION_SLOT <slot>`.
  ReadSlot {
    /// Slot name.
    name: Cow<'a, str>,
  },
  /// `START_REPLICATION [SLOT <slot>] LOGICAL <lsn> [(...)]`.
  StartReplication(StartReplReq<'a>),
}

/// Options accepted by `CREATE_REPLICATION_SLOT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotOption {
  /// Snapshot action requested by the subscriber.
  pub snapshot: SnapshotAction,
  /// Whether two-phase commit messages are advertised.
  pub two_phase: bool,
  /// Whether failover support is advertised.
  pub failover: bool,
}

impl Default for SlotOption {
  fn default() -> Self {
    Self {
      snapshot: SnapshotAction::Export,
      two_phase: false,
      failover: false,
    }
  }
}

/// Parsed `CREATE_REPLICATION_SLOT` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSlotReq<'a> {
  /// Slot name.
  pub name: Cow<'a, str>,
  /// Whether the caller asked for a temporary slot.
  pub temporary: bool,
  /// Output plugin; only `pgoutput` is supported.
  pub plugin: Cow<'a, str>,
  /// Snapshot and protocol options.
  pub option: SlotOption,
}

/// `START_REPLICATION` decoding origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Origin {
  /// Skip changes that originated on this node.
  None,
  /// Replicate every change, the PostgreSQL default.
  #[default]
  Any,
}

/// Streaming mode requested by the subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamingMode {
  /// Do not stream in-progress transactions.
  #[default]
  Off,
  /// Stream in-progress transactions sequentially.
  On,
  /// Stream in-progress transactions in parallel; requires protocol v4.
  Parallel,
}

impl StreamingMode {
  /// Parses the `streaming` option value; a bare option means `on`.
  pub fn parse(value: Option<&str>) -> Result<Self> {
    match value {
      None => Ok(Self::On),
      Some(value) if value.eq_ignore_ascii_case("on") => Ok(Self::On),
      Some(value) if value.eq_ignore_ascii_case("parallel") => Ok(Self::Parallel),
      Some(value) if value.eq_ignore_ascii_case("off") => Ok(Self::Off),
      Some(_) => Err(Error::Syntax("invalid streaming option".into())),
    }
  }

  /// Whether in-progress transactions are streamed at all.
  #[inline]
  pub const fn is_streaming(self) -> bool {
    !matches!(self, Self::Off)
  }
}

/// Options accepted by `START_REPLICATION ... LOGICAL`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartOption<'a> {
  /// Negotiated `pgoutput` version.
  pub proto_version: PgOutputVersion,
  /// Publication names with PG identifier quoting removed, empty for every
  /// published table.
  pub publication_li: Vec<Cow<'a, str>>,
  /// Decoding origin.
  pub origin: Origin,
  /// Whether tuples use the binary representation.
  pub binary: bool,
  /// Whether logical decoding messages are requested.
  pub logical_message: bool,
  /// Streaming mode requested by the subscriber.
  pub streaming: StreamingMode,
  /// Whether two-phase messages were negotiated.
  pub two_phase: bool,
}

impl Default for StartOption<'_> {
  fn default() -> Self {
    Self {
      proto_version: PgOutputVersion::V1,
      publication_li: Vec::new(),
      origin: Origin::Any,
      binary: false,
      logical_message: false,
      streaming: StreamingMode::Off,
      two_phase: false,
    }
  }
}

/// Parsed `START_REPLICATION` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartReplReq<'a> {
  /// Slot the stream continues.
  pub slot_name: Option<Cow<'a, str>>,
  /// Requested start position.
  pub start_lsn: u64,
  /// Decoding options.
  pub option: StartOption<'a>,
}

/// Lexical token produced by [`parse`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum Token<'a> {
  Word(&'a str),
  Quoted(Cow<'a, str>),
  Text(Cow<'a, str>),
  Symbol(u8),
}

impl<'a> Token<'a> {
  /// Value of a word or string token.
  fn value(&self) -> Option<Cow<'a, str>> {
    match self {
      Self::Word(word) => Some(Cow::Borrowed(*word)),
      Self::Quoted(text) | Self::Text(text) => Some(text.clone()),
      Self::Symbol(_) => None,
    }
  }
}

/// Parses one replication command.
pub fn parse(sql: &str) -> Result<ReplCommand<'_>> {
  let token_li = lex(sql)?;
  let mut parser = Parser::new(token_li);
  let head = parser.expect_value("command name")?;
  let command = if head.eq_ignore_ascii_case("IDENTIFY_SYSTEM") {
    ReplCommand::IdentifySystem
  } else if head.eq_ignore_ascii_case("TIMELINE_HISTORY") {
    let timeline = parser.expect_u32("timeline")?;
    ReplCommand::TimelineHistory { timeline }
  } else if head.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT") {
    ReplCommand::CreateSlot(parser.create_slot()?)
  } else if head.eq_ignore_ascii_case("DROP_REPLICATION_SLOT") {
    ReplCommand::DropSlot {
      name: parser.expect_value("slot name")?,
      wait: parser.eat_keyword("WAIT"),
    }
  } else if head.eq_ignore_ascii_case("READ_REPLICATION_SLOT") {
    ReplCommand::ReadSlot {
      name: parser.expect_value("slot name")?,
    }
  } else if head.eq_ignore_ascii_case("START_REPLICATION") {
    ReplCommand::StartReplication(parser.start_replication()?)
  } else {
    return Err(Error::Unsupported("replication command"));
  };
  // psql and pg_recvlogical append one statement terminator.
  parser.eat_symbol(b';');
  if !parser.finished() {
    return Err(Error::Syntax(
      "trailing tokens after replication command".into(),
    ));
  }
  Ok(command)
}

/// Splits a `publication_names` value on unquoted commas and removes PG
/// identifier quoting.
///
/// A doubled quote inside a quoted identifier is an escaped quote and does not
/// close the identifier, so commas inside it stay in the same name.
fn parse_publication_cow<'a>(raw: Cow<'a, str>) -> Vec<Cow<'a, str>> {
  match raw {
    Cow::Borrowed(s) => parse_publication_li(s),
    Cow::Owned(s) => parse_publication_li(&s)
      .into_iter()
      .map(|item| Cow::Owned(item.into_owned()))
      .collect(),
  }
}

fn parse_publication_li(raw: &str) -> Vec<Cow<'_, str>> {
  let mut out = Vec::new();
  let raw_byte = raw.as_bytes();
  let mut start = 0;
  let mut pos = 0;
  let mut in_quote = false;
  while pos < raw_byte.len() {
    match raw_byte[pos] {
      b'"' => {
        if in_quote && raw_byte.get(pos + 1) == Some(&b'"') {
          pos += 2;
          continue;
        }
        in_quote = !in_quote;
        pos += 1;
      }
      b',' if !in_quote => {
        push_publication_name(&mut out, &raw[start..pos]);
        start = pos + 1;
        pos += 1;
      }
      _ => pos += 1,
    }
  }
  push_publication_name(&mut out, &raw[start..]);
  out
}

/// Appends one trimmed publication name with its quoting removed.
fn push_publication_name<'a>(out: &mut Vec<Cow<'a, str>>, raw: &'a str) {
  let name = raw.trim();
  if !name.is_empty() {
    out.push(unquote_ident(name));
  }
}

/// Removes the surrounding double quotes from one PG identifier, unescaping
/// every doubled quote.
fn unquote_ident(name: &str) -> Cow<'_, str> {
  let Some(inner) = name
    .strip_prefix('"')
    .and_then(|rest| rest.strip_suffix('"'))
  else {
    return Cow::Borrowed(name);
  };
  if inner.contains("\"\"") {
    Cow::Owned(inner.replace("\"\"", "\""))
  } else {
    Cow::Borrowed(inner)
  }
}

/// Splits the command text into tokens; no allocation for unquoted words.
fn lex(sql: &str) -> Result<Vec<Token<'_>>> {
  let raw = sql.as_bytes();
  let mut token_li = Vec::with_capacity(16);
  let mut pos = 0;
  while pos < raw.len() {
    let byte = raw[pos];
    if byte.is_ascii_whitespace() {
      pos += 1;
      continue;
    }
    match byte {
      b'(' | b')' | b',' | b'=' | b';' => {
        token_li.push(Token::Symbol(byte));
        pos += 1;
      }
      b'\'' => {
        let (text, next) = quoted(sql, pos + 1, b'\'')?;
        token_li.push(Token::Text(text));
        pos = next;
      }
      b'"' => {
        let (text, next) = quoted(sql, pos + 1, b'"')?;
        token_li.push(Token::Quoted(text));
        pos = next;
      }
      _ => {
        let start = pos;
        while pos < raw.len() {
          let byte = raw[pos];
          if byte.is_ascii_whitespace()
            || matches!(byte, b'(' | b')' | b',' | b'=' | b';' | b'\'' | b'"')
          {
            break;
          }
          pos += 1;
        }
        if start == pos {
          return Err(Error::Syntax("empty token".into()));
        }
        token_li.push(Token::Word(&sql[start..pos]));
      }
    }
  }
  Ok(token_li)
}

/// Parses a quoted string, unescaping any doubled quote without allocating on
/// the common unescaped path.
fn quoted(sql: &str, mut pos: usize, quote: u8) -> Result<(Cow<'_, str>, usize)> {
  let raw = sql.as_bytes();
  let start = pos;
  let mut owned: Option<String> = None;
  let mut segment_start = start;
  while pos < raw.len() {
    if raw[pos] == quote {
      if raw.get(pos + 1) == Some(&quote) {
        let buf = owned.get_or_insert_with(String::new);
        buf.push_str(&sql[segment_start..pos]);
        buf.push(quote as char);
        pos += 2;
        segment_start = pos;
        continue;
      }
      let out = match owned {
        Some(mut buf) => {
          buf.push_str(&sql[segment_start..pos]);
          Cow::Owned(buf)
        }
        None => Cow::Borrowed(&sql[start..pos]),
      };
      return Ok((out, pos + 1));
    }
    pos += 1;
  }
  Err(Error::Syntax("unterminated quoted value".into()))
}

/// One `key [=] value` pair of an option list.
type OptionPair<'a> = (Cow<'a, str>, Option<Cow<'a, str>>);

/// Cursor over the token list.
struct Parser<'a> {
  token_li: Vec<Token<'a>>,
  pos: usize,
}

impl<'a> Parser<'a> {
  fn new(token_li: Vec<Token<'a>>) -> Self {
    Self { token_li, pos: 0 }
  }

  fn peek(&self) -> Option<&Token<'a>> {
    self.token_li.get(self.pos)
  }

  fn next_ref(&mut self) -> Option<&Token<'a>> {
    let token = self.token_li.get(self.pos)?;
    self.pos += 1;
    Some(token)
  }

  const fn finished(&self) -> bool {
    self.pos >= self.token_li.len()
  }

  fn expect_value(&mut self, what: &'static str) -> Result<Cow<'a, str>> {
    match self.next_ref().and_then(Token::value) {
      Some(value) => Ok(value),
      None => Err(Error::Syntax(format!("expected {what}"))),
    }
  }

  fn expect_u32(&mut self, what: &'static str) -> Result<u32> {
    let value = self.expect_value(what)?;
    value
      .parse()
      .map_err(|_| Error::Syntax(format!("invalid {what}: {value}")))
  }

  fn eat_keyword(&mut self, keyword: &str) -> bool {
    let matches = match self.peek() {
      Some(Token::Word(word)) => word.eq_ignore_ascii_case(keyword),
      Some(Token::Quoted(text) | Token::Text(text)) => text.eq_ignore_ascii_case(keyword),
      _ => false,
    };
    if matches {
      self.pos += 1;
    }
    matches
  }

  fn eat_symbol(&mut self, symbol: u8) -> bool {
    if matches!(self.peek(), Some(Token::Symbol(found)) if *found == symbol) {
      self.pos += 1;
      true
    } else {
      false
    }
  }

  fn create_slot(&mut self) -> Result<CreateSlotReq<'a>> {
    let name = self.expect_value("slot name")?;
    let temporary = self.eat_keyword("TEMPORARY");
    if !self.eat_keyword("LOGICAL") {
      return Err(Error::Unsupported("physical replication slot"));
    }
    let plugin = self.expect_value("output plugin")?;
    let mut option = SlotOption::default();
    if self.eat_symbol(b'(') {
      let mut seen_snapshot = false;
      let mut seen_two_phase = false;
      let mut seen_failover = false;
      for (key, value) in self.option_li()? {
        if key.eq_ignore_ascii_case("SNAPSHOT") {
          if seen_snapshot {
            return Err(Error::Syntax(String::from(
              "duplicate slot option SNAPSHOT",
            )));
          }
          seen_snapshot = true;
          let Some(value) = value.as_deref() else {
            return Err(Error::Syntax(String::from(
              "missing value for option SNAPSHOT",
            )));
          };
          option.snapshot = SnapshotAction::parse(value)?;
        } else if key.eq_ignore_ascii_case("TWO_PHASE") {
          if seen_two_phase {
            return Err(Error::Syntax(String::from(
              "duplicate slot option TWO_PHASE",
            )));
          }
          seen_two_phase = true;
          option.two_phase = parse_flag(value.as_deref())?;
        } else if key.eq_ignore_ascii_case("FAILOVER") {
          if seen_failover {
            return Err(Error::Syntax(String::from(
              "duplicate slot option FAILOVER",
            )));
          }
          seen_failover = true;
          option.failover = parse_flag(value.as_deref())?;
        } else if key.eq_ignore_ascii_case("RESERVE_WAL") {
          return Err(Error::Unsupported("RESERVE_WAL slot option"));
        } else {
          return Err(Error::Syntax(format!("unknown slot option {key}")));
        }
      }
    }
    Ok(CreateSlotReq {
      name,
      temporary,
      plugin,
      option,
    })
  }

  fn start_replication(&mut self) -> Result<StartReplReq<'a>> {
    let slot_name = if self.eat_keyword("SLOT") {
      Some(self.expect_value("slot name")?)
    } else {
      None
    };
    if !self.eat_keyword("LOGICAL") {
      return Err(Error::Unsupported("physical replication stream"));
    }
    let lsn_text = self.expect_value("start LSN")?;
    let start_lsn = PgLsn::from_str(&lsn_text)
      .map_err(|_| Error::Syntax(format!("invalid start LSN {lsn_text}")))?
      .as_u64();
    let mut option = StartOption::default();
    if self.eat_symbol(b'(') {
      for (key, value) in self.option_li()? {
        if key.eq_ignore_ascii_case("proto_version") {
          let version = value
            .ok_or_else(|| Error::Syntax("missing proto_version".into()))?
            .parse::<u8>()
            .map_err(|_| Error::Syntax("invalid proto_version".into()))?;
          option.proto_version = PgOutputVersion::from_u8(version)
            .ok_or(Error::Unsupported("pgoutput protocol version"))?;
        } else if key.eq_ignore_ascii_case("publication_names") {
          let raw = value.ok_or_else(|| Error::Syntax("missing publication_names".into()))?;
          option.publication_li = parse_publication_cow(raw);
        } else if key.eq_ignore_ascii_case("origin") {
          option.origin = match value.as_deref() {
            Some(value) if value.eq_ignore_ascii_case("none") => Origin::None,
            Some(value) if value.eq_ignore_ascii_case("any") => Origin::Any,
            _ => return Err(Error::Syntax("invalid origin".into())),
          };
        } else if key.eq_ignore_ascii_case("binary") {
          option.binary = parse_flag(value.as_deref())?;
        } else if key.eq_ignore_ascii_case("messages") {
          option.logical_message = parse_flag(value.as_deref())?;
        } else if key.eq_ignore_ascii_case("streaming") {
          option.streaming = StreamingMode::parse(value.as_deref())?;
        } else if key.eq_ignore_ascii_case("two_phase") {
          option.two_phase = parse_flag(value.as_deref())?;
        } else {
          return Err(Error::Syntax(format!("unknown start option {key}")));
        }
      }
    }
    Ok(StartReplReq {
      slot_name,
      start_lsn,
      option,
    })
  }

  /// Parses `key [=] value, ...` until the closing parenthesis.
  fn option_li(&mut self) -> Result<Vec<OptionPair<'a>>> {
    let mut out = Vec::with_capacity(4);
    loop {
      if self.eat_symbol(b')') {
        return Ok(out);
      }
      let key = self.expect_value("option name")?;
      let has_value = self.eat_symbol(b'=');
      let value = match self.peek() {
        Some(Token::Symbol(b',')) | Some(Token::Symbol(b')')) | None => None,
        Some(_) => self.next_ref().and_then(Token::value),
      };
      if has_value && value.is_none() {
        return Err(Error::Syntax(format!("missing value for option {key}")));
      }
      out.push((key, value));
      if self.eat_symbol(b',') {
        if matches!(self.peek(), Some(Token::Symbol(b')'))) {
          return Err(Error::Syntax("trailing comma in option list".into()));
        }
        continue;
      }
      if self.eat_symbol(b')') {
        return Ok(out);
      }
      return Err(Error::Syntax("unterminated option list".into()));
    }
  }
}

/// Parses an optional boolean option: bare means true.
fn parse_flag(value: Option<&str>) -> Result<bool> {
  match value {
    None => Ok(true),
    Some(value)
      if value.eq_ignore_ascii_case("true")
        || value.eq_ignore_ascii_case("on")
        || value.eq_ignore_ascii_case("yes")
        || value == "1" =>
    {
      Ok(true)
    }
    Some(value)
      if value.eq_ignore_ascii_case("false")
        || value.eq_ignore_ascii_case("off")
        || value.eq_ignore_ascii_case("no")
        || value == "0" =>
    {
      Ok(false)
    }
    Some(_) => Err(Error::Syntax("invalid boolean option".into())),
  }
}
