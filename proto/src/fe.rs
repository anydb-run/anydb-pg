//! Frontend (client to server) tagged messages.

use core::mem::size_of;

use anydb_base::Oid;
use smallvec::SmallVec;

use crate::{
  buf::{Reader, check_param_count, nullable_len, split_tagged, tagged_len, tagged_need, write},
  error::{ProtoError, Result},
  limit::MAX_FRAME_LEN,
  oid::FormatCode,
};

/// Inline capacity of the parameter OID list.
const PARAM_OID_INLINE: usize = 8;
/// Inline capacity of the parameter value list.
const PARAM_VALUE_INLINE: usize = 8;
/// Inline capacity of a format code list.
const FORMAT_INLINE: usize = 2;

/// Parameter values of one `Bind` message; `None` is SQL NULL.
pub type BindValueList<'a> = SmallVec<[Option<&'a [u8]>; PARAM_VALUE_INLINE]>;

/// Which prepared object a `Describe` or `Close` refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementOrPortal {
  /// Prepared statement.
  Statement,
  /// Portal.
  Portal,
}

impl StatementOrPortal {
  #[inline]
  const fn as_byte(self) -> u8 {
    match self {
      Self::Statement => b'S',
      Self::Portal => b'P',
    }
  }

  #[inline]
  fn from_byte(byte: u8) -> Result<Self> {
    match byte {
      b'S' => Ok(Self::Statement),
      b'P' => Ok(Self::Portal),
      _ => Err(ProtoError::BadValue("describe target")),
    }
  }
}

/// Hint telling the frame decoder how to read the shared `p` tag.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AuthKind {
  /// Cleartext or MD5 password message.
  #[default]
  Password,
  /// `SASLInitialResponse`.
  SaslInitial,
  /// `SASLResponse`.
  SaslResponse,
}

/// `Parse` message.
///
/// `param_oid_li` stores up to eight OIDs inline, so the usual
/// statement carries no heap allocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseMessage<'a> {
  /// Prepared statement name, empty for the unnamed statement.
  pub statement: &'a str,
  /// SQL text.
  pub query: &'a str,
  /// Parameter type OIDs; zero means infer from the query.
  pub param_oid_li: SmallVec<[Oid; PARAM_OID_INLINE]>,
}

/// `Bind` message.
///
/// Every list keeps a typical query inline: the format lists hold two entries
/// and the parameter list eight entries without touching the allocator.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindMessage<'a> {
  /// Portal name, empty for the unnamed portal.
  pub portal: &'a str,
  /// Prepared statement name.
  pub statement: &'a str,
  /// Formats for parameters; empty means all text.
  pub param_format_li: SmallVec<[FormatCode; FORMAT_INLINE]>,
  /// Parameter values; `None` is SQL NULL.
  pub param_li: BindValueList<'a>,
  /// Formats for result columns; empty means all text.
  pub result_format_li: SmallVec<[FormatCode; FORMAT_INLINE]>,
}

/// Parsed `Parse` payload, kept compact for the empty parameter list.
///
/// The inline OID list would make the variant dominate every decoded frame, so
/// a frame without parameters stores only the two names. The empty form also
/// keeps steady-state decoding allocation-free.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseBody<'a> {
  /// No parameter OIDs.
  Empty {
    /// Prepared statement name.
    statement: &'a str,
    /// SQL text.
    query: &'a str,
  },
  /// One or more parameter OIDs.
  Full(Box<ParseMessage<'a>>),
}

impl<'a> ParseBody<'a> {
  /// Prepared statement name.
  #[must_use]
  pub const fn statement(&self) -> &'a str {
    match self {
      Self::Empty { statement, .. } => statement,
      Self::Full(msg) => msg.statement,
    }
  }

  /// SQL text.
  #[must_use]
  pub const fn query(&self) -> &'a str {
    match self {
      Self::Empty { query, .. } => query,
      Self::Full(msg) => msg.query,
    }
  }

  /// Parameter OIDs.
  #[must_use]
  pub fn param_oid_li(&self) -> &[Oid] {
    match self {
      Self::Empty { .. } => &[],
      Self::Full(msg) => &msg.param_oid_li,
    }
  }

  /// Encodes the frame body.
  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Empty { statement, query } => {
        let pos = write::begin(out, Some(b'P'));
        write::cstr(out, statement)?;
        write::cstr(out, query)?;
        write::u16(out, 0);
        write::end(out, pos)
      }
      Self::Full(msg) => msg.encode(out),
    }
  }
}

impl<'a> From<ParseMessage<'a>> for ParseBody<'a> {
  fn from(msg: ParseMessage<'a>) -> Self {
    if msg.param_oid_li.is_empty() {
      Self::Empty {
        statement: msg.statement,
        query: msg.query,
      }
    } else {
      Self::Full(Box::new(msg))
    }
  }
}

/// Parsed `Bind` payload, kept compact for the empty list form.
///
/// A bind without formats or parameters stores only the two names; the full
/// message is boxed otherwise. The common prepared-statement path therefore
/// decodes without touching the allocator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindBody<'a> {
  /// No formats and no parameters.
  Empty {
    /// Portal name.
    portal: &'a str,
    /// Prepared statement name.
    statement: &'a str,
  },
  /// At least one format or parameter.
  Full(Box<BindMessage<'a>>),
}

/// Borrowed fields of one decoded `Bind` message.
pub struct BindParts<'s, 'a> {
  /// Portal name.
  pub portal: &'a str,
  /// Prepared statement name.
  pub statement: &'a str,
  /// Parameter formats.
  pub param_format_li: &'s [FormatCode],
  /// Parameter values; `None` is SQL NULL.
  pub param_li: &'s [Option<&'a [u8]>],
  /// Result formats.
  pub result_format_li: &'s [FormatCode],
}

impl<'a> BindBody<'a> {
  /// Borrows the portal, statement, formats, values and result formats.
  #[must_use]
  pub fn parts(&self) -> BindParts<'_, 'a> {
    match self {
      Self::Empty { portal, statement } => BindParts {
        portal,
        statement,
        param_format_li: &[],
        param_li: &[],
        result_format_li: &[],
      },
      Self::Full(msg) => BindParts {
        portal: msg.portal,
        statement: msg.statement,
        param_format_li: &msg.param_format_li,
        param_li: &msg.param_li,
        result_format_li: &msg.result_format_li,
      },
    }
  }

  /// Encodes the frame body.
  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Empty { portal, statement } => {
        let pos = write::begin(out, Some(b'B'));
        write::cstr(out, portal)?;
        write::cstr(out, statement)?;
        write::u16(out, 0);
        write::u16(out, 0);
        write::u16(out, 0);
        write::end(out, pos)
      }
      Self::Full(msg) => msg.encode(out),
    }
  }
}

impl<'a> From<BindMessage<'a>> for BindBody<'a> {
  fn from(msg: BindMessage<'a>) -> Self {
    if msg.param_format_li.is_empty() && msg.param_li.is_empty() && msg.result_format_li.is_empty()
    {
      Self::Empty {
        portal: msg.portal,
        statement: msg.statement,
      }
    } else {
      Self::Full(Box::new(msg))
    }
  }
}

/// `Describe` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DescribeMessage<'a> {
  /// Statement or portal.
  pub target: StatementOrPortal,
  /// Name of the object; empty for the unnamed object.
  pub name: &'a str,
}

/// `Execute` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecuteMessage<'a> {
  /// Portal name.
  pub portal: &'a str,
  /// Maximum rows, zero means no limit.
  pub max_row: u32,
}

/// `Close` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseMessage<'a> {
  /// Statement or portal.
  pub target: StatementOrPortal,
  /// Name of the object.
  pub name: &'a str,
}

/// Cleartext or MD5 password message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PasswordMessage<'a> {
  /// Password bytes as sent by the client.
  pub password: &'a [u8],
}

/// `SASLInitialResponse` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaslInitialResponse<'a> {
  /// Mechanism name, usually `SCRAM-SHA-256`.
  pub mechanism: &'a str,
  /// Initial response, `None` when the client sends length `-1`.
  pub data: Option<&'a [u8]>,
}

/// `SASLResponse` message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaslResponse<'a> {
  /// Mechanism specific response bytes.
  pub data: &'a [u8],
}

/// A decoded frontend message.
///
/// Equality spans message lifetimes: a message decoded from a scratch read
/// buffer compares equal to one built from longer-lived literals.
#[derive(Debug, Clone)]
pub enum FeMessage<'a> {
  /// Simple query.
  Query {
    /// SQL text.
    query: &'a str,
  },
  /// Extended query protocol: parse.
  Parse(ParseBody<'a>),
  /// Extended query protocol: bind.
  Bind(BindBody<'a>),
  /// Extended query protocol: describe.
  Describe(DescribeMessage<'a>),
  /// Extended query protocol: execute.
  Execute(ExecuteMessage<'a>),
  /// Extended query protocol: close.
  Close(CloseMessage<'a>),
  /// End of an extended query batch.
  Sync,
  /// Flush pending output.
  Flush,
  /// Client is disconnecting.
  Terminate,
  /// COPY data payload.
  CopyData(&'a [u8]),
  /// COPY finished successfully.
  CopyDone,
  /// COPY failed with a client message.
  CopyFail {
    /// Failure reason.
    message: &'a str,
  },
  /// Cleartext or MD5 password.
  PasswordMessage(PasswordMessage<'a>),
  /// SASL initial response.
  SaslInitialResponse(SaslInitialResponse<'a>),
  /// SASL continuation response.
  SaslResponse(SaslResponse<'a>),
}

/// A decoded frame stays pointer-sized plus its tag.
const _: [(); 1] = [(); (size_of::<FeMessage<'static>>() <= 48) as usize];

impl<'a, 'b> PartialEq<FeMessage<'b>> for FeMessage<'a> {
  fn eq(&self, other: &FeMessage<'b>) -> bool {
    match (self, other) {
      (FeMessage::Query { query: a }, FeMessage::Query { query: b }) => a == b,
      (FeMessage::Parse(a), FeMessage::Parse(b)) => {
        a.statement() == b.statement()
          && a.query() == b.query()
          && a.param_oid_li() == b.param_oid_li()
      }
      (FeMessage::Bind(a), FeMessage::Bind(b)) => {
        let a = a.parts();
        let b = b.parts();
        a.portal == b.portal
          && a.statement == b.statement
          && a.param_format_li == b.param_format_li
          && bind_value_eq(a.param_li, b.param_li)
          && a.result_format_li == b.result_format_li
      }
      (FeMessage::Describe(a), FeMessage::Describe(b)) => a.target == b.target && a.name == b.name,
      (FeMessage::Execute(a), FeMessage::Execute(b)) => {
        a.portal == b.portal && a.max_row == b.max_row
      }
      (FeMessage::Close(a), FeMessage::Close(b)) => a.target == b.target && a.name == b.name,
      (FeMessage::Sync, FeMessage::Sync)
      | (FeMessage::Flush, FeMessage::Flush)
      | (FeMessage::Terminate, FeMessage::Terminate)
      | (FeMessage::CopyDone, FeMessage::CopyDone) => true,
      (FeMessage::CopyData(a), FeMessage::CopyData(b)) => a == b,
      (FeMessage::CopyFail { message: a }, FeMessage::CopyFail { message: b }) => a == b,
      (FeMessage::PasswordMessage(a), FeMessage::PasswordMessage(b)) => a.password == b.password,
      (FeMessage::SaslInitialResponse(a), FeMessage::SaslInitialResponse(b)) => {
        a.mechanism == b.mechanism && bind_value_eq_option(a.data, b.data)
      }
      (FeMessage::SaslResponse(a), FeMessage::SaslResponse(b)) => a.data == b.data,
      _ => false,
    }
  }
}

impl Eq for FeMessage<'_> {}

/// Compares two parameter value slices across message lifetimes.
fn bind_value_eq(a: &[Option<&[u8]>], b: &[Option<&[u8]>]) -> bool {
  a.len() == b.len() && a.iter().zip(b).all(|(a, b)| bind_value_eq_option(*a, *b))
}

/// Compares two optional borrowed payloads across message lifetimes.
fn bind_value_eq_option(a: Option<&[u8]>, b: Option<&[u8]>) -> bool {
  match (a, b) {
    (Some(a), Some(b)) => a == b,
    (None, None) => true,
    _ => false,
  }
}

impl<'a> FeMessage<'a> {
  /// Decodes one complete message from the front of `input`.
  ///
  /// Returns `Ok(None)` without consuming input when the frame is incomplete.
  /// The shared `p` tag is decoded as a password message; use
  /// [`FeMessage::parse_with`] during SASL authentication.
  #[inline]
  pub fn parse(input: &mut &'a [u8]) -> Result<Option<Self>> {
    Self::parse_with(input, AuthKind::Password)
  }

  /// Decodes one message, selecting the meaning of the `p` tag.
  pub fn parse_with(input: &mut &'a [u8], auth: AuthKind) -> Result<Option<Self>> {
    let Some(total) = tagged_len(input, MAX_FRAME_LEN)? else {
      return Ok(None);
    };
    let message = Self::parse_frame(&input[..total], auth)?;
    *input = &input[total..];
    Ok(Some(message))
  }

  /// Decodes exactly one complete frame including its tag and length.
  #[inline]
  pub fn parse_frame(frame: &'a [u8], auth: AuthKind) -> Result<Self> {
    Self::parse_frame_with_limit(frame, auth, MAX_FRAME_LEN)
  }

  /// Decodes one complete frame under a caller supplied byte limit.
  pub fn parse_frame_with_limit(
    frame: &'a [u8],
    auth: AuthKind,
    max_frame_len: usize,
  ) -> Result<Self> {
    let Some(total) = tagged_need(frame, max_frame_len)? else {
      return Err(ProtoError::Eof {
        need: 5,
        got: frame.len(),
      });
    };
    if frame.len() < total {
      return Err(ProtoError::Eof {
        need: total,
        got: frame.len(),
      });
    }
    if total != frame.len() {
      return Err(ProtoError::Trailing(frame.len() - total));
    }
    let (tag, body) = split_tagged(frame)?;
    Self::parse_body(tag, body, auth)
  }

  /// Decodes one complete frame from an already split tag byte and body slice.
  #[inline]
  pub fn parse_body(tag: u8, body: &'a [u8], auth: AuthKind) -> Result<Self> {
    Self::decode(tag, body, auth)
  }

  fn decode(tag: u8, body: &'a [u8], auth: AuthKind) -> Result<Self> {
    let mut r = Reader::new(body);
    let message = match tag {
      b'Q' => {
        let query = r.cstr()?;
        r.finish()?;
        Self::Query { query }
      }
      b'P' => Self::Parse(ParseBody::from(ParseMessage::decode(&mut r)?)),
      b'B' => Self::Bind(BindBody::from(BindMessage::decode(&mut r)?)),
      b'D' => Self::Describe(DescribeMessage::decode(&mut r)?),
      b'E' => Self::Execute(ExecuteMessage::decode(&mut r)?),
      b'C' => Self::Close(CloseMessage::decode(&mut r)?),
      b'S' => {
        r.finish()?;
        Self::Sync
      }
      b'H' => {
        r.finish()?;
        Self::Flush
      }
      b'X' => {
        r.finish()?;
        Self::Terminate
      }
      b'd' => Self::CopyData(body),
      b'c' => {
        r.finish()?;
        Self::CopyDone
      }
      b'f' => {
        let message = r.cstr()?;
        r.finish()?;
        Self::CopyFail { message }
      }
      b'p' => match auth {
        AuthKind::Password => {
          let password = r.cstr_raw()?;
          r.finish()?;
          Self::PasswordMessage(PasswordMessage { password })
        }
        AuthKind::SaslInitial => Self::SaslInitialResponse(SaslInitialResponse::decode(&mut r)?),
        AuthKind::SaslResponse => Self::SaslResponse(SaslResponse { data: body }),
      },
      _ => return Err(ProtoError::UnknownTag(tag)),
    };
    Ok(message)
  }

  /// Appends the encoded frame to `out`.
  ///
  /// On failure the buffer is truncated back to its starting length, so a
  /// partially written frame never reaches the caller's write queue.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    let res = self.encode_inner(out);
    if res.is_err() {
      out.truncate(start);
    }
    res
  }

  fn encode_inner(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Query { query } => encode_cstr_message(out, b'Q', query),
      Self::Parse(message) => message.encode(out),
      Self::Bind(message) => message.encode(out),
      Self::Describe(message) => message.encode(out),
      Self::Execute(message) => message.encode(out),
      Self::Close(message) => message.encode(out),
      Self::Sync => write::empty(out, b'S'),
      Self::Flush => write::empty(out, b'H'),
      Self::Terminate => write::empty(out, b'X'),
      Self::CopyData(data) => {
        let pos = write::begin(out, Some(b'd'));
        out.extend_from_slice(data);
        write::end(out, pos)
      }
      Self::CopyDone => write::empty(out, b'c'),
      Self::CopyFail { message } => encode_cstr_message(out, b'f', message),
      Self::PasswordMessage(message) => {
        let pos = write::begin(out, Some(b'p'));
        write::cstr_raw(out, message.password)?;
        write::end(out, pos)
      }
      Self::SaslInitialResponse(message) => message.encode(out),
      Self::SaslResponse(message) => {
        let pos = write::begin(out, Some(b'p'));
        out.extend_from_slice(message.data);
        write::end(out, pos)
      }
    }
  }
}

/// Decodes a `Parse` frame body directly into `dst`, reusing its inline or heap
/// `SmallVec` capacity without boxing [`ParseBody::Full`].
pub fn decode_parse_into<'a>(dst: &mut ParseMessage<'a>, body: &'a [u8]) -> Result<()> {
  let mut r = Reader::new(body);
  ParseMessage::decode_into_reader(dst, &mut r)
}

/// Decodes a `Bind` frame body directly into `dst`, reusing its inline or heap
/// `SmallVec` capacities without boxing [`BindBody::Full`].
pub fn decode_bind_into<'a>(dst: &mut BindMessage<'a>, body: &'a [u8]) -> Result<()> {
  let mut r = Reader::new(body);
  BindMessage::decode_into_reader(dst, &mut r)
}

impl<'a> ParseMessage<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let mut msg = Self::default();
    Self::decode_into_reader(&mut msg, r)?;
    Ok(msg)
  }

  fn decode_into_reader(dst: &mut Self, r: &mut Reader<'a>) -> Result<()> {
    let statement = r.cstr()?;
    let query = r.cstr()?;
    let count = check_param_count(r.u16()?, "parameter count")?;
    // Each OID needs four bytes, so cap the reservation by the body remainder.
    dst.param_oid_li.clear();
    dst.param_oid_li.reserve(count.min(r.remaining() / 4));
    for _ in 0..count {
      dst.param_oid_li.push(Oid::new(r.u32()?));
    }
    r.finish()?;
    dst.statement = statement;
    dst.query = query;
    Ok(())
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'P'));
    write::cstr(out, self.statement)?;
    write::cstr(out, self.query)?;
    write::u16(out, write::count_u16(self.param_oid_li.len())?);
    for oid in &self.param_oid_li {
      write::u32(out, oid.get());
    }
    write::end(out, pos)
  }
}

impl<'a> BindMessage<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let mut msg = Self::default();
    Self::decode_into_reader(&mut msg, r)?;
    Ok(msg)
  }

  fn decode_into_reader(dst: &mut Self, r: &mut Reader<'a>) -> Result<()> {
    let portal = r.cstr()?;
    let statement = r.cstr()?;
    decode_format_li_into(r, &mut dst.param_format_li)?;
    let count = check_param_count(r.u16()?, "parameter count")?;
    // Each value starts with a four byte length field.
    dst.param_li.clear();
    dst.param_li.reserve(count.min(r.remaining() / 4));
    for _ in 0..count {
      let value = match nullable_len(r.i32()?, "parameter length")? {
        Some(len) => Some(r.take(len)?),
        None => None,
      };
      dst.param_li.push(value);
    }
    decode_format_li_into(r, &mut dst.result_format_li)?;
    r.finish()?;
    dst.portal = portal;
    dst.statement = statement;
    Ok(())
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'B'));
    write::cstr(out, self.portal)?;
    write::cstr(out, self.statement)?;
    encode_format_li(out, &self.param_format_li)?;
    write::u16(out, write::count_u16(self.param_li.len())?);
    for value in &self.param_li {
      match value {
        Some(raw) => {
          write::i32(
            out,
            i32::try_from(raw.len()).map_err(|_| ProtoError::TooLarge)?,
          );
          out.extend_from_slice(raw);
        }
        None => write::i32(out, -1),
      }
    }
    encode_format_li(out, &self.result_format_li)?;
    write::end(out, pos)
  }
}

impl<'a> DescribeMessage<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let target = StatementOrPortal::from_byte(r.u8()?)?;
    let name = r.cstr()?;
    r.finish()?;
    Ok(Self { target, name })
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'D'));
    write::u8(out, self.target.as_byte());
    write::cstr(out, self.name)?;
    write::end(out, pos)
  }
}

impl<'a> ExecuteMessage<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let portal = r.cstr()?;
    let max_row = r.i32()?;
    if max_row < 0 {
      return Err(ProtoError::BadNumber("row limit", i64::from(max_row)));
    }
    r.finish()?;
    Ok(Self {
      portal,
      max_row: max_row as u32,
    })
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'E'));
    write::cstr(out, self.portal)?;
    // The wire field is Int32, so values above the signed range are invalid.
    let max_row = i32::try_from(self.max_row)
      .map_err(|_| ProtoError::BadNumber("row limit", i64::from(self.max_row)))?;
    write::i32(out, max_row);
    write::end(out, pos)
  }
}

impl<'a> CloseMessage<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let target = StatementOrPortal::from_byte(r.u8()?)?;
    let name = r.cstr()?;
    r.finish()?;
    Ok(Self { target, name })
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'C'));
    write::u8(out, self.target.as_byte());
    write::cstr(out, self.name)?;
    write::end(out, pos)
  }
}

impl<'a> SaslInitialResponse<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let mechanism = r.cstr()?;
    let data = match nullable_len(r.i32()?, "SASL response length")? {
      Some(len) => Some(r.take(len)?),
      None => None,
    };
    r.finish()?;
    Ok(Self { mechanism, data })
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'p'));
    write::cstr(out, self.mechanism)?;
    match self.data {
      Some(data) => {
        write::i32(
          out,
          i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        out.extend_from_slice(data);
      }
      None => write::i32(out, -1),
    }
    write::end(out, pos)
  }
}

fn decode_format_li_into<'a>(
  r: &mut Reader<'a>,
  format_li: &mut SmallVec<[FormatCode; FORMAT_INLINE]>,
) -> Result<()> {
  let count = check_param_count(r.u16()?, "format count")?;
  format_li.clear();
  format_li.reserve(count.min(r.remaining() / 2));
  for _ in 0..count {
    let code = r.i16()?;
    format_li.push(FormatCode::from_i16(code).ok_or(ProtoError::BadValue("format code"))?);
  }
  Ok(())
}

fn encode_format_li(out: &mut Vec<u8>, format_li: &[FormatCode]) -> Result<()> {
  write::u16(out, write::count_u16(format_li.len())?);
  for format in format_li {
    write::i16(out, format.as_i16());
  }
  Ok(())
}

fn encode_cstr_message(out: &mut Vec<u8>, tag: u8, value: &str) -> Result<()> {
  let pos = write::begin(out, Some(tag));
  write::cstr(out, value)?;
  write::end(out, pos)
}
