//! Startup phase packets: `StartupMessage`, `SSLRequest`, `GSSENCRequest` and
//! `CancelRequest`.

use core::{fmt, iter::from_fn, mem::size_of, str::from_utf8};

use itoa::Buffer;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I32, U32},
};

use crate::{
  buf::{Reader, startup_len, startup_need, write},
  error::{ProtoError, Result},
  limit::MAX_STARTUP_PACKET_LEN,
};

/// Protocol 3.0 wire code.
pub const PROTOCOL_VERSION_3: i32 = 0x0003_0000;
/// Protocol 3.2 wire code, which extends the cancel secret to 256 bytes.
pub const PROTOCOL_VERSION_3_2: i32 = 0x0003_0002;
/// Request code of `CancelRequest`.
pub const CANCEL_REQUEST_CODE: u32 = 80_877_102;
/// Request code of `SSLRequest`.
pub const SSL_REQUEST_CODE: u32 = 80_877_103;
/// Request code of `GSSENCRequest`.
pub const GSSENC_REQUEST_CODE: u32 = 80_877_104;

/// Smallest cancel secret a client may send.
pub const MIN_CANCEL_SECRET_LEN: usize = 4;
/// Largest cancel secret protocol 3.2 allows.
pub const MAX_CANCEL_SECRET_LEN: usize = 256;
/// Bytes of a `CancelRequest` before the variable secret: length, code and pid.
const CANCEL_FIXED_LEN: usize = 12;

/// Fixed big-endian prefix shared by every startup packet.
#[repr(C)]
#[derive(FromBytes, Immutable, KnownLayout, Unaligned)]
struct StartupHead {
  len: U32,
  code: U32,
}

const _: () = assert!(size_of::<StartupHead>() == 8);

/// Fixed big-endian `CancelRequest` prefix before the variable secret.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct CancelFixed {
  len: U32,
  code: U32,
  pid: I32,
}

const _: () = assert!(size_of::<CancelFixed>() == CANCEL_FIXED_LEN);

/// Reserved major version PostgreSQL uses to reject invalid request codes.
const RESERVED_INVALID_MAJOR: u16 = 1_234;
/// First byte of a TLS ClientHello record.
const FIRST_TLS_HANDSHAKE_BYTE: u8 = 0x16;

/// `server_version` reported by the PG 19 startup sequence.
pub const SERVER_VERSION: &str = "19.0";
/// `server_version_num` reported by the PG 19 startup sequence.
pub const SERVER_VERSION_NUM: &str = "190000";
/// `server_encoding` reported by the PG 19 startup sequence.
pub const SERVER_ENCODING: &str = "UTF8";
/// `client_encoding` reported by the PG 19 startup sequence.
pub const CLIENT_ENCODING: &str = "UTF8";
/// `standard_conforming_strings` reported by the PG 19 startup sequence.
pub const STANDARD_CONFORMING_STRINGS: &str = "on";
/// `integer_datetimes` reported by the PG 19 startup sequence.
pub const INTEGER_DATETIMES: &str = "on";
/// `DateStyle` reported by the PG 19 startup sequence.
pub const DATE_STYLE: &str = "ISO, MDY";
/// `TimeZone` reported by the PG 19 startup sequence.
pub const TIME_ZONE: &str = "UTC";

/// Parameter status values a PG 19 server reports after authentication.
pub const PG19_PARAMETER_STATUS: [(&str, &str); 8] = [
  ("server_version", SERVER_VERSION),
  ("server_version_num", SERVER_VERSION_NUM),
  ("server_encoding", SERVER_ENCODING),
  ("client_encoding", CLIENT_ENCODING),
  ("standard_conforming_strings", STANDARD_CONFORMING_STRINGS),
  ("integer_datetimes", INTEGER_DATETIMES),
  ("DateStyle", DATE_STYLE),
  ("TimeZone", TIME_ZONE),
];

/// Major and minor protocol version packed into the startup code.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ProtocolVersion(u32);

impl ProtocolVersion {
  /// Builds a version from its parts.
  #[inline]
  pub const fn new(major: u16, minor: u16) -> Self {
    Self(((major as u32) << 16) | minor as u32)
  }

  /// Major version.
  #[inline]
  pub const fn major(self) -> u16 {
    (self.0 >> 16) as u16
  }

  /// Minor version.
  #[inline]
  pub const fn minor(self) -> u16 {
    self.0 as u16
  }

  /// Packed wire value.
  #[inline]
  pub const fn as_u32(self) -> u32 {
    self.0
  }

  /// Rebuilds a version from its packed wire value.
  #[inline]
  pub const fn from_u32(value: u32) -> Self {
    Self(value)
  }
}

impl fmt::Debug for ProtocolVersion {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(Buffer::new().format(self.major()))?;
    f.write_str(".")?;
    f.write_str(Buffer::new().format(self.minor()))
  }
}

impl fmt::Display for ProtocolVersion {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

/// Validated startup parameters as `name\0value` pairs.
///
/// The slice keeps the last NUL of the packet out, so iteration always yields
/// complete pairs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StartupParam<'a> {
  raw: &'a str,
}

impl<'a> StartupParam<'a> {
  /// Parses and validates a NUL-terminated `StartupMessage` parameter body.
  #[inline]
  pub fn parse(body: &'a [u8]) -> Result<Self> {
    parse_param(body)
  }

  /// Iterates over parameters in wire order.
  pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a str)> + '_ {
    let mut part_iter = self.raw.split_terminator('\0');
    from_fn(move || Some((part_iter.next()?, part_iter.next()?)))
  }

  /// Value of the last parameter named `name`.
  ///
  /// PostgreSQL lets a later duplicate override an earlier one, so the final
  /// occurrence wins.
  pub fn get(&self, name: &str) -> Option<&'a str> {
    self
      .iter()
      .filter_map(|(key, value)| (key == name).then_some(value))
      .last()
  }

  /// `user` parameter.
  #[inline]
  pub fn user(&self) -> Option<&'a str> {
    self.get("user")
  }

  /// `database` parameter.
  #[inline]
  pub fn database(&self) -> Option<&'a str> {
    self.get("database")
  }

  /// `options` parameter.
  #[inline]
  pub fn option(&self) -> Option<&'a str> {
    self.get("options")
  }

  /// `application_name` parameter.
  #[inline]
  pub fn application_name(&self) -> Option<&'a str> {
    self.get("application_name")
  }

  /// Explicit `org` startup parameter.
  #[inline]
  pub fn org(&self) -> Option<&'a str> {
    self.get("org")
  }

  /// `replication` mode requested by `pg_recvlogical` or a logical worker.
  #[inline]
  pub fn replication(&self) -> Option<&'a str> {
    self.get("replication")
  }

  /// Whether no parameters are present.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.raw.is_empty()
  }

  /// Number of parameters.
  #[inline]
  pub fn len(&self) -> usize {
    self.raw.split_terminator('\0').count() / 2
  }
}

/// Builder that keeps parameter bytes alive while a packet borrows them.
#[derive(Debug, Clone, Default)]
pub struct StartupParamBuilder {
  raw: String,
}

impl StartupParamBuilder {
  /// Creates an empty builder.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Appends a parameter. Both name and value must be free of NUL bytes.
  pub fn insert(&mut self, name: &str, value: &str) -> Result<()> {
    if name.is_empty() {
      return Err(ProtoError::BadValue("startup parameter name"));
    }
    if name.as_bytes().contains(&0) || value.as_bytes().contains(&0) {
      return Err(ProtoError::EmbeddedNul("startup parameter"));
    }
    self.raw.push_str(name);
    self.raw.push('\0');
    self.raw.push_str(value);
    self.raw.push('\0');
    Ok(())
  }

  /// Borrows the accumulated parameters.
  #[inline]
  pub fn as_param(&self) -> StartupParam<'_> {
    StartupParam { raw: &self.raw }
  }
}

/// A packet received before the regular message flow starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeStartupPacket<'a> {
  /// Normal connection request carrying the protocol version and parameters.
  StartupMessage {
    /// Requested protocol version.
    version: ProtocolVersion,
    /// Connection parameters.
    param: StartupParam<'a>,
  },
  /// SSL/TLS negotiation request.
  ///
  /// `direct` is set when a TLS ClientHello arrived instead of a
  /// length-prefixed packet; the bytes are then left unconsumed for the TLS
  /// layer.
  SslRequest {
    /// Whether the first byte was a TLS handshake record.
    direct: bool,
  },
  /// GSSAPI encryption request.
  GssEncRequest,
  /// Cancellation of a running query.
  CancelRequest {
    /// Backend process id.
    process_id: i32,
    /// Secret key issued with `BackendKeyData`; protocol 3.0 sends four bytes
    /// and protocol 3.2 up to 256.
    secret: &'a [u8],
  },
}

impl<'a> FeStartupPacket<'a> {
  /// Decodes one packet from the front of `input`.
  ///
  /// Returns `Ok(None)` without consuming input when the packet is
  /// incomplete.
  pub fn parse(input: &mut &'a [u8]) -> Result<Option<Self>> {
    if input.first() == Some(&FIRST_TLS_HANDSHAKE_BYTE) {
      return Ok(Some(Self::SslRequest { direct: true }));
    }
    let Some(total) = startup_len(input, MAX_STARTUP_PACKET_LEN)? else {
      return Ok(None);
    };
    let packet = Self::parse_one(&input[..total])?;
    *input = &input[total..];
    Ok(Some(packet))
  }

  /// Decodes exactly one complete packet.
  pub fn parse_one(raw: &'a [u8]) -> Result<Self> {
    let Some(total) = startup_need(raw, MAX_STARTUP_PACKET_LEN)? else {
      return Err(ProtoError::Eof {
        need: 8,
        got: raw.len(),
      });
    };
    if raw.len() < total {
      return Err(ProtoError::Eof {
        need: total,
        got: raw.len(),
      });
    }
    if raw.len() != total {
      return Err(ProtoError::Trailing(raw.len() - total));
    }
    let (head, body) = StartupHead::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: 8,
      got: raw.len(),
    })?;
    let code = head.code.get();
    match code {
      CANCEL_REQUEST_CODE => {
        let bad_len = u32::try_from(total).map_err(|_| ProtoError::TooLarge)?;
        let secret_len = total
          .checked_sub(CANCEL_FIXED_LEN)
          .ok_or(ProtoError::BadLength(bad_len))?;
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret_len) {
          return Err(ProtoError::BadLength(bad_len));
        }
        let (fixed, secret) =
          CancelFixed::ref_from_prefix(raw).map_err(|_| ProtoError::BadLength(bad_len))?;
        Ok(Self::CancelRequest {
          process_id: fixed.pid.get(),
          secret,
        })
      }
      SSL_REQUEST_CODE => {
        if !body.is_empty() {
          return Err(ProtoError::Trailing(body.len()));
        }
        Ok(Self::SslRequest { direct: false })
      }
      GSSENC_REQUEST_CODE => {
        if !body.is_empty() {
          return Err(ProtoError::Trailing(body.len()));
        }
        Ok(Self::GssEncRequest)
      }
      _ => {
        let version = ProtocolVersion::from_u32(code);
        if version.major() == RESERVED_INVALID_MAJOR {
          return Err(ProtoError::BadNumber(
            "startup request code",
            i64::from(code),
          ));
        }
        let param = parse_param(body)?;
        Ok(Self::StartupMessage { version, param })
      }
    }
  }

  /// Appends the encoded packet to `out`.
  ///
  /// On failure the buffer is truncated back to its starting length.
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
      Self::StartupMessage { version, param } => {
        let pos = write::begin(out, None);
        write::u32(out, version.as_u32());
        for (name, value) in param.iter() {
          write::cstr(out, name)?;
          write::cstr(out, value)?;
        }
        out.push(0);
        write::end(out, pos)
      }
      Self::SslRequest { .. } => {
        let pos = write::begin(out, None);
        write::u32(out, SSL_REQUEST_CODE);
        write::end(out, pos)
      }
      Self::GssEncRequest => {
        let pos = write::begin(out, None);
        write::u32(out, GSSENC_REQUEST_CODE);
        write::end(out, pos)
      }
      Self::CancelRequest { process_id, secret } => {
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
          return Err(ProtoError::BadValue("cancel secret"));
        }
        let total = CANCEL_FIXED_LEN + secret.len();
        let len = u32::try_from(total).map_err(|_| ProtoError::TooLarge)?;
        let head = CancelFixed {
          len: U32::new(len),
          code: U32::new(CANCEL_REQUEST_CODE),
          pid: I32::new(*process_id),
        };
        out.extend_from_slice(head.as_bytes());
        out.extend_from_slice(secret);
        Ok(())
      }
    }
  }
}

fn parse_param<'a>(body: &'a [u8]) -> Result<StartupParam<'a>> {
  // Every `name\0value\0` pair must be followed by the packet-terminating NUL.
  let mut r = Reader::new(body);
  loop {
    let key = r.cstr()?;
    if key.is_empty() {
      break;
    }
    r.cstr()?;
  }
  r.finish()?;
  // `r` consumed the final NUL, so the borrowed parameter text excludes it.
  let raw = from_utf8(&body[..body.len() - 1])?;
  Ok(StartupParam { raw })
}
