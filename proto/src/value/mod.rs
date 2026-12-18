//! Text and binary codecs for [`Datum`], including extension integers.
//!
//! Integer text is written with [`itoa`], float text with [`zmij`], and every
//! scalar writes straight into the caller's buffer. Scalars are split into
//! `temporal`, `numeric` and `net` submodules, while `array` owns the flat
//! `SqlArray` text and binary codecs.

mod array;
mod decode;
mod net;
mod numeric;
mod record;
mod temporal;

use core::{
  fmt::{self, Write as _},
  iter::repeat_n,
  result::Result as StdResult,
  str::{self, FromStr},
};
use std::net::IpAddr;

use anydb_base::{
  Datum, JsonbDoc, MAX_SMALL_SCALE, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayBuilder,
  SqlArrayRef, SqlDecimal, SqlInterval, SqlType, write_date, write_time, write_time_tz,
};
use anydb_int::{
  ExtInt, Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128,
};
pub use array::{
  decode_array_binary, decode_array_text, decode_pg_array_binary, decode_pg_array_binary_with,
  decode_pg_array_text, encode_array_binary, encode_array_text, write_pg_array_binary,
  write_pg_array_binary_oid,
};
use ipnet::IpNet;
use itoa::Buffer as ItoaBuffer;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
  tz::{Offset, TimeZone},
};
use memchr::memchr;
use net::{parse_inet, read_inet_binary, require_cidr, write_cidr, write_inet, write_inet_binary};
use numeric::{read_numeric_binary, write_numeric_binary, write_numeric_text};
pub use record::{
  ArrayDimHead, ArrayHead, RECORD_ARRAY_OID, RECORD_OID, RecordArrayData, RecordField,
  RecordFieldHead, RecordFieldValue, RecordHead, UNKNOWN_OID, decode_record_array_binary,
  decode_record_binary, encode_record_array_binary, encode_record_array_shaped,
  encode_record_binary,
};
use smallvec::SmallVec;
use temporal::{
  decode_timestamp, parse_date, parse_interval, parse_time_of_day, parse_time_tz, parse_timestamp,
  parse_timestamp_tz, write_timestamp,
};
use uuid::Uuid;
use zmij::Buffer as ZmijBuffer;

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
  oid::{FormatCode, type_oid},
  repl::PgLsn,
};

/// Days from the Unix epoch (1970-01-01) to the PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_UNIX_DAY: i32 = 10_957;

/// Microseconds between the Unix epoch and the PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_UNIX_MICRO: i64 = 946_684_800_000_000;

/// IPv4 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET: u8 = 2;
/// IPv6 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET6: u8 = 3;

/// Adapts a byte buffer to `core::fmt::Write` so values format without a heap
/// intermediate.
struct VecWriter<'a>(&'a mut Vec<u8>);

impl fmt::Write for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

impl JiffWrite for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> StdResult<(), JiffError> {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Writes a scalar in PostgreSQL text format.
pub fn encode_datum_text(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(if value { b't' } else { b'f' }),
    Datum::Int1(value) => push_int(out, value),
    Datum::Uint1(value) => push_int(out, value),
    Datum::Int2(value) => push_int(out, value),
    Datum::Uint2(value) => push_int(out, value),
    Datum::Int4(value) => push_int(out, value),
    Datum::Uint4(value) => push_int(out, value),
    Datum::Int8(value) => push_int(out, value),
    Datum::Uint8(value) => push_int(out, value),
    Datum::Int128(value) => push_int(out, value.get()),
    Datum::Uint128(value) => push_int(out, value.get()),
    Datum::Float4(value) => write_f32(out, value),
    Datum::Float8(value) => write_f64(out, value),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => write_bytea(out, value),
    Datum::Uuid(value) => write_uuid(out, value.as_bytes()),
    Datum::Timestamp(value) => write_timestamp(out, value)?,
    Datum::Date(epoch_day) => {
      write_date(&mut VecWriter(out), epoch_day).map_err(|_| ProtoError::BadValue("date"))?
    }
    Datum::Time(micro) => {
      write_time(&mut VecWriter(out), micro).map_err(|_| ProtoError::BadValue("time"))?
    }
    Datum::TimeTz(micro, offset) => write_time_tz(&mut VecWriter(out), micro, offset)
      .map_err(|_| ProtoError::BadValue("timetz"))?,
    Datum::Interval(value) => {
      write!(VecWriter(out), "{value}").map_err(|_| ProtoError::BadValue("interval"))?;
    }
    Datum::Vector(value) => write_vector(out, value),
    Datum::Oid(value) => push_int(out, value),
    Datum::Jsonb(view) => view.write_json(out),
    Datum::Inet(value) => write_inet(out, &value)?,
    Datum::Numeric(value) => write_numeric_text(out, value)?,
    Datum::Array(arr) => arr.write_pg_text(out),
  }
  Ok(())
}

/// Writes a scalar in PostgreSQL binary format.
pub fn encode_datum_binary(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(u8::from(value)),
    Datum::Int1(value) => out.push(value as u8),
    Datum::Uint1(value) => out.push(value),
    Datum::Int2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int128(value) => out.extend_from_slice(&value.get().to_be_bytes()),
    Datum::Uint128(value) => out.extend_from_slice(&value.get().to_be_bytes()),
    Datum::Float4(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Float8(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => out.extend_from_slice(value),
    Datum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Timestamp(value) => {
      let micro = value
        .as_microsecond()
        .checked_sub(PG_EPOCH_UNIX_MICRO)
        .ok_or(ProtoError::BadValue("timestamp"))?;
      out.extend_from_slice(&micro.to_be_bytes());
    }
    Datum::Date(epoch_day) => {
      let pg_day = epoch_day
        .checked_sub(PG_EPOCH_UNIX_DAY)
        .ok_or(ProtoError::BadValue("date"))?;
      out.extend_from_slice(&pg_day.to_be_bytes());
    }
    Datum::Time(micro) => out.extend_from_slice(&micro.to_be_bytes()),
    Datum::TimeTz(micro, offset) => {
      out.extend_from_slice(&micro.to_be_bytes());
      // PostgreSQL's `timetz` zone is seconds west of UTC.
      let zone = offset.checked_neg().ok_or(ProtoError::BadValue("timetz"))?;
      out.extend_from_slice(&zone.to_be_bytes());
    }
    Datum::Interval(value) => {
      out.extend_from_slice(&value.micro.to_be_bytes());
      out.extend_from_slice(&value.day.to_be_bytes());
      out.extend_from_slice(&value.month.to_be_bytes());
    }
    Datum::Vector(value) => {
      let dim = u16::try_from(value.len()).map_err(|_| ProtoError::BadValue("vector"))?;
      out.extend_from_slice(&dim.to_be_bytes());
      out.extend_from_slice(&0_u16.to_be_bytes());
      for item in value {
        out.extend_from_slice(&item.to_bits().to_be_bytes());
      }
    }
    Datum::Oid(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Jsonb(view) => {
      // The binary `jsonb` format starts with a version byte.
      out.push(1);
      view.write_json(out);
    }
    Datum::Inet(value) => write_inet_binary(out, &value, false),
    Datum::Numeric(value) => write_numeric_binary(out, value)?,
    Datum::Array(arr) => write_pg_array_binary(arr, out)?,
  }
  Ok(())
}

/// Writes a `vector` value in pgvector's text form: `[x,y,z]`.
fn write_vector(out: &mut Vec<u8>, value: &[f32]) {
  let mut buf = ZmijBuffer::new();
  out.push(b'[');
  for (index, item) in value.iter().enumerate() {
    if index != 0 {
      out.push(b',');
    }
    out.extend_from_slice(buf.format(*item).as_bytes());
  }
  out.push(b']');
}

/// Writes a scalar in the requested wire format.
#[inline]
pub fn encode_datum(datum: Datum<'_>, format: FormatCode, out: &mut Vec<u8>) -> Result<()> {
  match format {
    FormatCode::Text => encode_datum_text(datum, out),
    FormatCode::Binary => encode_datum_binary(datum, out),
  }
}

/// Writes a scalar in the requested wire format, using the column type where
/// `Datum` alone cannot distinguish it.
///
/// Two cases need the column type: `inet` versus `cidr` both arrive as
/// [`Datum::Inet`], but their text prefix and binary `is_cidr` flag differ; and
/// `timestamptz` shares [`Datum::Timestamp`], but its text form appends the
/// `+00` UTC offset.
pub fn encode_datum_typed(
  sql_type: SqlType,
  datum: Datum<'_>,
  format: FormatCode,
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_datum_typed_tz(sql_type, datum, format, out, None)
}

/// Session time zone prepared once and reused for every result cell.
///
/// The wrapper keeps the wire codec independent from the engine's dependency
/// graph while still parsing an IANA name or numeric offset only once.
#[derive(Debug, Clone)]
pub struct TimeZoneSpec(TimeZone);

impl TimeZoneSpec {
  /// Parses an IANA name or numeric offset, falling back to UTC.
  pub fn parse(raw: &str) -> Self {
    let raw = raw.trim();
    if let Ok(zone) = TimeZone::get(raw) {
      return Self(zone);
    }
    if let Some(zone) = parse_fixed_offset(raw) {
      return Self(zone);
    }
    // `UTC+8` and `GMT-5` are POSIX zones, whose offset sign is inverted.
    if let Ok(zone) = TimeZone::posix(raw) {
      return Self(zone);
    }
    Self(TimeZone::UTC)
  }

  /// Fixed-offset zone built from seconds east of UTC.
  pub fn from_seconds(sec: i32) -> Option<Self> {
    Offset::from_seconds(sec)
      .ok()
      .map(|offset| Self(TimeZone::fixed(offset)))
  }
}

/// Strict ISO numeric UTC offset parser, shared in shape with the expression
/// crate: `[+-]H`, `[+-]HH`, `[+-]HHMM`, `[+-]H:MM[:SS]`. Minute and second
/// segments must be two unsigned digits, so `+08:-30` and a fourth `:` segment
/// are rejected. The `UTC+8`/`GMT-5` spellings are POSIX zones with the
/// opposite sign convention and are handled by [`TimeZone::posix`] instead.
fn parse_fixed_offset(raw: &str) -> Option<TimeZone> {
  let raw = raw.trim();
  let (sign, rest) = if let Some(rest) = raw.strip_prefix('+') {
    (1_i32, rest)
  } else {
    (-1_i32, raw.strip_prefix('-')?)
  };
  let mut part_iter = rest.split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next();
  let second_text = part_iter.next();
  if part_iter.next().is_some() {
    return None;
  }
  let (hour, minute, sec) = match (minute_text, second_text) {
    (None, None) if hour_text.len() == 4 && hour_text.bytes().all(|b| b.is_ascii_digit()) => (
      hour_text[..2].parse().ok()?,
      hour_text[2..].parse().ok()?,
      0,
    ),
    (None, None) => (parse_offset_hour(hour_text)?, 0, 0),
    (Some(minute), None) => (parse_offset_hour(hour_text)?, parse_offset_pair(minute)?, 0),
    (Some(minute), Some(sec)) => (
      parse_offset_hour(hour_text)?,
      parse_offset_pair(minute)?,
      parse_offset_pair(sec)?,
    ),
    (None, Some(_)) => return None,
  };
  if hour > 15 || minute > 59 || sec > 59 {
    return None;
  }
  let total = sign * (hour * 3_600 + minute * 60 + sec);
  Offset::from_seconds(total).ok().map(TimeZone::fixed)
}

/// Parses one or two unsigned hour digits.
fn parse_offset_hour(text: &str) -> Option<i32> {
  if text.is_empty() || text.len() > 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}

/// Parses exactly two unsigned minute or second digits.
fn parse_offset_pair(text: &str) -> Option<i32> {
  if text.len() != 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}

/// Writes a scalar in the requested wire format under a session time zone.
///
/// `timestamptz` text carries the numeric offset of `time_zone`; `None` keeps
/// the stateless UTC rendering.
pub fn encode_datum_typed_tz(
  sql_type: SqlType,
  datum: Datum<'_>,
  format: FormatCode,
  out: &mut Vec<u8>,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  if let Some(actual) = datum.sql_type()
    && !datum_matches(sql_type, actual)
    // An `unknown` declaration defers to the concrete element type carried by
    // a packed array value.
    && !(sql_type == SqlType::Unknown && matches!(datum, Datum::Array(_)))
  {
    return Err(ProtoError::BadValue("datum type"));
  }
  // A text-like array such as `name[]` or `text[]` shares one storage layout,
  // and a composite array keeps an opaque payload; the declared element OID is
  // written by the array encoder, so equivalent payloads are accepted here.
  if let Datum::Array(arr) = datum
    && let Some(expected_elem) = sql_type.array_element()
    && arr.elem_type() != expected_elem
    && !array_elem_compatible(expected_elem, arr.elem_type())
  {
    return Err(ProtoError::BadValue("array element type"));
  }
  if let Datum::Timestamp(value) = datum
    && sql_type == SqlType::TimestampTz
    && format == FormatCode::Text
  {
    write_timestamp_tz(out, value, time_zone)?;
    return Ok(());
  }
  if let Datum::Array(arr) = datum
    && format == FormatCode::Text
    && let Some(elem_type) = typed_array_elem(sql_type, arr.elem_type())
  {
    write_typed_array_text(arr, Some(elem_type), out, time_zone)?;
    return Ok(());
  }
  match (sql_type, format, datum) {
    (SqlType::Bit | SqlType::VarBit, FormatCode::Binary, Datum::Text(bits)) => {
      write_bit_binary(out, bits)
    }
    (SqlType::PgLsn, FormatCode::Text, Datum::Uint8(raw)) => {
      write!(VecWriter(out), "{}", PgLsn(raw)).map_err(|_| ProtoError::BadValue("pg lsn"))
    }
    (SqlType::Cidr, FormatCode::Text, Datum::Inet(net)) => write_cidr(out, &net),
    (SqlType::Cidr, FormatCode::Binary, Datum::Inet(net)) => {
      // `cidr_recv` rejects host bits, so truncate before encoding.
      write_inet_binary(out, &net.trunc(), true);
      Ok(())
    }
    (SqlType::Inet, FormatCode::Text, Datum::Inet(net)) => write_inet(out, &net),
    (_, FormatCode::Binary, Datum::Array(arr)) if sql_type.is_array() => {
      let elem_oid = sql_type
        .array_element()
        .map_or_else(|| type_oid(arr.elem_type()), type_oid);
      write_pg_array_binary_oid(arr, elem_oid.0, out)
    }
    _ => encode_datum(datum, format, out),
  }
}

/// Whether a packed array element may stand in for a declared element type.
fn array_elem_compatible(expected: SqlType, actual: SqlType) -> bool {
  fn text_like(ty: SqlType) -> bool {
    matches!(
      ty,
      SqlType::Text
        | SqlType::Varchar
        | SqlType::Bpchar
        | SqlType::Char
        | SqlType::Name
        | SqlType::Cstring
        | SqlType::Unknown
    )
  }
  expected == actual
    || (text_like(expected) && text_like(actual))
    || (expected == SqlType::Record
      && matches!(
        actual,
        SqlType::Bytea | SqlType::Text | SqlType::Unknown | SqlType::Record
      ))
}

/// Renders a `timestamptz` as wall-clock text plus its numeric UTC offset.
fn write_timestamp_tz(
  out: &mut Vec<u8>,
  timestamp: Timestamp,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  let Some(time_zone) = time_zone else {
    write_timestamp(out, timestamp)?;
    out.extend_from_slice(b"+00");
    return Ok(());
  };
  let offset = time_zone.0.to_offset(timestamp).seconds();
  let local_micro = timestamp
    .as_microsecond()
    .checked_add(i64::from(offset).saturating_mul(1_000_000))
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  let local =
    Timestamp::from_microsecond(local_micro).map_err(|_| ProtoError::BadValue("timestamptz"))?;
  write_timestamp(out, local)?;
  write_utc_offset(out, offset);
  Ok(())
}

/// Appends one PostgreSQL numeric UTC offset, such as `+08` or `-05:30`.
fn write_utc_offset(out: &mut Vec<u8>, offset: i32) {
  let sign = if offset < 0 { '-' } else { '+' };
  let abs = offset.unsigned_abs();
  let hour = abs / 3_600;
  let minute = (abs % 3_600) / 60;
  let second = abs % 60;
  let _ = write!(VecWriter(out), "{sign}{hour:02}");
  if minute != 0 || second != 0 {
    let _ = write!(VecWriter(out), ":{minute:02}");
  }
  if second != 0 {
    let _ = write!(VecWriter(out), ":{second:02}");
  }
}

/// Element type whose text needs [`encode_datum_typed_tz`] rather than the
/// shared array writer.
///
/// `timestamptz[]` and `cidr[]` cannot use the shared array text writer: the
/// former appends a UTC offset and the latter truncates host bits. A
/// polymorphic `anyarray`/`unknown` declaration inherits the concrete element
/// type carried by the array value itself.
fn typed_array_elem(declared: SqlType, actual: SqlType) -> Option<SqlType> {
  match declared {
    SqlType::TimestampTzArray => Some(SqlType::TimestampTz),
    SqlType::CidrArray => Some(SqlType::Cidr),
    SqlType::AnyArray | SqlType::Unknown
      if matches!(actual, SqlType::TimestampTz | SqlType::Cidr) =>
    {
      Some(actual)
    }
    _ => None,
  }
}

/// Maximum array dimensionality, mirroring the storage codec.
const MAX_ARRAY_NDIM: usize = 6;

/// Renders an array whose elements need the typed scalar codec.
///
/// Multi-dimensional arrays keep their nested braces: `{{a,b},{c,d}}`.
fn write_typed_array_text(
  arr: SqlArrayRef<'_>,
  elem_type: Option<SqlType>,
  out: &mut Vec<u8>,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  let Some(elem_type) = elem_type else {
    return encode_datum(Datum::Array(arr), FormatCode::Text, out);
  };
  let ndim = arr.ndim();
  if ndim == 0 || arr.is_empty() {
    out.extend_from_slice(b"{}");
    return Ok(());
  }
  let mut dim_li = [0_usize; MAX_ARRAY_NDIM];
  for (index, slot) in dim_li.iter_mut().enumerate().take(ndim) {
    *slot = usize::try_from(arr.dim_len(index).unwrap_or(0)).unwrap_or(0);
  }
  let mut flat = 0_usize;
  let mut writer = TypedArrayText {
    out,
    time_zone,
    scratch: Vec::new(),
  };
  writer.dim(arr, &dim_li[..ndim], &mut flat, elem_type)
}

/// Nested typed-array text writer with one reusable element buffer.
struct TypedArrayText<'a> {
  out: &'a mut Vec<u8>,
  time_zone: Option<&'a TimeZoneSpec>,
  scratch: Vec<u8>,
}

impl TypedArrayText<'_> {
  /// Writes one nested array dimension, consuming the flat element index.
  fn dim(
    &mut self,
    arr: SqlArrayRef<'_>,
    dim_li: &[usize],
    flat: &mut usize,
    elem_type: SqlType,
  ) -> Result<()> {
    self.out.push(b'{');
    let count = dim_li.first().copied().unwrap_or(0);
    for index in 0..count {
      if index != 0 {
        self.out.push(b',');
      }
      if dim_li.len() > 1 {
        self.dim(arr, &dim_li[1..], flat, elem_type)?;
        continue;
      }
      let Some(value) = arr.get_owned(*flat) else {
        self.out.extend_from_slice(b"NULL");
        *flat += 1;
        continue;
      };
      *flat += 1;
      if matches!(value, OwnedDatum::Null) {
        self.out.extend_from_slice(b"NULL");
        continue;
      }
      self.scratch.clear();
      encode_datum_typed_tz(
        elem_type,
        value.as_datum(),
        FormatCode::Text,
        &mut self.scratch,
        self.time_zone,
      )?;
      write_quoted_array_elem(&self.scratch, self.out);
    }
    self.out.push(b'}');
    Ok(())
  }
}

/// Quotes one array element with PostgreSQL's array-literal rules.
fn write_quoted_array_elem(elem: &[u8], out: &mut Vec<u8>) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case(b"NULL")
    || elem
      .iter()
      .any(|byte| matches!(byte, b'{' | b'}' | b',' | b'"' | b'\\') || byte.is_ascii_whitespace());
  if !needs_quote {
    out.extend_from_slice(elem);
    return;
  }
  out.push(b'"');
  for &byte in elem {
    if matches!(byte, b'"' | b'\\') {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

/// Writes PostgreSQL's binary `bit`/`varbit` form: a bit count followed by
/// MSB-first packed bytes.
fn write_bit_binary(out: &mut Vec<u8>, bits: &str) -> Result<()> {
  let bit_cnt = i32::try_from(bits.len()).map_err(|_| ProtoError::BadValue("varbit"))?;
  out.extend_from_slice(&bit_cnt.to_be_bytes());
  let mut byte = 0_u8;
  let mut used = 0_u8;
  for bit in bits.bytes() {
    match bit {
      b'0' => byte <<= 1,
      b'1' => {
        byte = (byte << 1) | 1;
      }
      _ => return Err(ProtoError::BadValue("varbit")),
    }
    used += 1;
    if used == 8 {
      out.push(byte);
      byte = 0;
      used = 0;
    }
  }
  if used > 0 {
    out.push(byte << (8 - used));
  }
  Ok(())
}

/// Whether a decoded `Datum::sql_type()` value satisfies target schema type `sql_type`.
#[must_use]
pub fn datum_matches(sql_type: SqlType, actual: SqlType) -> bool {
  match sql_type {
    SqlType::Char
    | SqlType::Name
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Cstring
    | SqlType::Bit
    | SqlType::VarBit
    | SqlType::Json
    | SqlType::Unknown
    // Geometric, network-address, monetary and catalog types travel through
    // the engine as their PostgreSQL text representation.
    | SqlType::Point
    | SqlType::Lseg
    | SqlType::Path
    | SqlType::Box
    | SqlType::Polygon
    | SqlType::Line
    | SqlType::Circle
    | SqlType::MacAddr
    | SqlType::MacAddr8
    | SqlType::Money
    | SqlType::Xml
    | SqlType::AclItem
    | SqlType::Int2Vector
    | SqlType::OidVector => actual == SqlType::Text,
    SqlType::TimestampTz => actual == SqlType::Timestamp,
    SqlType::Cidr => actual == SqlType::Inet,
    SqlType::Oid => actual == SqlType::Oid || actual == SqlType::Uint4,
    SqlType::Xid | SqlType::Cid => actual == SqlType::Uint4,
    SqlType::PgLsn => actual == SqlType::Uint8,
    SqlType::AnyArray => actual == SqlType::AnyArray,
    // `record` and `record[]` parameters and results travel through the engine
    // as their opaque wire payload, so either a byte string or text satisfies
    // the declared type.
    SqlType::Record => matches!(actual, SqlType::Bytea | SqlType::Text),
    SqlType::RecordArray => {
      matches!(actual, SqlType::Bytea | SqlType::Text | SqlType::AnyArray)
    }
    // A concrete array type still accepts an array datum, whose element type
    // is carried by the packed value rather than by `Datum::sql_type()`.
    other if other.is_array() => actual == SqlType::AnyArray,
    _ => actual == sql_type,
  }
}

pub use decode::{DecodeBuf, decode_jsonb_binary, decode_jsonb_text};

#[inline]
fn raw_str(raw: &[u8]) -> Result<&str> {
  Ok(str::from_utf8(raw)?)
}

#[inline]
fn push_int<T: itoa::Integer>(out: &mut Vec<u8>, value: T) {
  out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
}

fn write_f32(out: &mut Vec<u8>, value: f32) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

fn write_f64(out: &mut Vec<u8>, value: f64) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

fn write_bytea(out: &mut Vec<u8>, raw: &[u8]) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  out.reserve(2 + raw.len() * 2);
  out.extend_from_slice(b"\\x");
  for &byte in raw {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
}

fn write_uuid(out: &mut Vec<u8>, uuid: &[u8; 16]) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  for (index, &byte) in uuid.iter().enumerate() {
    if matches!(index, 4 | 6 | 8 | 10) {
      out.push(b'-');
    }
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
}

#[inline]
fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw.try_into().map_err(|_| ProtoError::Eof {
    need: N,
    got: raw.len(),
  })
}
