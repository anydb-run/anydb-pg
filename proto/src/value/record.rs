//! Fixed binary headers of `record` composites and PostgreSQL arrays.
//!
//! Every fixed prefix is decoded from a `#[repr(C)]` `Unaligned` `zerocopy`
//! view, so a malformed peer cannot make the codec read past the frame or
//! depend on host alignment. The variable element payloads stay borrowed.

use core::mem::size_of;

use anydb_base::Oid;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I32, U32},
};

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
};

/// OID of the anonymous composite type `record`.
pub const RECORD_OID: u32 = 2249;
/// OID of the one-dimensional `record[]` array type.
pub const RECORD_ARRAY_OID: u32 = 2287;
/// OID of the polymorphic `unknown` pseudo-type used by untyped parameters.
pub const UNKNOWN_OID: u32 = 705;

/// Fixed prefix of a binary array: rank, NULL flag and element OID.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct ArrayHead {
  /// Number of dimensions.
  ndim: I32,
  /// Whether any element is SQL NULL.
  has_null: I32,
  /// OID of one element.
  elem_oid: U32,
}

impl ArrayHead {
  /// Builds one array prefix.
  #[inline]
  pub fn new(ndim: i32, has_null: bool, elem_oid: u32) -> Self {
    Self {
      ndim: I32::new(ndim),
      has_null: I32::new(i32::from(has_null)),
      elem_oid: U32::new(elem_oid),
    }
  }

  /// Number of dimensions.
  #[inline]
  pub fn ndim(self) -> i32 {
    self.ndim.get()
  }

  /// Raw NULL flag, validated by the decoders.
  #[inline]
  pub fn null_flag(self) -> i32 {
    self.has_null.get()
  }

  /// Whether the array advertises a NULL element.
  #[inline]
  pub fn has_null(self) -> bool {
    self.has_null.get() != 0
  }

  /// OID of one element.
  #[inline]
  pub fn elem_oid(self) -> u32 {
    self.elem_oid.get()
  }

  /// Borrows one array prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of one array dimension: size and lower bound.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct ArrayDimHead {
  /// Number of elements along this dimension.
  dim: I32,
  /// First valid subscript along this dimension.
  lbound: I32,
}

impl ArrayDimHead {
  /// Builds one dimension prefix.
  #[inline]
  pub fn new(dim: i32, lbound: i32) -> Self {
    Self {
      dim: I32::new(dim),
      lbound: I32::new(lbound),
    }
  }

  /// Number of elements along this dimension.
  #[inline]
  pub fn dim(self) -> i32 {
    self.dim.get()
  }

  /// First valid subscript along this dimension.
  #[inline]
  pub fn lbound(self) -> i32 {
    self.lbound.get()
  }

  /// Borrows one dimension prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of a binary composite: its column count.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct RecordHead {
  /// Number of fields that follow.
  field_cnt: I32,
}

impl RecordHead {
  /// Builds one record prefix.
  #[inline]
  pub fn new(field_cnt: i32) -> Self {
    Self {
      field_cnt: I32::new(field_cnt),
    }
  }

  /// Number of fields that follow.
  #[inline]
  pub fn field_cnt(self) -> i32 {
    self.field_cnt.get()
  }

  /// Borrows one record prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// Fixed prefix of one composite field: type OID and payload length.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct RecordFieldHead {
  /// OID of the field type.
  col_oid: U32,
  /// Payload length, or `-1` for SQL NULL.
  col_len: I32,
}

impl RecordFieldHead {
  /// Builds one field prefix.
  #[inline]
  pub fn new(col_oid: u32, col_len: i32) -> Self {
    Self {
      col_oid: U32::new(col_oid),
      col_len: I32::new(col_len),
    }
  }

  /// OID of the field type.
  #[inline]
  pub fn col_oid(self) -> u32 {
    self.col_oid.get()
  }

  /// Number of payload bytes, or `None` for SQL NULL.
  #[inline]
  pub fn col_len(self) -> Result<Option<usize>> {
    nullable_len(self.col_len.get(), "record field length")
  }

  /// Borrows one field prefix from the front of `raw`.
  #[inline]
  pub fn read(raw: &[u8]) -> Result<(Self, &[u8])> {
    let (head, rest) = Self::ref_from_prefix(raw).map_err(|_| ProtoError::Eof {
      need: size_of::<Self>(),
      got: raw.len(),
    })?;
    Ok((*head, rest))
  }
}

/// One borrowed binary composite field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordField<'a> {
  /// OID of the field type.
  pub oid: Oid,
  /// Binary payload, or `None` for SQL NULL.
  pub payload: Option<&'a [u8]>,
}

impl<'a> RecordField<'a> {
  /// Builds one field.
  #[inline]
  pub const fn new(oid: Oid, payload: Option<&'a [u8]>) -> Self {
    Self { oid, payload }
  }
}

/// One owned binary composite field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordFieldValue {
  /// OID of the field type.
  pub oid: Oid,
  /// Binary payload, or `None` for SQL NULL.
  pub payload: Option<Vec<u8>>,
}

impl RecordFieldValue {
  /// Builds one owned field.
  #[inline]
  pub const fn new(oid: Oid, payload: Option<Vec<u8>>) -> Self {
    Self { oid, payload }
  }
}

/// Appends one binary composite in PostgreSQL `record` wire format.
pub fn encode_record_binary(field_li: &[RecordField<'_>], out: &mut Vec<u8>) -> Result<()> {
  let field_cnt = i32::try_from(field_li.len()).map_err(|_| ProtoError::TooLarge)?;
  out.extend_from_slice(RecordHead::new(field_cnt).as_bytes());
  for field in field_li {
    let (col_len, payload): (i32, &[u8]) = match field.payload {
      None => (-1, &[]),
      Some(payload) => (
        i32::try_from(payload.len()).map_err(|_| ProtoError::TooLarge)?,
        payload,
      ),
    };
    out.extend_from_slice(RecordFieldHead::new(field.oid.get(), col_len).as_bytes());
    out.extend_from_slice(payload);
  }
  Ok(())
}

/// Decodes one binary composite in PostgreSQL `record` wire format.
pub fn decode_record_binary(raw: &[u8]) -> Result<Vec<RecordFieldValue>> {
  let (head, mut rest) = RecordHead::read(raw)?;
  let field_cnt = usize::try_from(head.field_cnt())
    .map_err(|_| ProtoError::BadNumber("record field count", i64::from(head.field_cnt())))?;
  if field_cnt > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "record field count",
      len: field_cnt,
    });
  }
  let mut field_li = Vec::with_capacity(field_cnt);
  for _ in 0..field_cnt {
    let (head, tail) = RecordFieldHead::read(rest)?;
    let len = head.col_len()?;
    let (payload, next) = match len {
      None => (None, tail),
      Some(len) => {
        let Some(payload) = tail.get(..len) else {
          return Err(ProtoError::Eof {
            need: len,
            got: tail.len(),
          });
        };
        (Some(payload.to_vec()), &tail[len..])
      }
    };
    field_li.push(RecordFieldValue::new(Oid::new(head.col_oid()), payload));
    rest = next;
  }
  if !rest.is_empty() {
    return Err(ProtoError::Trailing(rest.len()));
  }
  Ok(field_li)
}

/// Maximum number of array dimensions accepted by the record codec.
const MAX_RECORD_NDIM: usize = 6;

/// One decoded `record[]` array with its shape and flat element list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordArrayData {
  /// Size of each dimension.
  pub dim_li: Vec<i32>,
  /// First valid subscript of each dimension.
  pub lbound_li: Vec<i32>,
  /// Flat element list in row-major order; `None` is SQL `NULL`.
  pub item_li: Vec<Option<Vec<RecordFieldValue>>>,
}

impl RecordArrayData {
  /// Number of elements across every dimension.
  #[inline]
  pub fn len(&self) -> usize {
    self.item_li.len()
  }

  /// Whether the array has no element.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.item_li.is_empty()
  }
}

/// Appends a one-dimensional `record[]` array whose element OID is `record`.
pub fn encode_record_array_binary(
  record_li: &[Option<&[RecordField<'_>]>],
  out: &mut Vec<u8>,
) -> Result<()> {
  let len = i32::try_from(record_li.len()).map_err(|_| ProtoError::TooLarge)?;
  encode_record_array_shaped(&[len], &[1], record_li, out)
}

/// Appends a shaped `record[]` array with explicit dimensions.
///
/// `item_li` is in row-major order. An empty element list always writes zero
/// dimensions, matching PostgreSQL's binary representation of an empty array.
pub fn encode_record_array_shaped(
  dim_li: &[i32],
  lbound_li: &[i32],
  item_li: &[Option<&[RecordField<'_>]>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if dim_li.len() != lbound_li.len() {
    return Err(ProtoError::BadValue("array dims"));
  }
  if dim_li.len() > MAX_RECORD_NDIM {
    return Err(ProtoError::BadNumber(
      "array dimension",
      i64::try_from(dim_li.len()).unwrap_or(i64::MAX),
    ));
  }
  let mut total: usize = 1;
  for &dim in dim_li {
    if dim < 0 {
      return Err(ProtoError::BadNumber("array length", i64::from(dim)));
    }
    let dim_len = usize::try_from(dim).map_err(|_| ProtoError::TooLarge)?;
    if dim_len > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: dim_len,
      });
    }
    total = total.checked_mul(dim_len).ok_or(ProtoError::TooLarge)?;
    if total > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: total,
      });
    }
  }
  if total != item_li.len() {
    return Err(ProtoError::BadValue("array length"));
  }
  let has_null = item_li.iter().any(Option::is_none);
  if item_li.is_empty() {
    out.extend_from_slice(ArrayHead::new(0, false, RECORD_OID).as_bytes());
    return Ok(());
  }
  let ndim = i32::try_from(dim_li.len()).map_err(|_| ProtoError::TooLarge)?;
  out.extend_from_slice(ArrayHead::new(ndim, has_null, RECORD_OID).as_bytes());
  for (&dim, &lbound) in dim_li.iter().zip(lbound_li) {
    out.extend_from_slice(ArrayDimHead::new(dim, lbound).as_bytes());
  }
  for item in item_li {
    match item {
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
      Some(field_li) => {
        // Reserve the four-byte length word, encode the composite in place and
        // backfill the big-endian payload length.
        let len_pos = out.len();
        out.extend_from_slice(&[0; 4]);
        encode_record_binary(field_li, out)?;
        let payload_len =
          i32::try_from(out.len() - len_pos - 4).map_err(|_| ProtoError::TooLarge)?;
        out[len_pos..len_pos + 4].copy_from_slice(&payload_len.to_be_bytes());
      }
    }
  }
  Ok(())
}

/// Decodes a shaped `record[]` array whose element OID is `record`.
pub fn decode_record_array_binary(raw: &[u8]) -> Result<RecordArrayData> {
  let empty = RecordArrayData {
    dim_li: Vec::new(),
    lbound_li: Vec::new(),
    item_li: Vec::new(),
  };
  let (head, rest) = ArrayHead::read(raw)?;
  let ndim = head.ndim();
  if ndim < 0 || usize::try_from(ndim).map_or(true, |value| value > MAX_RECORD_NDIM) {
    return Err(ProtoError::BadNumber("array dimension", i64::from(ndim)));
  }
  if !matches!(head.null_flag(), 0 | 1) {
    return Err(ProtoError::BadValue("array null flag"));
  }
  if head.elem_oid() != RECORD_OID {
    return Err(ProtoError::BadValue("record[] element OID"));
  }
  if ndim == 0 {
    if !rest.is_empty() {
      return Err(ProtoError::Trailing(rest.len()));
    }
    return Ok(empty);
  }
  let mut rest = rest;
  let mut dim_li = Vec::with_capacity(ndim as usize);
  let mut lbound_li = Vec::with_capacity(ndim as usize);
  let mut total: usize = 1;
  for _ in 0..ndim {
    let (dim_head, tail) = ArrayDimHead::read(rest)?;
    rest = tail;
    let dim = dim_head.dim();
    if dim < 0 {
      return Err(ProtoError::BadNumber("array length", i64::from(dim)));
    }
    let dim_len = usize::try_from(dim).map_err(|_| ProtoError::TooLarge)?;
    if dim_len > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: dim_len,
      });
    }
    total = total.checked_mul(dim_len).ok_or(ProtoError::TooLarge)?;
    if total > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: total,
      });
    }
    dim_li.push(dim);
    lbound_li.push(dim_head.lbound());
  }
  let mut r = Reader::new(rest);
  if total == 0 {
    r.finish()?;
    return Ok(RecordArrayData {
      dim_li,
      lbound_li,
      item_li: Vec::new(),
    });
  }
  if total > r.remaining() / 4 {
    return Err(ProtoError::Eof {
      need: total.saturating_mul(4),
      got: r.remaining(),
    });
  }
  let mut item_li = Vec::with_capacity(total);
  for _ in 0..total {
    match nullable_len(r.i32()?, "record element length")? {
      None => item_li.push(None),
      Some(len) => item_li.push(Some(decode_record_binary(r.take(len)?)?)),
    }
  }
  r.finish()?;
  Ok(RecordArrayData {
    dim_li,
    lbound_li,
    item_li,
  })
}
