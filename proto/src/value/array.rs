//! Flat `SqlArray` text and binary codecs.

use anydb_pg_err::OidMap;
use zerocopy::IntoBytes;

use super::*;

/// Appends a one-dimensional array in PostgreSQL text format.
pub fn encode_array_text(
  sql_type: SqlType,
  value_li: &[Datum<'_>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if value_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: value_li.len(),
    });
  }
  let arr =
    SqlArray::from_datum_slice(sql_type, value_li).map_err(|_| ProtoError::BadValue("array"))?;
  arr.as_ref().write_pg_text(out);
  Ok(())
}

/// Decodes a one-dimensional array in PostgreSQL text format.
pub fn decode_array_text(sql_type: SqlType, raw: &[u8]) -> Result<Vec<OwnedDatum>> {
  collect_owned(decode_pg_array_text(sql_type, raw)?)
}

/// Appends a one-dimensional array in PostgreSQL binary format.
pub fn encode_array_binary(
  sql_type: SqlType,
  value_li: &[Datum<'_>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if value_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: value_li.len(),
    });
  }
  let arr =
    SqlArray::from_datum_slice(sql_type, value_li).map_err(|_| ProtoError::BadValue("array"))?;
  write_pg_array_binary(arr.as_ref(), out)
}

/// Decodes a one-dimensional array in PostgreSQL binary format.
pub fn decode_array_binary(sql_type: SqlType, raw: &[u8]) -> Result<Vec<OwnedDatum>> {
  let mut r = Reader::new(raw);
  let ndim = r.i32()?;
  if ndim < 0 {
    return Err(ProtoError::BadNumber("array dimension", i64::from(ndim)));
  }
  if ndim > 1 {
    return Err(ProtoError::Unsupported("array", "multidimensional"));
  }
  let arr = decode_pg_array_binary(raw)?;
  if arr.as_ref().elem_type() != sql_type {
    return Err(ProtoError::BadValue("array element OID"));
  }
  collect_owned(arr)
}

/// Copies every packed element of `arr` into its owning representation.
fn collect_owned(arr: SqlArray) -> Result<Vec<OwnedDatum>> {
  let view = arr.as_ref();
  let mut value_li = Vec::with_capacity(view.len());
  for idx in 0..view.len() {
    value_li.push(
      view
        .get_owned(idx)
        .ok_or(ProtoError::BadValue("array element"))?,
    );
  }
  Ok(value_li)
}

/// Parses a PostgreSQL text-format array `{...}` directly into a flat [`SqlArray`].
pub fn decode_pg_array_text(elem_ty: SqlType, raw: &[u8]) -> Result<SqlArray> {
  let text = raw_str(raw)?;
  let parsed =
    anydb_base::parse_array_text(text).map_err(|_| ProtoError::BadValue("array text"))?;
  if parsed.item_li.is_empty() {
    return Ok(SqlArray::empty(elem_ty));
  }
  if parsed.item_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: parsed.item_li.len(),
    });
  }
  let has_null = parsed.item_li.iter().any(Option::is_none);
  let mut builder =
    SqlArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)
      .map_err(|_| ProtoError::BadValue("array text"))?;
  let mut buf = DecodeBuf::new();
  for item in parsed.item_li {
    match item {
      None => builder
        .push_null()
        .map_err(|_| ProtoError::BadValue("array element"))?,
      Some(elem_str) => {
        let datum = buf.decode_text(elem_ty, elem_str.as_bytes())?;
        builder
          .push_datum(datum)
          .map_err(|_| ProtoError::BadValue("array element"))?;
      }
    }
  }
  builder
    .finish()
    .map_err(|_| ProtoError::BadValue("array element count"))
}

/// Decodes a PostgreSQL wire binary array directly into a single flat [`SqlArray`].
pub fn decode_pg_array_binary(raw: &[u8]) -> Result<SqlArray> {
  decode_pg_array_binary_with(raw, |oid| OidMap::from_oid(anydb_base::Oid(oid)))
}

/// Decodes a PostgreSQL wire binary array using a custom element-OID resolver for extension types.
pub fn decode_pg_array_binary_with(
  raw: &[u8],
  resolve_elem: impl FnOnce(u32) -> Option<SqlType>,
) -> Result<SqlArray> {
  let (head, rest) = ArrayHead::read(raw)?;
  let ndim = head.ndim();
  if !(0..=6).contains(&ndim) {
    return Err(ProtoError::BadNumber("array dimension", i64::from(ndim)));
  }
  if !matches!(head.null_flag(), 0 | 1) {
    return Err(ProtoError::BadValue("array null flag"));
  }
  let has_null = head.has_null();
  let elem_oid = head.elem_oid();
  let elem_ty = resolve_elem(elem_oid).ok_or(ProtoError::BadValue("array element OID"))?;
  if ndim == 0 {
    if !rest.is_empty() {
      return Err(ProtoError::Trailing(rest.len()));
    }
    return Ok(SqlArray::empty(elem_ty));
  }
  let mut rest = rest;
  let mut dim_li = SmallVec::<[i32; 6]>::with_capacity(ndim as usize);
  let mut lbound_li = SmallVec::<[i32; 6]>::with_capacity(ndim as usize);
  let mut total_len: usize = 1;
  for _ in 0..ndim {
    let (dim_head, tail) = ArrayDimHead::read(rest)?;
    rest = tail;
    let dim = dim_head.dim();
    let lbound = dim_head.lbound();
    if dim < 0 {
      return Err(ProtoError::BadNumber("array length", i64::from(dim)));
    }
    let dim_len = dim as usize;
    // Check every dimension on its own before multiplying, so a zero dimension
    // cannot reset the running product and bypass the cap.
    if dim_len > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: dim_len,
      });
    }
    total_len = total_len.checked_mul(dim_len).ok_or(ProtoError::TooLarge)?;
    if total_len > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: total_len,
      });
    }
    dim_li.push(dim);
    lbound_li.push(lbound);
  }
  let mut r = Reader::new(rest);
  if total_len == 0 {
    r.finish()?;
    return Ok(SqlArray::empty(elem_ty));
  }
  // Every element carries at least a four-byte length word, so a small frame
  // can never justify a large allocation.
  if total_len > r.remaining() / 4 {
    return Err(ProtoError::Eof {
      need: total_len.saturating_mul(4),
      got: r.remaining(),
    });
  }
  let mut builder = SqlArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, has_null, 0)
    .map_err(|_| ProtoError::BadValue("array dims"))?;
  match elem_ty {
    SqlType::Int4 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder
            .push_null()
            .map_err(|_| ProtoError::BadValue("array element"))?,
          Some(4) => {
            let val = i32::from_be_bytes(fixed(r.take(4)?)?);
            builder
              .push_fixed_bytes(&val.to_le_bytes())
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
          Some(_) => return Err(ProtoError::BadValue("int4 array element")),
        }
      }
    }
    SqlType::Int8 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder
            .push_null()
            .map_err(|_| ProtoError::BadValue("array element"))?,
          Some(8) => {
            let val = i64::from_be_bytes(fixed(r.take(8)?)?);
            builder
              .push_fixed_bytes(&val.to_le_bytes())
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
          Some(_) => return Err(ProtoError::BadValue("int8 array element")),
        }
      }
    }
    SqlType::Float8 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder
            .push_null()
            .map_err(|_| ProtoError::BadValue("array element"))?,
          Some(8) => {
            let val = f64::from_bits(u64::from_be_bytes(fixed(r.take(8)?)?));
            builder
              .push_fixed_bytes(&val.to_le_bytes())
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
          Some(_) => return Err(ProtoError::BadValue("float8 array element")),
        }
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Char => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder
            .push_null()
            .map_err(|_| ProtoError::BadValue("array element"))?,
          Some(size) => {
            let raw = r.take(size)?;
            let _ = raw_str(raw)?;
            builder
              .push_varlen_bytes(raw)
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
        }
      }
    }
    _ => {
      let mut buf = DecodeBuf::new();
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder
            .push_null()
            .map_err(|_| ProtoError::BadValue("array element"))?,
          Some(size) => {
            let datum = buf.decode_binary(elem_ty, r.take(size)?)?;
            builder
              .push_datum(datum)
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
        }
      }
    }
  }
  r.finish()?;
  builder
    .finish()
    .map_err(|_| ProtoError::BadValue("array element count"))
}

/// Encodes a packed [`SqlArrayRef`] in PostgreSQL wire binary format without intermediate `Vec<OwnedDatum>`.
pub fn write_pg_array_binary(arr: SqlArrayRef<'_>, out: &mut Vec<u8>) -> Result<()> {
  write_pg_array_binary_oid(arr, OidMap::oid(arr.elem_type()).0, out)
}

/// Encodes one packed array under an explicit element OID.
///
/// A declared array type may differ from the packed element tag inside the
/// text-like family or for an opaque composite payload, so the caller supplies
/// the wire OID its column declares.
pub fn write_pg_array_binary_oid(
  arr: SqlArrayRef<'_>,
  elem_oid: u32,
  out: &mut Vec<u8>,
) -> Result<()> {
  let len = arr.len();
  if len > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len,
    });
  }
  // PostgreSQL writes zero dimensions and no dimension header for an empty
  // array, even when the packed value still records the original rank.
  let ndim = if len == 0 { 0 } else { arr.ndim() };
  let head = ArrayHead::new(
    i32::try_from(ndim).map_err(|_| ProtoError::TooLarge)?,
    arr.has_null(),
    elem_oid,
  );
  out.extend_from_slice(head.as_bytes());
  if ndim == 0 {
    return Ok(());
  }
  for d in 0..ndim {
    let dim_len = arr.dim_len(d).unwrap_or(0);
    let lbound = arr.lbound(d).unwrap_or(1);
    let dim_head = ArrayDimHead::new(dim_len, lbound);
    out.extend_from_slice(dim_head.as_bytes());
  }
  let elem_ty = arr.elem_type();
  match elem_ty {
    SqlType::Int4 => {
      for idx in 0..len {
        match arr.get_i32(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&4_i32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
          }
        }
      }
    }
    SqlType::Int8 => {
      for idx in 0..len {
        match arr.get_i64(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&8_i32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
          }
        }
      }
    }
    SqlType::Float8 => {
      for idx in 0..len {
        match arr.get_f64(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&8_i32.to_be_bytes());
            out.extend_from_slice(&v.to_bits().to_be_bytes());
          }
        }
      }
    }
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Name
    | SqlType::Char
    | SqlType::Record => {
      for idx in 0..len {
        match arr.raw_elem_slice(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(raw) => {
            let sz = i32::try_from(raw.len()).map_err(|_| ProtoError::TooLarge)?;
            out.extend_from_slice(&sz.to_be_bytes());
            out.extend_from_slice(raw);
          }
        }
      }
    }
    _ => {
      for idx in 0..len {
        if arr.is_null(idx) {
          out.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        let owned = arr
          .get_owned(idx)
          .ok_or(ProtoError::BadValue("array element"))?;
        let len_pos = out.len();
        out.extend_from_slice(&[0; 4]);
        encode_datum_typed(elem_ty, owned.as_datum(), FormatCode::Binary, out)?;
        let sz = i32::try_from(out.len() - len_pos - 4).map_err(|_| ProtoError::TooLarge)?;
        out[len_pos..len_pos + 4].copy_from_slice(&sz.to_be_bytes());
      }
    }
  }
  Ok(())
}
