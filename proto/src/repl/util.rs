//! Shared tag, flag and `TupleData` helpers for both replication codecs.

use super::{OldTuple, TupleData, TupleValue};
use crate::{
  buf::{Reader, check_field_count, nullable_len, write},
  error::{ProtoError, Result},
};

/// Decodes a boolean wire flag.
pub(super) fn decode_flag(value: u8, what: &'static str) -> Result<bool> {
  match value {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(ProtoError::BadValue(what)),
  }
}

/// Consumes one expected marker byte.
pub(super) fn expect_tag(r: &mut Reader<'_>, expected: u8) -> Result<()> {
  let tag = r.u8()?;
  if tag == expected {
    Ok(())
  } else {
    Err(ProtoError::UnknownTag(tag))
  }
}

/// Decodes the `Int16` column count and every column of one `TupleData`.
pub(super) fn decode_tuple_data<'a>(r: &mut Reader<'a>) -> Result<TupleData<'a>> {
  let col_cnt = check_field_count(r.i16()?, "tuple column count")?;
  let mut col_li = Vec::with_capacity(col_cnt.min(r.remaining() / 5));
  for _ in 0..col_cnt {
    col_li.push(match r.u8()? {
      b'n' => TupleValue::Null,
      b'u' => TupleValue::Toast,
      b't' => {
        let len = nullable_len(r.i32()?, "tuple text length")?
          .ok_or(ProtoError::BadValue("tuple text length"))?;
        TupleValue::Text(r.take(len)?)
      }
      b'b' => {
        let len = nullable_len(r.i32()?, "tuple binary length")?
          .ok_or(ProtoError::BadValue("tuple binary length"))?;
        TupleValue::Binary(r.take(len)?)
      }
      tag => return Err(ProtoError::UnknownTag(tag)),
    });
  }
  Ok(TupleData { col_li })
}

/// Appends one `TupleData` without its `'N'`, `'K'` or `'O'` marker.
pub(super) fn encode_tuple_data(tuple: &TupleData<'_>, out: &mut Vec<u8>) -> Result<()> {
  write::i16(out, write::count_i16(tuple.col_li.len())?);
  for value in &tuple.col_li {
    match value {
      TupleValue::Null => write::u8(out, b'n'),
      TupleValue::Toast => write::u8(out, b'u'),
      TupleValue::Text(data) => {
        write::u8(out, b't');
        write::i32(
          out,
          i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        out.extend_from_slice(data);
      }
      TupleValue::Binary(data) => {
        write::u8(out, b'b');
        write::i32(
          out,
          i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        out.extend_from_slice(data);
      }
    }
  }
  Ok(())
}

/// Appends one old tuple with its `'K'` or `'O'` marker.
pub(super) fn encode_old_tuple(old: &OldTuple<'_>, out: &mut Vec<u8>) -> Result<()> {
  match old {
    OldTuple::Key(tuple) => {
      write::u8(out, b'K');
      encode_tuple_data(tuple, out)
    }
    OldTuple::Full(tuple) => {
      write::u8(out, b'O');
      encode_tuple_data(tuple, out)
    }
  }
}
