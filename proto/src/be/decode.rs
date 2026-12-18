//! Backend composite message decoders.

use std::borrow::Cow;

use anydb_base::Oid;

use super::{DataRowFieldList, FieldDescription};
use crate::{
  buf::{Reader, check_field_count, check_param_count, nullable_len},
  error::{ProtoError, Result},
  oid::FormatCode,
};

pub(super) fn decode_row_description<'a>(
  r: &mut Reader<'a>,
) -> Result<Cow<'a, [FieldDescription<'a>]>> {
  let count = check_field_count(r.i16()?, "field count")?;
  let mut field_li = Vec::with_capacity(count.min(r.remaining() / 18));
  for _ in 0..count {
    let name = r.cstr()?;
    let table_oid = Oid::new(r.u32()?);
    let column_attnum = r.i16()?;
    let type_oid = Oid::new(r.u32()?);
    let type_len = r.i16()?;
    let type_mod = r.i32()?;
    let format = FormatCode::from_i16(r.i16()?).ok_or(ProtoError::BadValue("format code"))?;
    field_li.push(FieldDescription {
      name,
      table_oid,
      column_attnum,
      type_oid,
      type_len,
      type_mod,
      format,
    });
  }
  r.finish()?;
  Ok(Cow::Owned(field_li))
}

pub(super) fn decode_data_row<'a>(r: &mut Reader<'a>) -> Result<DataRowFieldList<'a>> {
  let count = check_field_count(r.i16()?, "column count")?;
  let mut column_li = Vec::with_capacity(count.min(r.remaining() / 4));
  for _ in 0..count {
    let value = match nullable_len(r.i32()?, "column length")? {
      Some(len) => Some(r.take(len)?),
      None => None,
    };
    column_li.push(value);
  }
  r.finish()?;
  Ok(Cow::Owned(column_li))
}

pub(super) fn decode_parameter_description<'a>(r: &mut Reader<'a>) -> Result<Cow<'a, [Oid]>> {
  let count = check_param_count(r.u16()?, "parameter count")?;
  let mut oid_li = Vec::with_capacity(count.min(r.remaining() / 4));
  for _ in 0..count {
    oid_li.push(Oid::new(r.u32()?));
  }
  r.finish()?;
  Ok(Cow::Owned(oid_li))
}
