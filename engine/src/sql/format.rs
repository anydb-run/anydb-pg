//! Wire format codes and datum text rendering.

use super::*;

pub(super) fn expand_format_code_li_into(
  raw_li: &[FormatCode],
  slot_cnt: usize,
  out: &mut Vec<FormatCode>,
) -> PgResult<()> {
  out.clear();
  if slot_cnt == 0 {
    if raw_li.len() > 1 {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        format!("bind supplies {} format codes for 0 slots", raw_li.len()),
      ));
    }
    out.extend_from_slice(raw_li);
    return Ok(());
  }
  match raw_li {
    [] => out.resize(slot_cnt, FormatCode::Text),
    [single] => out.resize(slot_cnt, *single),
    many if many.len() == slot_cnt => out.extend_from_slice(many),
    _ => {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        format!(
          "bind supplies {} format codes for {slot_cnt} slots",
          raw_li.len()
        ),
      ));
    }
  }
  Ok(())
}

pub(super) fn resolve_col_fmt_li(col_ty_li: &[SqlType], req: &[FormatCode]) -> Vec<FormatCode> {
  let mut out = Vec::new();
  resolve_col_fmt_li_into(col_ty_li, req, &mut out);
  out
}

pub(super) fn resolve_col_fmt_li_into(
  col_ty_li: &[SqlType],
  req: &[FormatCode],
  out: &mut Vec<FormatCode>,
) {
  out.clear();
  match req {
    [] => out.resize(col_ty_li.len(), FormatCode::Text),
    [single] => out.resize(col_ty_li.len(), *single),
    many => out.extend(
      (0..col_ty_li.len()).map(|i| many.get(i).copied().unwrap_or(FormatCode::Text)),
    ),
  }
}

pub(super) fn encode_row_cell_into(
  buf: &mut Vec<u8>,
  val: Datum<'_>,
  col_ty: SqlType,
  fmt: FormatCode,
  time_zone: Option<&TimeZoneSpec>,
) -> PgResult<()> {
  if fmt == FormatCode::Text && matches!(val, Datum::Float4(_) | Datum::Float8(_)) {
    push_datum_text_into(buf, val);
    return Ok(());
  }
  let start = buf.len();
  let effective_ty = if col_ty == SqlType::Unknown {
    val.sql_type().unwrap_or(SqlType::Text)
  } else {
    col_ty
  };
  let reason = match encode_datum_typed_tz(effective_ty, val, fmt, buf, time_zone) {
    Ok(()) => return Ok(()),
    Err(err) => err,
  };
  buf.truncate(start);
  if fmt == FormatCode::Binary {
    // A binary result must never silently become text: the client would
    // decode the bytes with the wrong representation instead of failing.
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!(
        "cannot encode datum in binary format: declared {}, actual {}, reason {}",
        effective_ty.name(),
        val.sql_type().map_or("null", SqlType::name),
        reason
      ),
    ));
  }
  push_datum_text_into(buf, val);
  Ok(())
}

pub(crate) fn value_type(value: &OwnedDatum) -> SqlType {
  value.as_datum().sql_type().unwrap_or(SqlType::Text)
}

pub(super) fn push_datum_text_into(out: &mut Vec<u8>, value: Datum<'_>) {
  match value {
    Datum::Null => {}
    Datum::Bool(v) => out.push(if v { b't' } else { b'f' }),
    Datum::Int1(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Uint1(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Int2(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Uint2(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Int4(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Uint4(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Int8(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Uint8(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Int128(v) => out.extend_from_slice(ItoaBuffer::new().format(v.get()).as_bytes()),
    Datum::Uint128(v) => out.extend_from_slice(ItoaBuffer::new().format(v.get()).as_bytes()),
    Datum::Float4(v) => out.extend_from_slice(ZmijBuffer::new().format(v).as_bytes()),
    Datum::Float8(v) => out.extend_from_slice(ZmijBuffer::new().format(v).as_bytes()),
    Datum::Oid(v) => out.extend_from_slice(ItoaBuffer::new().format(v).as_bytes()),
    Datum::Text(v) => out.extend_from_slice(v.as_bytes()),
    Datum::Bytea(v) => {
      /// Lower-case hexadecimal digits of the PostgreSQL `bytea` text form.
      const HEX: &[u8; 16] = b"0123456789abcdef";
      out.extend_from_slice(b"\\x");
      for &byte in v {
        out.push(HEX[usize::from(byte >> 4)]);
        out.push(HEX[usize::from(byte & 0x0F)]);
      }
    }
    other => {
      if encode_datum_text(other, out).is_err() {
        out.extend_from_slice(format!("{:?}", other.into_owned()).as_bytes());
      }
    }
  }
}

pub(crate) fn datum_text(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  let mut out = Vec::new();
  push_datum_text_into(&mut out, value.as_datum());
  Some(out)
}

pub(super) fn u64_text(value: u64) -> String {
  ItoaBuffer::new().format(value).to_owned()
}

pub(super) fn command_tag(prefix: &str, count: usize) -> String {
  let mut tag = String::with_capacity(prefix.len() + 8);
  tag.push_str(prefix);
  tag.push(' ');
  tag.push_str(ItoaBuffer::new().format(count));
  tag
}
