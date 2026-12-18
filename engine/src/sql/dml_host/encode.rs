//! Row encoding, column remapping and value coercion shared by every DML path.

use super::*;
/// Coerces one value to the storage representation of `col`.
pub(crate) fn coerce_for_column(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  if col.pg_type == SqlType::AnyArray {
    return match value {
      OwnedDatum::Array(arr) => {
        let Some(target_elem) = col.elem_type else {
          return Ok(OwnedDatum::Array(arr));
        };
        let arr_ref = arr.as_ref();
        if arr_ref.elem_type() == target_elem {
          return Ok(OwnedDatum::Array(arr));
        }
        if arr_ref.is_empty() {
          return Ok(OwnedDatum::Array(SqlArray::empty(target_elem)));
        }
        let ndim = arr_ref.ndim();
        let mut dim_li = Vec::with_capacity(ndim);
        let mut lbound_li = Vec::with_capacity(ndim);
        for d in 0..ndim {
          dim_li.push(arr_ref.dim_len(d).unwrap_or(0));
          lbound_li.push(arr_ref.lbound(d).unwrap_or(1));
        }
        let elem_col = ColumnMeta::new(col.col_id, col.name.as_str(), target_elem);
        let len = arr_ref.len();
        let mut coerced_li = Vec::with_capacity(len);
        for idx in 0..len {
          let item = arr_ref.get_owned(idx).unwrap_or(OwnedDatum::Null);
          if item.is_null() {
            coerced_li.push(OwnedDatum::Null);
            continue;
          }
          let coerced = coerce_for_column(&elem_col, item)?;
          if !coerced
            .as_datum()
            .sql_type()
            .is_some_and(|actual| datum_matches(target_elem, actual))
          {
            return Err(pg_error("42804", "array element type mismatch"));
          }
          coerced_li.push(coerced);
        }
        let has_null = coerced_li.iter().any(OwnedDatum::is_null);
        let mut builder =
          SqlArrayBuilder::with_dim_li(target_elem, &dim_li, &lbound_li, has_null, 0)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        for item in coerced_li {
          builder
            .push_datum(item.as_datum())
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        }
        let array = builder
          .finish()
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::Array(array))
      }
      OwnedDatum::Text(text) => {
        let elem = col.elem_type.unwrap_or(SqlType::Text);
        let arr = decode_pg_array_text(elem, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::Array(arr))
      }
      _ => Err(pg_error("42804", "column requires an array value")),
    };
  }
  if col.pg_type == SqlType::Vector {
    return match value {
      OwnedDatum::Vector(mut vec) => {
        for val in &mut vec {
          if !val.is_finite() {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "vector element must be finite",
            ));
          }
          if *val == 0.0 {
            *val = 0.0;
          }
        }
        Ok(OwnedDatum::Vector(vec))
      }
      OwnedDatum::Text(text) => {
        let mut buf = DecodeBuf::new();
        let datum = buf
          .decode_text(SqlType::Vector, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::from(datum))
      }
      other => Ok(other),
    };
  }
  if matches!(col.pg_type, SqlType::Bit | SqlType::VarBit) {
    return coerce_bit_datum(col, value);
  }
  if col.pg_type.is_integer() {
    return coerce_integer_datum(col.pg_type, value);
  }
  if matches!(col.pg_type, SqlType::Numeric | SqlType::Money) {
    if matches!(&value, OwnedDatum::Numeric(_)) {
      return Ok(value);
    }
    let numeric = match &value {
      OwnedDatum::Int1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int128(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(v.get(), 0))),
      OwnedDatum::Uint1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint128(v) => i128::try_from(v.get())
        .ok()
        .map(|coef| OwnedDatum::Numeric(SqlDecimal::small(coef, 0))),
      OwnedDatum::Float4(v) => {
        return numeric_from_float(f64::from(*v));
      }
      OwnedDatum::Float8(v) => {
        return numeric_from_float(*v);
      }
      _ => None,
    };
    if let Some(numeric) = numeric {
      return Ok(numeric);
    }
  }
  if let OwnedDatum::Text(text) = &value
    && !matches!(
      col.pg_type,
      SqlType::Text
        | SqlType::Varchar
        | SqlType::Bpchar
        | SqlType::Char
        | SqlType::Name
        | SqlType::Cstring
        | SqlType::Unknown
    )
  {
    // A textual assignment to a non-text column must parse. Passing the raw
    // text through would store a value the column cannot represent.
    let mut buf = DecodeBuf::new();
    return match buf.decode_text(col.pg_type, text.as_bytes()) {
      Ok(datum) => Ok(OwnedDatum::from(datum)),
      // A custom or otherwise unsupported type keeps its textual payload; only
      // a value the declared scalar type rejects is an input error.
      Err(err) if err.sqlstate() == "22P02" => Err(pg_error(
        "22P02",
        format!(
          "invalid input syntax for type {}: \"{}\"",
          col.name.as_str(),
          text.as_str()
        ),
      )),
      Err(_) => Ok(value),
    };
  }
  Ok(value)
}

/// Converts one finite float into a numeric, rejecting non-finite values.
fn numeric_from_float(value: f64) -> PgResult<OwnedDatum> {
  let mut buf = ZmijBuffer::new();
  match SqlDecimal::from_str(buf.format(value)) {
    Ok(numeric) => Ok(OwnedDatum::Numeric(numeric)),
    Err(_) => Err(pg_error(
      SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
      format!("numeric value {value} is out of range"),
    )),
  }
}

/// Coerces one value to the `'0'`/`'1'` text form of a `bit`/`varbit` column.
fn coerce_bit_datum(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  let width = match col.typmod {
    width if width > 0 => Some(width as usize),
    _ if col.pg_type == SqlType::Bit => Some(1),
    _ => None,
  };
  if let OwnedDatum::Text(text) = &value {
    let raw = text.as_str();
    if raw.is_empty() || !raw.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid bit string",
      ));
    }
    return Ok(OwnedDatum::Text(bit_fit(raw, width, col.pg_type)?.into()));
  }
  let Some(number) = bit_integer(&value) else {
    return Ok(value);
  };
  let width = width.unwrap_or_else(|| {
    if number < 0 {
      64
    } else {
      (64 - (number as u64).leading_zeros()).max(1) as usize
    }
  });
  Ok(OwnedDatum::Text(bit_pattern(number, width).into()))
}

/// Applies PostgreSQL's assignment rules for a `bit(n)` / `varbit(n)` column.
///
/// Storage assignment never truncates: an over-long value is an error, and a
/// `bit(n)` value must match the declared width exactly.
fn bit_fit(raw: &str, width: Option<usize>, ty: SqlType) -> PgResult<String> {
  let Some(width) = width else {
    return Ok(String::from(raw));
  };
  let len = raw.len();
  if ty == SqlType::VarBit {
    if len > width {
      return Err(pg_error(
        SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
        format!("bit string too long for type bit varying({width})"),
      ));
    }
    return Ok(String::from(raw));
  }
  if len != width {
    return Err(pg_error(
      SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
      format!("bit string length {len} does not match type bit({width})"),
    ));
  }
  Ok(String::from(raw))
}

/// Extracts the integer value of one datum, if it is an integer.
fn bit_integer(value: &OwnedDatum) -> Option<i64> {
  let number = match value {
    OwnedDatum::Int1(v) => i128::from(*v),
    OwnedDatum::Int2(v) => i128::from(*v),
    OwnedDatum::Int4(v) => i128::from(*v),
    OwnedDatum::Int8(v) => i128::from(*v),
    OwnedDatum::Int128(v) => v.get(),
    OwnedDatum::Uint1(v) => i128::from(*v),
    OwnedDatum::Uint2(v) => i128::from(*v),
    OwnedDatum::Uint4(v) => i128::from(*v),
    OwnedDatum::Uint8(v) => i128::from(*v),
    OwnedDatum::Uint128(v) => i128::try_from(v.get()).ok()?,
    _ => return None,
  };
  i64::try_from(number).ok()
}

/// Renders the low `width` bits of one integer, most significant first.
fn bit_pattern(value: i64, width: usize) -> String {
  let raw = value as u128;
  let width = width.min(128);
  let mut out = String::with_capacity(width);
  for shift in (0..width).rev() {
    out.push(if (raw >> shift) & 1 == 1 { '1' } else { '0' });
  }
  out
}

fn coerce_integer_datum(target: SqlType, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if let OwnedDatum::Text(text) = &value {
    let mut buf = DecodeBuf::new();
    let datum = buf
      .decode_text(target, text.as_bytes())
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
    return Ok(OwnedDatum::from(datum));
  }
  let range_err = || {
    exec_diag(AnyDbExecError::from(AnyDbExprError::NumericOutOfRange(
      "integer",
    )))
  };
  if matches!(
    target,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    let unsigned: u128 = match &value {
      OwnedDatum::Uint1(v) => u128::from(*v),
      OwnedDatum::Uint2(v) => u128::from(*v),
      OwnedDatum::Uint4(v) => u128::from(*v),
      OwnedDatum::Uint8(v) => u128::from(*v),
      OwnedDatum::Uint128(v) => v.get(),
      OwnedDatum::Int1(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int2(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int4(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int8(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int128(v) => u128::try_from(v.get()).map_err(|_| range_err())?,
      OwnedDatum::Float4(v) => {
        let r = f64::from(*v).round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Float8(v) => {
        let r = v.round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Numeric(num) => num.to_u128_trunc().ok_or_else(range_err)?,
      _ => return Ok(value),
    };
    return Ok(match target {
      SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint4 => OwnedDatum::Uint4(u32::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint8 => OwnedDatum::Uint8(u64::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint128 => OwnedDatum::Uint128(unsigned.into()),
      _ => value,
    });
  }
  let signed: i128 = match &value {
    OwnedDatum::Int1(v) => i128::from(*v),
    OwnedDatum::Int2(v) => i128::from(*v),
    OwnedDatum::Int4(v) => i128::from(*v),
    OwnedDatum::Int8(v) => i128::from(*v),
    OwnedDatum::Int128(v) => v.get(),
    OwnedDatum::Uint1(v) => i128::from(*v),
    OwnedDatum::Uint2(v) => i128::from(*v),
    OwnedDatum::Uint4(v) => i128::from(*v),
    OwnedDatum::Uint8(v) => i128::from(*v),
    OwnedDatum::Uint128(v) => i128::try_from(v.get()).map_err(|_| range_err())?,
    OwnedDatum::Float4(v) => {
      let r = f64::from(*v).round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Float8(v) => {
      let r = v.round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Numeric(num) => num.to_i128_trunc().ok_or_else(range_err)?,
    _ => return Ok(value),
  };
  Ok(match target {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int2 => OwnedDatum::Int2(i16::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int128 => OwnedDatum::Int128(signed.into()),
    _ => value,
  })
}

/// Remaps a row from the bound table into a partition child by column name.
pub(crate) fn remap_row_if_needed(
  src: &TableMeta,
  dst: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> Vec<(ColId, OwnedDatum)> {
  if src.table_id == dst.table_id {
    return row.to_vec();
  }
  let mut out = Vec::with_capacity(dst.column_li.len());
  for dcol in &dst.column_li {
    if dcol.dropped {
      continue;
    }
    let val = src
      .column_li
      .iter()
      .find(|scol| !scol.dropped && scol.name.as_str().eq_ignore_ascii_case(dcol.name.as_str()))
      .map_or(OwnedDatum::Null, |scol| col_value(row, scol.col_id));
    out.push((dcol.col_id, val));
  }
  out
}

/// Reads one column value out of a column-id keyed row.
pub(crate) fn col_value(row: &[(ColId, OwnedDatum)], col: ColId) -> OwnedDatum {
  row
    .iter()
    .find(|(id, _)| *id == col)
    .map_or(OwnedDatum::Null, |(_, value)| value.clone())
}

/// Whether two column lists name the same set of columns.
pub(crate) fn same_col_set(left: &[ColId], right: &[ColId]) -> bool {
  left.len() == right.len() && left.iter().all(|col| right.contains(col))
}
/// Maps every live column id to its ordinal in `meta.column_li`.
pub(crate) fn col_pos_map(table: &TableMeta) -> Vec<(ColId, usize)> {
  table
    .column_li
    .iter()
    .enumerate()
    .map(|(ord, col)| (col.col_id, ord))
    .collect()
}
