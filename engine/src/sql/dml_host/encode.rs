//! Row encoding, column remapping and value coercion shared by every DML path.

use super::*;

/// Whether a scalar type is one of the PostgreSQL OID-alias register types.
const fn is_reg_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regoper
      | SqlType::Regoperator
      | SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regconfig
      | SqlType::Regdictionary
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regcollation
  )
}

/// Whether text is stored verbatim for `ty` without a numeric or temporal parse.
const fn is_text_payload_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Char
      | SqlType::Name
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::Json
      | SqlType::Xml
      | SqlType::MacAddr
      | SqlType::MacAddr8
      | SqlType::TsVector
      | SqlType::TsQuery
      | SqlType::Clob
  )
}

/// Single source of truth for column types with a symmetric Row v2 codec.
///
/// Unsupported geometric, range and pseudo types must be rejected before a
/// table or write reaches storage; accepting one would make every later read
/// fail row decoding.
pub(crate) const fn is_persistable_type(ty: SqlType) -> bool {
  match ty {
    SqlType::Bool
    | SqlType::Bytea
    | SqlType::Char
    | SqlType::Name
    | SqlType::Int8
    | SqlType::Int4
    | SqlType::Int2
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Text
    | SqlType::Oid
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Json
    | SqlType::Xml
    | SqlType::Float4
    | SqlType::Float8
    | SqlType::MacAddr8
    | SqlType::Money
    | SqlType::MacAddr
    | SqlType::Inet
    | SqlType::Cidr
    | SqlType::Bpchar
    | SqlType::Varchar
    | SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Interval
    | SqlType::TimeTz
    | SqlType::Bit
    | SqlType::VarBit
    | SqlType::Numeric
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Cstring
    | SqlType::Uuid
    | SqlType::PgLsn
    | SqlType::TsVector
    | SqlType::TsQuery
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Jsonb
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation
    | SqlType::Xid8
    | SqlType::Int1
    | SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Int128
    | SqlType::Uint128
    | SqlType::Vector
    | SqlType::Year
    | SqlType::Set64
    | SqlType::BinaryFloat
    | SqlType::BinaryDouble
    | SqlType::Raw
    | SqlType::Blob
    | SqlType::Clob
    | SqlType::AnyArray
    | SqlType::Unknown => true,
    ty if ty.is_array() && !matches!(ty, SqlType::Int2Vector | SqlType::OidVector) => {
      matches!(
        ty.array_element(),
        Some(
          SqlType::Bool
            | SqlType::Bytea
            | SqlType::Char
            | SqlType::Name
            | SqlType::Int2
            | SqlType::Int4
            | SqlType::Text
            | SqlType::Oid
            | SqlType::Xid
            | SqlType::Cid
            | SqlType::Bpchar
            | SqlType::Varchar
            | SqlType::Int8
            | SqlType::Float4
            | SqlType::Float8
            | SqlType::Inet
            | SqlType::Cidr
            | SqlType::Timestamp
            | SqlType::Date
            | SqlType::Time
            | SqlType::TimestampTz
            | SqlType::Interval
            | SqlType::Numeric
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Bit
            | SqlType::VarBit
            | SqlType::Uuid
            | SqlType::Int1
            | SqlType::Uint1
            | SqlType::Uint2
            | SqlType::Uint4
            | SqlType::Uint8
            | SqlType::Int128
            | SqlType::Uint128
            | SqlType::Vector
        )
      )
    }
    _ => false,
  }
}
/// Whether a column type and its optional element type have a symmetric Row
/// v2 codec.
pub(crate) const fn is_persistable_column_type(ty: SqlType, elem: Option<SqlType>) -> bool {
  if !is_persistable_type(ty) {
    return false;
  }
  match elem {
    Some(inner) => is_persistable_type(inner),
    None => true,
  }
}

/// Rejects column types without a symmetric Row v2 storage codec.
pub(crate) fn require_persistable_column_type(ty: SqlType, elem: Option<SqlType>) -> PgResult<()> {
  if is_persistable_column_type(ty, elem) {
    return Ok(());
  }
  let unsupported = match elem {
    Some(inner) if !is_persistable_type(inner) => inner,
    _ => ty,
  };
  Err(pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!(
      "column type \"{}\" is not supported for storage",
      unsupported.name()
    ),
  ))
}

/// Coerces one value to the storage representation of `col`.
pub(crate) fn coerce_for_column(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if !is_persistable_type(col.pg_type) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!(
        "column type \"{}\" is not supported for storage",
        col.pg_type.name()
      ),
    ));
  }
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
          let dim_len = arr_ref
            .dim_len(d)
            .ok_or_else(|| internal("array dimension length missing"))?;
          let lbound = arr_ref
            .lbound(d)
            .ok_or_else(|| internal("array lower bound missing"))?;
          dim_li.push(dim_len);
          lbound_li.push(lbound);
        }
        let elem_col = ColumnMeta::new(col.col_id, col.name.as_str(), target_elem);
        let len = arr_ref.len();
        let mut coerced_li = Vec::with_capacity(len);
        for idx in 0..len {
          let item = arr_ref
            .get_owned(idx)
            .ok_or_else(|| internal("array element index out of bounds"))?;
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
        if col.typmod > 0 && vec.len() != col.typmod as usize {
          return Err(pg_error(
            "22000",
            format!("expected {} dimensions, not {}", col.typmod, vec.len()),
          ));
        }
        Ok(OwnedDatum::Vector(vec))
      }
      OwnedDatum::Text(text) => {
        let mut buf = DecodeBuf::new();
        let datum = buf
          .decode_text(SqlType::Vector, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        let owned = OwnedDatum::from(datum);
        if col.typmod > 0
          && let OwnedDatum::Vector(vec) = &owned
          && vec.len() != col.typmod as usize
        {
          return Err(pg_error(
            "22000",
            format!("expected {} dimensions, not {}", col.typmod, vec.len()),
          ));
        }
        Ok(owned)
      }
      other => Ok(other),
    };
  }
  if matches!(col.pg_type, SqlType::Bit | SqlType::VarBit) {
    return coerce_bit_datum(col, value);
  }
  if col.pg_type == SqlType::Bpchar {
    let OwnedDatum::Text(text) = &value else {
      return Ok(value);
    };
    let trimmed = text.as_str().trim_end_matches(' ');
    if let Some(width) = bpchar_width(col.typmod)
      && trimmed.chars().count() > width
    {
      return Err(pg_error(
        SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
        format!("value too long for type character({width})"),
      ));
    }
    return Ok(OwnedDatum::Text(trimmed.into()));
  }
  if col.pg_type.is_integer() {
    return coerce_integer_datum(col.pg_type, value);
  }
  if matches!(col.pg_type, SqlType::Numeric | SqlType::Money) {
    if matches!(&value, OwnedDatum::Numeric(_)) {
      return Ok(value);
    }
    if let OwnedDatum::Text(text) = &value {
      let numeric = text
        .as_str()
        .trim_ascii()
        .parse::<SqlDecimal>()
        .map(OwnedDatum::Numeric)
        .map_err(|_| {
          pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!(
              "invalid input syntax for type numeric: \"{}\"",
              text.as_str()
            ),
          )
        })?;
      return Ok(numeric);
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
  if is_reg_type(col.pg_type) {
    let raw = match &value {
      OwnedDatum::Oid(value) => u64::from(*value),
      OwnedDatum::Uint1(value) => u64::from(*value),
      OwnedDatum::Uint2(value) => u64::from(*value),
      OwnedDatum::Uint4(value) => u64::from(*value),
      OwnedDatum::Uint8(value) => *value,
      OwnedDatum::Int1(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int2(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int4(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int8(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Text(text) => text.as_str().trim_ascii().parse::<u64>().map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "invalid input syntax for type {}: \"{}\"",
            col.pg_type.name(),
            text.as_str()
          ),
        )
      })?,
      _ => return Ok(value),
    };
    return u32::try_from(raw)
      .map(OwnedDatum::Oid)
      .map_err(|_| reg_range_error(col.pg_type));
  }
  if col.pg_type == SqlType::Xid8 {
    let raw = match &value {
      OwnedDatum::Uint8(value) => *value,
      OwnedDatum::Uint4(value) => u64::from(*value),
      OwnedDatum::Uint2(value) => u64::from(*value),
      OwnedDatum::Uint1(value) => u64::from(*value),
      OwnedDatum::Int8(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int4(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int2(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int1(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Text(text) => text.as_str().trim_ascii().parse::<u64>().map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid input syntax for type xid8: \"{}\"", text.as_str()),
        )
      })?,
      _ => return Ok(value),
    };
    return Ok(OwnedDatum::Uint8(raw));
  }
  if matches!(col.pg_type, SqlType::BinaryFloat | SqlType::BinaryDouble) {
    if matches!(col.pg_type, SqlType::BinaryFloat)
      && let OwnedDatum::Text(text) = &value
    {
      let parsed = text.as_str().trim_ascii().parse::<f32>().map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid input syntax for type real: \"{}\"", text.as_str()),
        )
      })?;
      return Ok(OwnedDatum::Float4(parsed));
    }
    if col.pg_type == SqlType::BinaryDouble
      && let OwnedDatum::Text(text) = &value
    {
      let parsed = text.as_str().trim_ascii().parse::<f64>().map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "invalid input syntax for type double precision: \"{}\"",
            text.as_str()
          ),
        )
      })?;
      return Ok(OwnedDatum::Float8(parsed));
    }
  }
  if matches!(col.pg_type, SqlType::Raw | SqlType::Blob)
    && let OwnedDatum::Text(text) = &value
  {
    return Ok(OwnedDatum::Bytea(text.as_bytes().to_vec().into()));
  }
  if col.pg_type == SqlType::Set64
    && !matches!(value, OwnedDatum::Uint8(_))
    && let OwnedDatum::Text(text) = &value
  {
    let parsed = text.as_str().trim_ascii().parse::<u64>().map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid input syntax for type set64: \"{}\"", text.as_str()),
      )
    })?;
    return Ok(OwnedDatum::Uint8(parsed));
  }
  if let OwnedDatum::Text(text) = &value
    && !is_text_payload_type(col.pg_type)
  {
    // A textual assignment to a non-text column must parse. Passing the raw
    // text through would store a value the column cannot represent.
    let mut buf = DecodeBuf::new();
    return match buf.decode_text(col.pg_type, text.as_bytes()) {
      Ok(datum) => Ok(OwnedDatum::from(datum)),
      Err(err) if err.sqlstate() == "22P02" => Err(pg_error(
        "22P02",
        format!(
          "invalid input syntax for type {}: \"{}\"",
          col.pg_type.name(),
          text.as_str()
        ),
      )),
      Err(err) => Err(pg_error(
        err.sqlstate(),
        format!("invalid input for type {}: {err}", col.pg_type.name()),
      )),
    };
  }
  Ok(value)
}

/// Range diagnostic for an out-of-range register or transaction id.
fn reg_range_error(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
    format!("value is out of range for type {}", ty.name()),
  )
}

/// Declared `character(n)` width from a PostgreSQL `bpchar` typmod.
fn bpchar_width(typmod: i32) -> Option<usize> {
  usize::try_from(typmod.checked_sub(4)?)
    .ok()
    .filter(|width| *width > 0)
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
