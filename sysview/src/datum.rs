//! Typed row building for synthesized system catalogs.
//!
//! Every row carries [`OwnedDatum`] values directly. Builders emit their
//! natural representation and [`typed_row`] coerces each cell to the declared
//! [`SqlType`] of the relation column, so `timestamptz`, `date`, `oid`, `bytea`
//! and narrow integer columns serialize on the PostgreSQL wire with the right
//! type instead of collapsing to `int8` or leaking Rust debug output.

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use bigdecimal::BigDecimal;
use jiff::Timestamp;

use crate::relation::RelationSpec;

/// One synthesized system row in relation column order.
pub type Row = Vec<OwnedDatum>;

/// Builds a text cell.
pub fn text(value: impl AsRef<str>) -> OwnedDatum {
  OwnedDatum::Text(value.as_ref().into())
}

/// Builds an OID cell.
pub const fn oid(value: u32) -> OwnedDatum {
  OwnedDatum::Oid(value)
}

/// Builds a boolean cell.
pub const fn boolean(value: bool) -> OwnedDatum {
  OwnedDatum::Bool(value)
}

/// Builds an `int8` cell; [`typed_row`] narrows it to the declared width.
pub const fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

/// Builds a `float8` cell; [`typed_row`] narrows it to `float4` when needed.
pub const fn float(value: f64) -> OwnedDatum {
  OwnedDatum::Float8(value)
}

/// Builds an unsigned byte-second `numeric` cell.
pub fn numeric_u128(value: u128) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(BigDecimal::from(value)))
}

/// Builds a `numeric` cell from its decimal text form.
pub fn numeric_text(value: &str) -> OwnedDatum {
  match value.parse::<BigDecimal>() {
    Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
    Err(_) => text(value),
  }
}

/// Borrows the text of a text cell.
pub fn as_text(value: &OwnedDatum) -> Option<&str> {
  match value {
    OwnedDatum::Text(item) => Some(item.as_str()),
    _ => None,
  }
}

/// Converts a cell to `i64`, following PostgreSQL text input rules.
pub fn as_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(item) => Some(i64::from(*item)),
    OwnedDatum::Int2(item) => Some(i64::from(*item)),
    OwnedDatum::Int4(item) => Some(i64::from(*item)),
    OwnedDatum::Int8(item) => Some(*item),
    OwnedDatum::Uint1(item) => Some(i64::from(*item)),
    OwnedDatum::Uint2(item) => Some(i64::from(*item)),
    OwnedDatum::Uint4(item) => Some(i64::from(*item)),
    OwnedDatum::Oid(item) => Some(i64::from(*item)),
    OwnedDatum::Uint8(item) => i64::try_from(*item).ok(),
    OwnedDatum::Float4(item) => Some(*item as i64),
    OwnedDatum::Float8(item) => Some(*item as i64),
    OwnedDatum::Bool(item) => Some(i64::from(*item)),
    OwnedDatum::Text(item) => item.as_str().parse().ok(),
    _ => None,
  }
}

/// Renders a cell as text, following PostgreSQL output rules.
pub fn to_text(value: &OwnedDatum) -> Option<String> {
  match value {
    OwnedDatum::Null => None,
    OwnedDatum::Text(item) => Some(item.to_string()),
    OwnedDatum::Bool(item) => Some(String::from(if *item { "t" } else { "f" })),
    OwnedDatum::Int1(item) => Some(item.to_string()),
    OwnedDatum::Int2(item) => Some(item.to_string()),
    OwnedDatum::Int4(item) => Some(item.to_string()),
    OwnedDatum::Int8(item) => Some(item.to_string()),
    OwnedDatum::Uint1(item) => Some(item.to_string()),
    OwnedDatum::Uint2(item) => Some(item.to_string()),
    OwnedDatum::Uint4(item) => Some(item.to_string()),
    OwnedDatum::Uint8(item) => Some(item.to_string()),
    OwnedDatum::Int128(item) => Some(item.to_string()),
    OwnedDatum::Uint128(item) => Some(item.to_string()),
    OwnedDatum::Float4(item) => Some(item.to_string()),
    OwnedDatum::Float8(item) => Some(item.to_string()),
    OwnedDatum::Oid(item) => Some(item.to_string()),
    OwnedDatum::Numeric(item) => Some(item.to_string()),
    _ => None,
  }
}

/// Converts a cell to `bool` following PostgreSQL boolean input rules.
pub fn as_bool(value: &OwnedDatum) -> Option<bool> {
  match value {
    OwnedDatum::Bool(item) => Some(*item),
    OwnedDatum::Int8(item) => Some(*item != 0),
    OwnedDatum::Int4(item) => Some(*item != 0),
    OwnedDatum::Int2(item) => Some(*item != 0),
    OwnedDatum::Text(item) => match item.as_str() {
      value if value.eq_ignore_ascii_case("t") || value.eq_ignore_ascii_case("true") => Some(true),
      value if value.eq_ignore_ascii_case("f") || value.eq_ignore_ascii_case("false") => {
        Some(false)
      }
      value if value.eq_ignore_ascii_case("on") || value.eq_ignore_ascii_case("yes") => Some(true),
      value if value.eq_ignore_ascii_case("off") || value.eq_ignore_ascii_case("no") => Some(false),
      "1" => Some(true),
      "0" => Some(false),
      _ => None,
    },
    _ => None,
  }
}

/// Coerces every cell of `row` to the declared type of its column.
pub fn typed_row(spec: &RelationSpec, row: Row) -> Row {
  row
    .into_iter()
    .zip(spec.col_li)
    .map(|(value, column)| coerce(value, column.sql_type))
    .collect()
}

fn coerce(value: OwnedDatum, sql_type: SqlType) -> OwnedDatum {
  if value.is_null() {
    return value;
  }
  match sql_type {
    SqlType::Bool => {
      if matches!(value, OwnedDatum::Bool(_)) {
        return value;
      }
      as_i64(&value).map_or(value, |raw| OwnedDatum::Bool(raw != 0))
    }
    SqlType::Int2 => {
      if matches!(value, OwnedDatum::Int2(_)) {
        return value;
      }
      to_i32(&value)
        .and_then(|raw| i16::try_from(raw).ok())
        .map_or(value, OwnedDatum::Int2)
    }
    SqlType::Int4 => {
      if matches!(value, OwnedDatum::Int4(_)) {
        return value;
      }
      to_i32(&value).map_or(value, OwnedDatum::Int4)
    }
    SqlType::Int8 => {
      if matches!(value, OwnedDatum::Int8(_)) {
        return value;
      }
      as_i64(&value).map_or(value, OwnedDatum::Int8)
    }
    SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Xid
    | SqlType::Cid => {
      if matches!(value, OwnedDatum::Oid(_)) {
        return value;
      }
      as_i64(&value)
        .and_then(|raw| u32::try_from(raw).ok())
        .map_or(value, OwnedDatum::Oid)
    }
    SqlType::Tid | SqlType::PgLsn | SqlType::AclItem => text_of(&value),
    // `int2vector` and `oidvector` are space-separated vectors, not `{...}`
    // arrays, so their packed element list must not leak array syntax.
    SqlType::Int2Vector | SqlType::OidVector => vector_text_of(&value),
    SqlType::Name
    | SqlType::Char
    | SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Json
    | SqlType::Jsonb
    | SqlType::Xml
    | SqlType::PgNodeTree
    | SqlType::Inet
    | SqlType::Cidr
    | SqlType::Interval
    | SqlType::Time
    | SqlType::TimeTz
    | SqlType::Unknown
    | SqlType::Uuid => text_of(&value),
    SqlType::Float4 => match value {
      OwnedDatum::Float4(_) => value,
      OwnedDatum::Float8(item) => OwnedDatum::Float4(item as f32),
      other => as_i64(&other).map_or(other.clone(), |raw| OwnedDatum::Float4(raw as f32)),
    },
    SqlType::Float8 => match value {
      OwnedDatum::Float8(_) => value,
      OwnedDatum::Float4(item) => OwnedDatum::Float8(f64::from(item)),
      other => as_i64(&other).map_or(other.clone(), |raw| OwnedDatum::Float8(raw as f64)),
    },
    SqlType::Numeric => match value {
      OwnedDatum::Numeric(_) => value,
      OwnedDatum::Int8(raw) => numeric_i64(raw),
      OwnedDatum::Int4(raw) => numeric_i64(i64::from(raw)),
      OwnedDatum::Int2(raw) => numeric_i64(i64::from(raw)),
      OwnedDatum::Oid(raw) => numeric_i64(i64::from(raw)),
      OwnedDatum::Uint8(raw) => OwnedDatum::Numeric(SqlDecimal::finite(BigDecimal::from(raw))),
      OwnedDatum::Text(raw) => numeric_text(raw.as_str()),
      other => other,
    },
    SqlType::Timestamp | SqlType::TimestampTz => match value {
      OwnedDatum::Timestamp(_) => value,
      other => as_i64(&other)
        .and_then(|micros| Timestamp::from_microsecond(micros).ok())
        .map_or(other.clone(), OwnedDatum::Timestamp),
    },
    SqlType::Date => match value {
      OwnedDatum::Date(_) => value,
      other => as_i64(&other)
        .and_then(|day| i32::try_from(day).ok())
        .map_or(other.clone(), OwnedDatum::Date),
    },
    SqlType::Bytea => match value {
      OwnedDatum::Bytea(_) => value,
      OwnedDatum::Text(item) => OwnedDatum::Bytea(item.as_str().as_bytes().to_vec().into()),
      other => other,
    },
    _ => value,
  }
}

fn to_i32(value: &OwnedDatum) -> Option<i32> {
  as_i64(value).and_then(|raw| i32::try_from(raw).ok())
}

fn numeric_i64(value: i64) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(BigDecimal::from(value)))
}

/// Renders a packed element list in `int2vector` / `oidvector` text form.
fn vector_text_of(value: &OwnedDatum) -> OwnedDatum {
  let OwnedDatum::Array(array) = value else {
    return text_of(value);
  };
  let view = array.as_ref();
  let mut out = String::new();
  for index in 0..view.len() {
    if index != 0 {
      out.push(' ');
    }
    let element = view.get_owned(index).unwrap_or(OwnedDatum::Null);
    if let Some(raw) = to_text(&element) {
      out.push_str(&raw);
    }
  }
  text(out)
}

fn text_of(value: &OwnedDatum) -> OwnedDatum {
  match value {
    OwnedDatum::Text(_) => value.clone(),
    OwnedDatum::Bool(item) => text(if *item { "t" } else { "f" }),
    OwnedDatum::Int1(item) => text(item.to_string()),
    OwnedDatum::Int2(item) => text(item.to_string()),
    OwnedDatum::Int4(item) => text(item.to_string()),
    OwnedDatum::Int8(item) => text(item.to_string()),
    OwnedDatum::Uint1(item) => text(item.to_string()),
    OwnedDatum::Uint2(item) => text(item.to_string()),
    OwnedDatum::Uint4(item) => text(item.to_string()),
    OwnedDatum::Uint8(item) => text(item.to_string()),
    OwnedDatum::Oid(item) => text(item.to_string()),
    OwnedDatum::Float4(item) => text(item.to_string()),
    OwnedDatum::Float8(item) => text(item.to_string()),
    OwnedDatum::Numeric(item) => text(item.to_string()),
    OwnedDatum::Null => OwnedDatum::Null,
    other => other.clone(),
  }
}
