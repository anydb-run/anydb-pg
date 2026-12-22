//! Shared Tier-2 helpers.

use anydb_base::SqlDecimal;
use anydb_partition::{DecimalKey, FloatKey};

use super::*;

/// Parses a plain decimal string (such as `"-12.340"`) into a [`DecimalKey`].
pub fn parse_decimal_key(raw: &str) -> Option<DecimalKey> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
    (true, rest)
  } else if let Some(rest) = trimmed.strip_prefix('+') {
    (false, rest)
  } else {
    (false, trimmed)
  };
  let (int_part, frac_part) = match unsigned.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (unsigned, ""),
  };
  if (int_part.is_empty() && frac_part.is_empty())
    || !int_part.bytes().all(|b| b.is_ascii_digit())
    || !frac_part.bytes().all(|b| b.is_ascii_digit())
  {
    return None;
  }
  let scale = u32::try_from(frac_part.len()).ok()?;
  let mut digits = String::with_capacity(int_part.len() + frac_part.len());
  digits.push_str(int_part);
  digits.push_str(frac_part);
  let mag = digits.parse::<u128>().ok()?;
  let signed = if mag == 0 {
    0_i128
  } else if neg {
    if mag == (i128::MAX as u128) + 1 {
      i128::MIN
    } else {
      -i128::try_from(mag).ok()?
    }
  } else {
    i128::try_from(mag).ok()?
  };
  Some(DecimalKey::new(signed, scale))
}

/// Evaluates generated columns on `row` through `host`.
pub(crate) fn recompute_generated_with_host<B: KvStore + Clone + 'static>(
  meta: &TableMeta,
  row: &mut RowImage,
  host: &mut EmbedRoutineHost<B>,
) -> Result<(), Tier2Error> {
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped || col.attgenerated == GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr_sql)) = &col.default_val else {
      continue;
    };
    let val = host
      .eval_row_expr(meta, expr_sql.as_str(), None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    // The expression result must match the declared column type before the
    // row is encoded; otherwise a wider literal produces an undecodable cell.
    let val =
      coerce_for_column(col, val).map_err(|err| Tier2Error::message(err.message.to_string()))?;
    if let Some(slot) = row.val_li.get_mut(idx) {
      *slot = val;
    }
  }
  Ok(())
}

/// Converts a scalar datum into a partition routing key value when supported.
pub fn datum_to_part_value(datum: &OwnedDatum) -> Option<PartValue> {
  match datum {
    OwnedDatum::Null => Some(PartValue::Null),
    OwnedDatum::Bool(b) => Some(PartValue::Bool(*b)),
    OwnedDatum::Int1(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int2(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int4(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int8(v) => Some(PartValue::Int(*v)),
    OwnedDatum::Uint1(v) => Some(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint2(v) => Some(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint4(v) => Some(PartValue::Uint(u64::from(*v))),
    OwnedDatum::Uint8(v) => Some(PartValue::Uint(*v)),
    OwnedDatum::Float4(v) => Some(PartValue::Float(FloatKey::new(f64::from(*v)))),
    OwnedDatum::Float8(v) => Some(PartValue::Float(FloatKey::new(*v))),
    OwnedDatum::Numeric(dec) => match dec {
      SqlDecimal::Small(small) => u32::try_from(small.scale())
        .ok()
        .map(|scale| PartValue::Decimal(DecimalKey::new(small.coef(), scale))),
      SqlDecimal::Big(_) => parse_decimal_key(&dec.to_string()).map(PartValue::Decimal),
      SqlDecimal::NaN | SqlDecimal::Infinity | SqlDecimal::NegInfinity => None,
    },
    OwnedDatum::Text(s) => Some(PartValue::Text(s.clone())),
    OwnedDatum::Bytea(b) => Some(PartValue::Bytes(b.clone())),
    _ => None,
  }
}
