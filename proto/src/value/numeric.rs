//! Adapt the PostgreSQL NUMERIC wire format to the engine decimal type.

use anydb_base::SqlDecimal;
use pg_numeric_wire::{Numeric, Special, error::Error};

use crate::error::{ProtoError, Result};

fn numeric_error(error: Error) -> ProtoError {
  match error {
    Error::Length { need, got } if got > need => ProtoError::Trailing(got - need),
    Error::Length { need, got } => ProtoError::Eof { need, got },
    Error::Scale(scale) => ProtoError::LengthLimit {
      what: "numeric scale",
      len: usize::try_from(scale).unwrap_or(usize::MAX),
    },
    Error::Weight => ProtoError::BadValue("numeric weight"),
    Error::Count(count) => ProtoError::BadNumber("numeric digits", count),
    Error::Sign => ProtoError::BadValue("numeric sign"),
    Error::Digit => ProtoError::BadValue("numeric digit"),
    Error::Precision => ProtoError::BadValue("numeric"),
  }
}

pub(crate) fn write_numeric_binary(out: &mut Vec<u8>, value: &SqlDecimal) -> Result<()> {
  match value {
    SqlDecimal::NaN => Special::NaN.write(out),
    SqlDecimal::Infinity => Special::Infinity.write(out),
    SqlDecimal::NegInfinity => Special::NegInfinity.write(out),
    SqlDecimal::Small(small) => {
      Numeric::write_i128(out, small.coef(), small.scale()).map_err(numeric_error)?;
    }
    SqlDecimal::Big(big) => {
      let (coef, scale) = big.as_bigint_and_scale();
      // The engine also promotes small coefficients when the scale exceeds 38.
      if scale >= 0
        && let Ok(scale) = i16::try_from(scale)
        && let Ok(coef) = i128::try_from(coef.as_ref())
      {
        Numeric::write_i128(out, coef, scale).map_err(numeric_error)?;
      } else {
        Numeric::write_coefficient(out, &coef.to_string(), scale).map_err(numeric_error)?;
      }
    }
  }
  Ok(())
}

pub(crate) fn read_numeric_binary(raw: &[u8]) -> Result<SqlDecimal> {
  Ok(match Numeric::decode(raw).map_err(numeric_error)? {
    Numeric::Special(Special::NaN) => SqlDecimal::NaN,
    Numeric::Special(Special::Infinity) => SqlDecimal::Infinity,
    Numeric::Special(Special::NegInfinity) => SqlDecimal::NegInfinity,
    Numeric::Small(coef, scale) => SqlDecimal::small(coef, scale),
    Numeric::Decimal(text) => text.parse().map_err(|_| ProtoError::BadValue("numeric"))?,
  })
}
