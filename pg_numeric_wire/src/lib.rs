//! Encode and decode a single PostgreSQL binary NUMERIC payload, without a field length.
//! Finite values use a signed coefficient times ten raised to the negative scale.
#![forbid(unsafe_code)]

mod decode;
mod encode;
pub mod error;

use error::Error;

const NEG: u16 = 0x4000;
const MAX_SCALE: i64 = 16383;
const BASE: u16 = 10_000;
const POWER: [u16; 4] = [1, 10, 100, 1000];
const HEADER: usize = 8;

/// Non-finite NUMERIC values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum Special {
  NaN = 0xc000,
  Infinity = 0xd000,
  NegInfinity = 0xf000,
}

/// Decoded value. Decimal is an exact, signed, fixed-point string.
#[derive(Debug, PartialEq, Eq)]
pub enum Numeric {
  Small(i128, i16),
  Decimal(String),
  Special(Special),
}

impl Numeric {
  /// Validate the entire payload. Reject nonzero digits beyond its display scale.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    decode::read(raw)
  }

  /// Append a finite value without allocating scratch space. Scale must be in 0..=16383.
  pub fn write_i128(out: &mut Vec<u8>, coef: i128, scale: i16) -> Result<(), Error> {
    encode::small(out, coef, scale)
  }

  /// Append a signed ASCII integer coefficient with an external decimal scale.
  /// A negative scale adds implicit integer zeros. Leading zeros are accepted.
  pub fn write_coefficient(out: &mut Vec<u8>, coef: &str, scale: i64) -> Result<(), Error> {
    encode::decimal(out, coef, scale)
  }
}

impl Special {
  /// Append a canonical non-finite value.
  pub fn write(self, out: &mut Vec<u8>) {
    encode::header(out, 0, 0, self as u16, 0);
  }
}
