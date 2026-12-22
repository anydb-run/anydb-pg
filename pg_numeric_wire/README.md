[![crates.io](https://img.shields.io/crates/v/pg_numeric_wire.svg)](https://crates.io/crates/pg_numeric_wire) [![docs.rs](https://img.shields.io/docsrs/pg_numeric_wire)](https://docs.rs/pg_numeric_wire) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# Binary Encoding and Decoding of Decimal Numbers

Converts between PostgreSQL's binary numeric format and decimal coefficients. Only field contents are read or written; length prefixes are handled by the caller. Common integer coefficients are grouped directly on the stack, and decoding borrows the input, constructing a decimal string only when the value exceeds the integer range.

- [Usage](#usage)

## Usage

```rust
use pg_numeric_wire::Numeric;

fn main() {
  let mut buf = Vec::new();
  Numeric::write_i128(&mut buf, -12345, 2).unwrap();
  assert_eq!(Numeric::decode(&buf).unwrap(), Numeric::Small(-12345, 2));
  buf.clear();
  Numeric::write_coefficient(&mut buf, "123", -2).unwrap();
  assert_eq!(Numeric::decode(&buf).unwrap(), Numeric::Small(12300, 0));
}
```

Multiplying the coefficient by ten to the negative scale power yields the actual value. `write_i128` accepts a non-negative scale; `write_coefficient` accepts a decimal integer string with an optional sign and also supports negative scales. `Special::write` writes NaN or positive/negative infinity. Writes are appended to the existing buffer, and invalid parameters leave the original content intact.

`Numeric::decode` validates the entire data segment and returns the integer coefficient and scale, precise decimal text, or special values. The displayed scale is at most 16383, the weight is a signed short integer, and the number of groups is an unsigned short integer. Extra bytes, invalid groups, and non-zero digits exceeding the display precision all trigger errors.

