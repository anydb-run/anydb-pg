//! Shared helpers and test initialization.

use anydb_base::{Datum, SqlDecimal, SqlType};
use anydb_pg_proto::{DecodeBuf, encode_datum_binary, encode_datum_text};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

pub fn text_round_trip(datum: Datum<'_>, sql_type: SqlType) {
  let mut out = Vec::new();
  encode_datum_text(datum, &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_text(sql_type, &out).unwrap();
  assert_eq!(decoded, datum);
}

pub fn binary_round_trip(datum: Datum<'_>, sql_type: SqlType) {
  let mut out = Vec::new();
  encode_datum_binary(datum, &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(sql_type, &out).unwrap();
  assert_eq!(decoded, datum);
}

pub fn numeric(text: &str) -> SqlDecimal {
  text.parse().unwrap()
}
