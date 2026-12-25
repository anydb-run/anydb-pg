use core::ptr;
use std::net::{IpAddr, Ipv4Addr};

use anydb_base::{Datum, JsonbDoc, OidMap, OwnedDatum, SqlType};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, ProtoError, decode_array_binary, encode_array_binary, encode_array_text,
  encode_datum_binary, encode_datum_text, encode_datum_typed,
};
use ipnet::IpNet;
use uuid::Uuid;

use super::common::{binary_round_trip, numeric, text_round_trip};

#[test]
fn integer_round_trip() {
  let value_li = [
    (Datum::Int1(i8::MIN), SqlType::Int1),
    (Datum::Int1(i8::MAX), SqlType::Int1),
    (Datum::Uint1(u8::MAX), SqlType::Uint1),
    (Datum::Int2(i16::MIN), SqlType::Int2),
    (Datum::Uint2(u16::MAX), SqlType::Uint2),
    (Datum::Int4(i32::MIN), SqlType::Int4),
    (Datum::Uint4(u32::MAX), SqlType::Uint4),
    (Datum::Int8(i64::MIN), SqlType::Int8),
    (Datum::Uint8(u64::MAX), SqlType::Uint8),
    (Datum::Int128(i128::MIN.into()), SqlType::Int128),
    (Datum::Uint128(u128::MAX.into()), SqlType::Uint128),
  ];
  for (datum, sql_type) in value_li {
    text_round_trip(datum, sql_type);
    binary_round_trip(datum, sql_type);
  }
}

#[test]
fn integer_text_is_exact() {
  let case_li = [
    (Datum::Int1(-128), "-128"),
    (Datum::Uint1(255), "255"),
    (Datum::Int8(i64::MIN), "-9223372036854775808"),
    (Datum::Uint8(u64::MAX), "18446744073709551615"),
    (
      Datum::Int128(i128::MIN.into()),
      "-170141183460469231731687303715884105728",
    ),
    (
      Datum::Uint128(u128::MAX.into()),
      "340282366920938463463374607431768211455",
    ),
  ];
  for (datum, expected) in case_li {
    let mut out = Vec::new();
    encode_datum_text(datum, &mut out).unwrap();
    assert_eq!(out, expected.as_bytes());
  }
}

#[test]
fn scalar_round_trip() {
  text_round_trip(Datum::Bool(true), SqlType::Bool);
  binary_round_trip(Datum::Bool(false), SqlType::Bool);
  text_round_trip(Datum::Float4(1.5), SqlType::Float4);
  binary_round_trip(Datum::Float8(-2.25), SqlType::Float8);
  text_round_trip(Datum::Text("héllo"), SqlType::Text);
  binary_round_trip(Datum::Bytea(&[0, 1, 0xff, 7]), SqlType::Bytea);
  let uuid = Uuid::from_bytes([
    0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
  ]);
  text_round_trip(Datum::Uuid(uuid), SqlType::Uuid);
  binary_round_trip(Datum::Uuid(uuid), SqlType::Uuid);
  let net = IpNet::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 0)), 24).unwrap();
  text_round_trip(Datum::Inet(net), SqlType::Inet);
  binary_round_trip(Datum::Inet(net), SqlType::Inet);

  // A full-length netmask is omitted in PostgreSQL text output.
  let host = IpNet::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 32).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Inet(host), &mut out).unwrap();
  assert_eq!(out, b"127.0.0.1");
  text_round_trip(Datum::Inet(host), SqlType::Inet);

  // cidr keeps the prefix in text and sets the binary `is_cidr` flag.
  let mut out = Vec::new();
  anydb_pg_proto::encode_datum_typed(SqlType::Cidr, Datum::Inet(host), FormatCode::Text, &mut out)
    .unwrap();
  assert_eq!(out, b"127.0.0.1/32");

  // cidr text is the network address, so host bits are cleared.
  let with_host = IpNet::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)), 24).unwrap();
  out.clear();
  anydb_pg_proto::encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(with_host),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"192.168.1.0/24");

  out.clear();
  anydb_pg_proto::encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(host),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out[2], 1);

  // Arrays use the typed element codec as well.
  let value_li = [Datum::Inet(host)];
  let mut out = Vec::new();
  encode_array_text(SqlType::Cidr, &value_li, &mut out).unwrap();
  assert_eq!(out, b"{127.0.0.1/32}");
  out.clear();
  encode_array_binary(SqlType::Cidr, &value_li, &mut out).unwrap();
  assert_eq!(
    decode_array_binary(SqlType::Cidr, &out).unwrap(),
    vec![OwnedDatum::Inet(host)]
  );
}

#[test]
fn float_text_matches_postgres() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Float8(1.5), &mut out).unwrap();
  assert_eq!(out, b"1.5");
  out.clear();
  encode_datum_text(Datum::Float4(f32::NAN), &mut out).unwrap();
  assert_eq!(out, b"NaN");
  out.clear();
  encode_datum_text(Datum::Float8(f64::INFINITY), &mut out).unwrap();
  assert_eq!(out, b"Infinity");
  out.clear();
  encode_datum_text(Datum::Float8(f64::NEG_INFINITY), &mut out).unwrap();
  assert_eq!(out, b"-Infinity");

  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_text(SqlType::Float8, b"NaN").unwrap();
  assert!(matches!(decoded, Datum::Float8(value) if value.is_nan()));
}

#[test]
fn numeric_binary_rejects_lost_digit() {
  // 0.12345 with dscale 2: the `345000` tail would be dropped.
  let raw = [
    0x00, 0x02, // digit_len
    0xFF, 0xFF, // weight -1
    0x00, 0x00, // positive sign
    0x00, 0x02, // dscale 2
    0x04, 0xD2, // digit 1234
    0x13, 0x88, // digit 5000
  ];
  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &raw),
    Err(ProtoError::BadValue("numeric"))
  ));

  // The same value already has zeros past the display scale, so truncation is
  // lossless and must still decode.
  let zero_li = [
    0x00, 0x01, // digit_len
    0xFF, 0xFF, // weight -1
    0x00, 0x00, // positive sign
    0x00, 0x02, // dscale 2
    0x04, 0xB0, // digit 1200
  ];
  let decoded = buf.decode_binary(SqlType::Numeric, &zero_li).unwrap();
  assert_eq!(decoded, Datum::Numeric(&numeric("0.12")));
}

#[test]
fn numeric_wire_scale_boundary() {
  // A single base-10000 group represents 10^-16383 without a padded buffer.
  let mut raw = [0, 1, 0xf0, 0, 0, 0, 0x3f, 0xff, 0, 10];
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(SqlType::Numeric, &raw).unwrap();
  assert_eq!(decoded, Datum::Numeric(&numeric("1e-16383")));
  let mut encoded = Vec::new();
  encode_datum_binary(decoded, &mut encoded).unwrap();
  assert_eq!(encoded, raw);

  raw[6..8].copy_from_slice(&16_384_u16.to_be_bytes());
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &raw),
    Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: 16_384,
    })
  ));
}

#[test]
fn numeric_large_and_invalid_wire_value() {
  let mut buf = DecodeBuf::new();
  for text in [
    "-170141183460469231731687303715884105728",
    "-1234567890123456789012345678901234567890123456.78900",
    "0.000000000000000000000000000000000000000001",
    "1234567890123456789012345678901234567890123456e10",
  ] {
    let value = numeric(text);
    let mut out = Vec::new();
    encode_datum_binary(Datum::Numeric(&value), &mut out).unwrap();
    let decoded = buf.decode_binary(SqlType::Numeric, &out).unwrap();
    assert_eq!(decoded, Datum::Numeric(&value));
    let mut again = Vec::new();
    encode_datum_binary(decoded, &mut again).unwrap();
    assert_eq!(again, out);
  }

  let truncated = [0, 1, 0, 0, 0, 0, 0, 0];
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &truncated),
    Err(ProtoError::Eof { .. })
  ));
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &[0; 9]),
    Err(ProtoError::Trailing(1))
  ));
  let bad_nan = [0, 1, 0, 0, 0xc0, 0, 0, 0, 0, 1];
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &bad_nan),
    Err(ProtoError::BadValue("numeric sign"))
  ));
}

#[test]
fn numeric_round_trip() {
  let case_li = [
    "0",
    "0.0000",
    "123.4500",
    "-0.0001",
    "0.00000001",
    "0.0000000000001",
    "0.000000000000000000001",
    "1000",
    "-99999999999999999999.123456789",
    "NaN",
    "Infinity",
    "-Infinity",
  ];
  for text in case_li {
    let value = numeric(text);
    let mut out = Vec::new();
    encode_datum_text(Datum::Numeric(&value), &mut out).unwrap();
    let mut buf = DecodeBuf::new();
    let decoded = buf.decode_text(SqlType::Numeric, &out).unwrap();
    assert_eq!(decoded, Datum::Numeric(&value));

    let mut out = Vec::new();
    encode_datum_binary(Datum::Numeric(&value), &mut out).unwrap();
    let decoded = buf.decode_binary(SqlType::Numeric, &out).unwrap();
    assert_eq!(decoded, Datum::Numeric(&value));
  }

  let mut out = Vec::new();
  encode_datum_text(Datum::Numeric(&numeric("123.4500")), &mut out).unwrap();
  assert_eq!(out, b"123.4500");
  out.clear();
  encode_datum_text(Datum::Numeric(&numeric("1e3")), &mut out).unwrap();
  assert_eq!(out, b"1000");
}

#[test]
fn bytea_text_form() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"\\x00ff").unwrap(),
    Datum::Bytea(&[0, 0xff])
  );
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"a\\\\b").unwrap(),
    Datum::Bytea(b"a\\b")
  );
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"\\001").unwrap(),
    Datum::Bytea(&[1])
  );
}

#[test]
fn bytea_recovers_after_invalid_input_and_borrows_plain_text() {
  let mut buf = DecodeBuf::new();
  for raw in [br"\x12gg".as_slice(), br"\xabc", br"\377\400", br"a\0"] {
    assert!(matches!(
      buf.decode_text(SqlType::Bytea, raw),
      Err(ProtoError::BadValue("bytea"))
    ));
    assert_eq!(
      buf.decode_text(SqlType::Bytea, br"\XAf").unwrap(),
      Datum::Bytea(&[0xaf])
    );
  }
  let raw = b"abc";
  let Datum::Bytea(bytes) = buf.decode_text(SqlType::Bytea, raw).unwrap() else {
    panic!("expected bytea");
  };
  assert!(ptr::eq(bytes, raw.as_slice()));
}

#[test]
fn decode_dispatch_matches_format() {
  let mut out = Vec::new();
  anydb_pg_proto::encode_datum(Datum::Int4(7), FormatCode::Text, &mut out).unwrap();
  assert_eq!(out, b"7");
  out.clear();
  anydb_pg_proto::encode_datum(Datum::Int4(7), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, 7_i32.to_be_bytes());

  let mut buf = DecodeBuf::new();
  let decoded = buf.decode(SqlType::Int4, FormatCode::Binary, &out).unwrap();
  assert_eq!(decoded, Datum::Int4(7));
}

#[test]
fn vector_codec_matches_pgvector_text_and_binary() {
  let value = [1.5_f32, -2.5];
  let mut out = Vec::new();
  encode_datum_text(Datum::Vector(&value), &mut out).unwrap();
  assert_eq!(out, b"[1.5,-2.5]");
  out.clear();
  encode_datum_text(Datum::Vector(&[]), &mut out).unwrap();
  assert_eq!(out, b"[]");

  out.clear();
  encode_datum_binary(Datum::Vector(&value), &mut out).unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&2_u16.to_be_bytes());
  expected.extend_from_slice(&0_u16.to_be_bytes());
  expected.extend_from_slice(&value[0].to_bits().to_be_bytes());
  expected.extend_from_slice(&value[1].to_bits().to_be_bytes());
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Vector,
    Datum::Vector(&value),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, expected);

  out.clear();
  assert!(
    encode_datum_typed(
      SqlType::Int4,
      Datum::Vector(&value),
      FormatCode::Text,
      &mut out
    )
    .is_err()
  );
  let too_long = vec![0.0_f32; usize::from(u16::MAX) + 1];
  out.clear();
  assert!(matches!(
    encode_datum_binary(Datum::Vector(&too_long), &mut out),
    Err(ProtoError::BadValue("vector"))
  ));
}

#[test]
fn jsonb_codec_prefixes_the_binary_version() {
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Jsonb(doc.as_ref()), &mut out).unwrap();
  assert_eq!(out, br#"{"a":1}"#);

  out.clear();
  encode_datum_binary(Datum::Jsonb(doc.as_ref()), &mut out).unwrap();
  let mut expected = Vec::with_capacity(doc.as_bytes().len() + 1);
  expected.push(1);
  expected.extend_from_slice(br#"{"a":1}"#);
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Jsonb,
    Datum::Jsonb(doc.as_ref()),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, expected);
}

#[test]
fn oid_codec_writes_an_unsigned_word() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Oid(26), &mut out).unwrap();
  assert_eq!(out, b"26");
  out.clear();
  encode_datum_text(Datum::Oid(u32::MAX), &mut out).unwrap();
  assert_eq!(out, b"4294967295");

  out.clear();
  encode_datum_binary(Datum::Oid(26), &mut out).unwrap();
  assert_eq!(out, 26_u32.to_be_bytes());
  out.clear();
  encode_datum_typed(SqlType::Oid, Datum::Oid(26), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, 26_u32.to_be_bytes());
  // A raw `u32` datum is still accepted for an `oid` column.
  out.clear();
  encode_datum_typed(SqlType::Oid, Datum::Uint4(7), FormatCode::Text, &mut out).unwrap();
  assert_eq!(out, b"7");
}

#[test]
fn new_type_width_is_reported() {
  assert_eq!(OidMap::type_len(SqlType::TimeTz), 12);
  assert_eq!(OidMap::type_len(SqlType::Oid), 4);
  assert_eq!(OidMap::type_len(SqlType::Vector), -1);
  assert_eq!(OidMap::type_len(SqlType::Jsonb), -1);
}

#[test]
fn packed_array_jsonb_and_small_numeric_round_trip() {
  use anydb_base::{SqlArray, SqlArrayRef};
  use anydb_pg_proto::{
    decode_jsonb_binary, decode_jsonb_text, decode_pg_array_binary, decode_pg_array_text,
  };

  let small = numeric("12345.67890");
  assert!(small.is_small());
  let mut out = Vec::new();
  encode_datum_binary(Datum::Numeric(&small), &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(SqlType::Numeric, &out).unwrap();
  assert_eq!(decoded, Datum::Numeric(&small));

  let jb = decode_jsonb_text(br#"{"b": 2, "a": [1, "x"]}"#).unwrap();
  let mut wire_bin = Vec::new();
  encode_datum_binary(Datum::Jsonb(jb.as_ref()), &mut wire_bin).unwrap();
  let jb2 = decode_jsonb_binary(&wire_bin).unwrap();
  assert_eq!(jb, jb2);

  let arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(-42),
    ],
  )
  .unwrap();
  let mut arr_bin = Vec::new();
  encode_datum_binary(Datum::Array(arr.as_ref()), &mut arr_bin).unwrap();
  let arr_dec = decode_pg_array_binary(&arr_bin).unwrap();
  assert_eq!(arr, arr_dec);
  let buf_dec = buf.decode_binary(SqlType::AnyArray, &arr_bin).unwrap();
  assert_eq!(buf_dec, Datum::Array(arr.as_ref()));

  let t_arr = SqlArray::from_owned_slice(
    SqlType::Text,
    &[
      OwnedDatum::Text("hello, world".into()),
      OwnedDatum::Text("NULL".into()),
      OwnedDatum::Null,
    ],
  )
  .unwrap();
  let mut t_txt = Vec::new();
  encode_datum_text(Datum::Array(t_arr.as_ref()), &mut t_txt).unwrap();
  let t_dec = decode_pg_array_text(SqlType::Text, &t_txt).unwrap();
  assert_eq!(t_arr, t_dec);
  assert_eq!(SqlArrayRef::from_bytes(t_dec.as_bytes()).unwrap().len(), 3);
}

#[test]
fn json_cstring_and_oid_text_round_trip() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Json, br#"{"a":1}"#).unwrap(),
    Datum::Text(r#"{"a":1}"#)
  );
  assert_eq!(
    buf.decode_text(SqlType::Cstring, b"name").unwrap(),
    Datum::Text("name")
  );
  assert_eq!(
    buf.decode_text(SqlType::Unknown, b"?").unwrap(),
    Datum::Text("?")
  );
  assert_eq!(
    buf.decode_text(SqlType::Oid, b"42").unwrap(),
    Datum::Oid(42)
  );
  assert_eq!(
    buf
      .decode_binary(SqlType::Oid, &42_u32.to_be_bytes())
      .unwrap(),
    Datum::Oid(42)
  );
}

#[test]
fn bit_and_pg_lsn_typed_encodings_match_postgres() {
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Bit,
    Datum::Text("10101"),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, [0, 0, 0, 5, 0b1010_1000]);

  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_binary(SqlType::Bit, &out).unwrap(),
    Datum::Text("10101")
  );

  out.clear();
  encode_datum_typed(
    SqlType::PgLsn,
    Datum::Uint8(0x1_0000_0002),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"1/00000002");
}

#[test]
fn cidr_rejects_host_bits_and_encodes_truncated() {
  let host = IpNet::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 24).unwrap();
  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_text(SqlType::Cidr, b"127.0.0.1/24"),
    Err(ProtoError::BadValue("cidr"))
  ));

  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(host),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(
    buf.decode_binary(SqlType::Cidr, &out).unwrap(),
    Datum::Inet(host.trunc())
  );
}

#[test]
fn timestamp_infinity_is_reported_as_unsupported() {
  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_text(SqlType::Timestamp, b"infinity"),
    Err(ProtoError::Unsupported(..))
  ));
  let raw = i64::MAX.to_be_bytes();
  assert!(matches!(
    buf.decode_binary(SqlType::Timestamp, &raw),
    Err(ProtoError::Unsupported(..))
  ));
}

#[test]
fn infinite_date_binary_is_reported_as_unsupported() {
  let mut buf = DecodeBuf::new();
  for raw in [i32::MIN.to_be_bytes(), i32::MAX.to_be_bytes()] {
    assert!(matches!(
      buf.decode_binary(SqlType::Date, &raw),
      Err(ProtoError::Unsupported("date", "infinity"))
    ));
  }
}
