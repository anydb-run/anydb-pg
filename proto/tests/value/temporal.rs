use anydb_base::{Datum, JsonbDoc, MICRO_PER_DAY, SqlInterval, SqlType};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, PG_EPOCH_UNIX_DAY, PG_EPOCH_UNIX_MICRO, ProtoError, TimeZoneSpec,
  encode_datum_binary, encode_datum_text, encode_datum_typed, encode_datum_typed_tz,
};
use jiff::Timestamp;

use super::common::{binary_round_trip, text_round_trip};

#[test]
fn timestamp_round_trip() {
  let micro = 1_700_000_000_123_456;
  let timestamp = Timestamp::from_microsecond(micro).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Timestamp(timestamp), &mut out).unwrap();
  assert_eq!(out, b"2023-11-14 22:13:20.123456");
  text_round_trip(Datum::Timestamp(timestamp), SqlType::Timestamp);
  binary_round_trip(Datum::Timestamp(timestamp), SqlType::Timestamp);

  let mut out = Vec::new();
  encode_datum_binary(Datum::Timestamp(timestamp), &mut out).unwrap();
  let expected = (micro - PG_EPOCH_UNIX_MICRO).to_be_bytes();
  assert_eq!(out, expected);
}

#[test]
fn timestamptz_text_uses_the_session_offset() {
  let instant = Timestamp::from_microsecond(1_704_067_200_000_000).unwrap();
  let case_li = [
    ("UTC", "2024-01-01 00:00:00+00"),
    ("Asia/Shanghai", "2024-01-01 08:00:00+08"),
    ("+05:30", "2024-01-01 05:30:00+05:30"),
    ("America/New_York", "2023-12-31 19:00:00-05"),
  ];
  for (zone, want) in case_li {
    let zone = TimeZoneSpec::parse(zone);
    let mut out = Vec::new();
    encode_datum_typed_tz(
      SqlType::TimestampTz,
      Datum::Timestamp(instant),
      FormatCode::Text,
      &mut out,
      Some(&zone),
    )
    .unwrap();
    assert_eq!(out, want.as_bytes(), "{zone:?}");
  }

  // The stateless path keeps the historical UTC spelling.
  let mut out = Vec::new();
  encode_datum_typed_tz(
    SqlType::TimestampTz,
    Datum::Timestamp(instant),
    FormatCode::Text,
    &mut out,
    None,
  )
  .unwrap();
  assert_eq!(out, b"2024-01-01 00:00:00+00");
}

#[test]
fn date_codec_uses_unix_days_and_converts_to_pg_epoch() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Date(0), &mut out).unwrap();
  assert_eq!(out, b"1970-01-01");
  out.clear();
  encode_datum_text(Datum::Date(PG_EPOCH_UNIX_DAY), &mut out).unwrap();
  assert_eq!(out, b"2000-01-01");
  out.clear();
  encode_datum_text(Datum::Date(-719_163), &mut out).unwrap();
  assert_eq!(out, b"0001-12-31 BC");

  out.clear();
  encode_datum_binary(Datum::Date(PG_EPOCH_UNIX_DAY), &mut out).unwrap();
  assert_eq!(out, 0_i32.to_be_bytes());
  out.clear();
  encode_datum_binary(Datum::Date(0), &mut out).unwrap();
  assert_eq!(out, (-PG_EPOCH_UNIX_DAY).to_be_bytes());

  out.clear();
  encode_datum_typed(
    SqlType::Date,
    Datum::Date(19_723),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"2024-01-01");
  out.clear();
  encode_datum_typed(
    SqlType::Date,
    Datum::Date(PG_EPOCH_UNIX_DAY),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, 0_i32.to_be_bytes());

  out.clear();
  assert!(
    encode_datum_typed(
      SqlType::Date,
      Datum::Date(i32::MIN),
      FormatCode::Binary,
      &mut out
    )
    .is_err()
  );
  assert!(
    encode_datum_typed(
      SqlType::Timestamp,
      Datum::Date(0),
      FormatCode::Text,
      &mut out
    )
    .is_err()
  );
}

#[test]
fn time_codec_writes_micro_and_signed_text() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Time(3_723_000_000), &mut out).unwrap();
  assert_eq!(out, b"01:02:03");
  out.clear();
  encode_datum_text(Datum::Time(-1_500_000), &mut out).unwrap();
  assert_eq!(out, b"-00:00:01.5");

  out.clear();
  encode_datum_binary(Datum::Time(1_234_567), &mut out).unwrap();
  assert_eq!(out, 1_234_567_i64.to_be_bytes());
  out.clear();
  encode_datum_typed(
    SqlType::Time,
    Datum::Time(3_723_000_000),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"01:02:03");
  out.clear();
  encode_datum_typed(SqlType::Time, Datum::Time(-1), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, (-1_i64).to_be_bytes());
}

#[test]
fn timetz_codec_negates_the_zone_on_the_wire() {
  let mut out = Vec::new();
  encode_datum_text(Datum::TimeTz(3_723_000_000, 3_630), &mut out).unwrap();
  assert_eq!(out, b"01:02:03+01:00:30");
  out.clear();
  encode_datum_text(Datum::TimeTz(0, 90), &mut out).unwrap();
  assert_eq!(out, b"00:00:00+00:01:30");
  out.clear();
  encode_datum_text(Datum::TimeTz(0, -45), &mut out).unwrap();
  assert_eq!(out, b"00:00:00-00:00:45");

  // PostgreSQL sends the zone as seconds west of UTC, so the sign flips.
  for (offset, zone) in [(28_800_i32, -28_800_i32), (-18_000, 18_000), (0, 0)] {
    out.clear();
    encode_datum_binary(Datum::TimeTz(5, offset), &mut out).unwrap();
    let mut expected = Vec::new();
    expected.extend_from_slice(&5_i64.to_be_bytes());
    expected.extend_from_slice(&zone.to_be_bytes());
    assert_eq!(out, expected);
  }

  out.clear();
  encode_datum_typed(
    SqlType::TimeTz,
    Datum::TimeTz(5, 28_800),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&5_i64.to_be_bytes());
  expected.extend_from_slice(&(-28_800_i32).to_be_bytes());
  assert_eq!(out, expected);
}

#[test]
fn interval_codec_writes_three_field_li_in_pg_order() {
  let interval = SqlInterval {
    month: 1,
    day: 2,
    micro: 3_723_000_000,
  };
  let mut out = Vec::new();
  encode_datum_text(Datum::Interval(interval), &mut out).unwrap();
  assert_eq!(out, b"1 mon 2 days 01:02:03");
  out.clear();
  encode_datum_text(Datum::Interval(SqlInterval::default()), &mut out).unwrap();
  assert_eq!(out, b"00:00:00");

  out.clear();
  encode_datum_binary(Datum::Interval(interval), &mut out).unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&interval.micro.to_be_bytes());
  expected.extend_from_slice(&interval.day.to_be_bytes());
  expected.extend_from_slice(&interval.month.to_be_bytes());
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Interval,
    Datum::Interval(interval),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"1 mon 2 days 01:02:03");
}

#[test]
fn timestamptz_text_carries_the_utc_offset() {
  let micro = 1_700_000_000_123_456;
  let timestamp = Timestamp::from_microsecond(micro).unwrap();
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::TimestampTz,
    Datum::Timestamp(timestamp),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"2023-11-14 22:13:20.123456+00");

  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::TimestampTz, &out).unwrap(),
    Datum::Timestamp(timestamp)
  );
  binary_round_trip(Datum::Timestamp(timestamp), SqlType::TimestampTz);

  // A non-zero offset is normalized to UTC.
  let raw = b"2023-11-14 22:13:20.123456+05:30";
  let decoded = buf.decode_text(SqlType::TimestampTz, raw).unwrap();
  let expected = Timestamp::from_microsecond(micro - 5 * 3_600_000_000 - 30 * 60_000_000).unwrap();
  assert_eq!(decoded, Datum::Timestamp(expected));
}

#[test]
fn temporal_and_extension_text_decode() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Date, b"1970-01-01").unwrap(),
    Datum::Date(0)
  );
  assert_eq!(
    buf.decode_text(SqlType::Date, b"2000-01-01").unwrap(),
    Datum::Date(PG_EPOCH_UNIX_DAY)
  );
  assert_eq!(
    buf.decode_text(SqlType::Date, b"0001-12-31 BC").unwrap(),
    Datum::Date(-719_163)
  );
  assert_eq!(
    buf.decode_text(SqlType::Time, b"01:02:03").unwrap(),
    Datum::Time(3_723_000_000)
  );
  // `time` is restricted to the PostgreSQL range `00:00:00..=24:00:00`.
  assert!(matches!(
    buf.decode_text(SqlType::Time, b"-00:00:01.5"),
    Err(ProtoError::BadValue("time"))
  ));
  assert_eq!(
    buf.decode_text(SqlType::Time, b"24:00:00").unwrap(),
    Datum::Time(MICRO_PER_DAY)
  );
  assert_eq!(
    buf
      .decode_text(SqlType::TimeTz, b"01:02:03+01:00:30")
      .unwrap(),
    Datum::TimeTz(3_723_000_000, 3_630)
  );
  let interval = SqlInterval {
    month: 1,
    day: 2,
    micro: 3_723_000_000,
  };
  assert_eq!(
    buf
      .decode_text(SqlType::Interval, b"1 mon 2 days 01:02:03")
      .unwrap(),
    Datum::Interval(interval)
  );
  let vector = [1.5_f32, -2.5];
  assert_eq!(
    buf.decode_text(SqlType::Vector, b"[1.5,-2.5]").unwrap(),
    Datum::Vector(&vector)
  );
  {
    let decoded = buf.decode_text(SqlType::Jsonb, br#"{"a":1}"#).unwrap();
    let Datum::Jsonb(raw) = decoded else {
      panic!("jsonb decoded to a non-jsonb datum");
    };
    let expected = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
    assert_eq!(raw, expected.as_ref());
  }
  assert_eq!(
    buf.decode_text(SqlType::PgLsn, b"1A2B3C4D/1").unwrap(),
    Datum::Uint8(0x1A2B_3C4D_0000_0001)
  );
  assert_eq!(
    buf.decode_text(SqlType::VarBit, b"10101").unwrap(),
    Datum::Text("10101")
  );
}

#[test]
fn temporal_and_extension_binary_decode() {
  let mut buf = DecodeBuf::new();
  binary_round_trip(Datum::Date(19_723), SqlType::Date);
  binary_round_trip(Datum::Time(1_234_567), SqlType::Time);
  binary_round_trip(Datum::TimeTz(5, 28_800), SqlType::TimeTz);
  binary_round_trip(
    Datum::Interval(SqlInterval {
      month: 1,
      day: 2,
      micro: 3,
    }),
    SqlType::Interval,
  );
  let vector = [1.5_f32, -2.5];
  binary_round_trip(Datum::Vector(&vector), SqlType::Vector);
  let empty = JsonbDoc::from_json_str("{}").unwrap();
  binary_round_trip(Datum::Jsonb(empty.as_ref()), SqlType::Jsonb);

  assert_eq!(
    buf
      .decode_binary(SqlType::PgLsn, &0x1A2B_3C4D_0000_0001_u64.to_be_bytes())
      .unwrap(),
    Datum::Uint8(0x1A2B_3C4D_0000_0001)
  );

  // `varbit` binary is a bit count followed by MSB-first packed bits.
  let mut raw = Vec::new();
  raw.extend_from_slice(&5_i32.to_be_bytes());
  raw.push(0b1010_1000);
  assert_eq!(
    buf.decode_binary(SqlType::VarBit, &raw).unwrap(),
    Datum::Text("10101")
  );

  // `jsonb` binary starts with its version byte.
  let mut raw = vec![1];
  raw.extend_from_slice(b"{}");
  let decoded = buf.decode_binary(SqlType::Jsonb, &raw).unwrap();
  let Datum::Jsonb(body) = decoded else {
    panic!("jsonb decoded to a non-jsonb datum");
  };
  let expected = JsonbDoc::from_json_str("{}").unwrap();
  assert_eq!(body, expected.as_ref());
}

#[test]
fn ex2_12_temporal_wire_guards_trailing_dot_and_sentinels() {
  let mut buf = DecodeBuf::new();

  // AR101_05: trailing `.` without fractional digits must fail closed.
  for bad_ts in [
    &b"2024-01-01 00:00:00."[..],
    b"2024-01-01T00:00:00.",
    b"2024-01-01 00:00:00.+08",
  ] {
    assert!(matches!(
      buf.decode_text(SqlType::Timestamp, bad_ts),
      Err(ProtoError::BadValue("timestamp"))
    ));
    assert!(matches!(
      buf.decode_text(SqlType::TimestampTz, bad_ts),
      Err(ProtoError::BadValue("timestamptz"))
    ));
  }
  assert!(matches!(
    buf.decode_text(SqlType::Time, b"12:34:56."),
    Err(ProtoError::BadValue("time"))
  ));

  // Zero year and bad time zone offsets fail closed.
  assert!(matches!(
    buf.decode_text(SqlType::Date, b"0000-01-01"),
    Err(ProtoError::BadValue("date"))
  ));
  assert!(matches!(
    buf.decode_text(SqlType::TimeTz, b"01:02:03+25:00"),
    Err(ProtoError::BadValue("time zone offset"))
  ));

  // Text and binary infinity sentinels map consistently to `Unsupported`.
  assert!(matches!(
    buf.decode_text(SqlType::Date, b"infinity"),
    Err(ProtoError::Unsupported("date", "infinity"))
  ));
  assert!(matches!(
    buf.decode_text(SqlType::Timestamp, b"-infinity"),
    Err(ProtoError::Unsupported("timestamp", "infinity"))
  ));
  assert!(matches!(
    buf.decode_text(SqlType::TimestampTz, b"+infinity"),
    Err(ProtoError::Unsupported("timestamptz", "infinity"))
  ));
  assert!(matches!(
    buf.decode_binary(SqlType::Timestamp, &i64::MIN.to_be_bytes()),
    Err(ProtoError::Unsupported("timestamp", "infinity"))
  ));
  assert!(matches!(
    buf.decode_binary(SqlType::TimestampTz, &i64::MAX.to_be_bytes()),
    Err(ProtoError::Unsupported("timestamp", "infinity"))
  ));
  assert!(matches!(
    buf.decode_binary(SqlType::Timestamp, &[0_u8; 4]),
    Err(ProtoError::Eof { need: 8, got: 4 })
  ));

  // Interval overflow is rejected rather than wrapping.
  assert!(matches!(
    buf.decode_text(SqlType::Interval, b"9223372036854775807 years"),
    Err(ProtoError::BadValue("interval"))
  ));
}
