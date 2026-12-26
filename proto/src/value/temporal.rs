//! Temporal text and binary codecs backed by `pg_temporal_wire` and `civil_date`.

use pg_temporal_wire::{Error as TemporalError, PgDate, PgTimestamp};

use super::*;

pub(crate) fn parse_timestamp(text: &str) -> Result<Timestamp> {
  match pg_temporal_wire::parse_timestamp(text) {
    Ok(PgTimestamp::Finite(micro)) => {
      Timestamp::from_microsecond(micro).map_err(|_| ProtoError::BadValue("timestamp"))
    }
    Ok(PgTimestamp::NegInfinity | PgTimestamp::PosInfinity) => {
      Err(ProtoError::Unsupported("timestamp", "infinity"))
    }
    Err(_) => Err(ProtoError::BadValue("timestamp")),
  }
}

/// Parses `timestamptz` text, normalizing the numeric offset to UTC.
pub(crate) fn parse_timestamp_tz(text: &str) -> Result<Timestamp> {
  match pg_temporal_wire::parse_timestamp_tz(text) {
    Ok(PgTimestamp::Finite(micro)) => {
      Timestamp::from_microsecond(micro).map_err(|_| ProtoError::BadValue("timestamptz"))
    }
    Ok(PgTimestamp::NegInfinity | PgTimestamp::PosInfinity) => {
      Err(ProtoError::Unsupported("timestamptz", "infinity"))
    }
    Err(_) => Err(ProtoError::BadValue("timestamptz")),
  }
}

/// Parses PostgreSQL `date` text as days since the Unix epoch.
pub(crate) fn parse_date(text: &str) -> Result<i32> {
  match pg_temporal_wire::parse_date(text) {
    Ok(PgDate::Finite(day)) => Ok(day),
    Ok(PgDate::NegInfinity | PgDate::PosInfinity) => {
      Err(ProtoError::Unsupported("date", "infinity"))
    }
    Err(_) => Err(ProtoError::BadValue("date")),
  }
}

/// Parses `time` text as microseconds since midnight.
///
/// PostgreSQL accepts `00:00:00` through `24:00:00` for `time` and `timetz`.
pub(crate) fn parse_time_of_day(text: &str) -> Result<i64> {
  pg_temporal_wire::parse_time(text).map_err(|_| ProtoError::BadValue("time"))
}

/// Parses `timetz` text as microseconds plus seconds east of UTC.
pub(crate) fn parse_time_tz(text: &str) -> Result<(i64, i32)> {
  pg_temporal_wire::parse_time_tz(text).map_err(|err| match err {
    TemporalError::InvalidTimeZoneOffset => ProtoError::BadValue("time zone offset"),
    _ => ProtoError::BadValue("time"),
  })
}

/// Parses PostgreSQL `interval` text.
pub(crate) fn parse_interval(text: &str) -> Result<SqlInterval> {
  pg_temporal_wire::parse_interval(text)
    .map(|iv| SqlInterval {
      month: iv.month,
      day: iv.day,
      micro: iv.micro,
    })
    .map_err(|_| ProtoError::BadValue("interval"))
}

pub(crate) fn decode_timestamp(raw: &[u8]) -> Result<Datum<'_>> {
  match pg_temporal_wire::decode_timestamp(raw) {
    Ok(PgTimestamp::Finite(unix)) => Timestamp::from_microsecond(unix)
      .map(Datum::Timestamp)
      .map_err(|_| ProtoError::BadValue("timestamp")),
    Ok(PgTimestamp::NegInfinity | PgTimestamp::PosInfinity) => {
      Err(ProtoError::Unsupported("timestamp", "infinity"))
    }
    Err(TemporalError::InvalidBinaryLength { expected, actual }) => Err(ProtoError::Eof {
      need: expected,
      got: actual,
    }),
    Err(_) => Err(ProtoError::BadValue("timestamp")),
  }
}

pub(crate) fn write_timestamp(out: &mut Vec<u8>, timestamp: Timestamp) -> Result<()> {
  const FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";
  // PostgreSQL timestamps have microsecond precision.
  let timestamp = Timestamp::from_microsecond(timestamp.as_microsecond())
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let mut broken = BrokenDownTime::from(timestamp);
  let year = broken.year().unwrap_or(0);
  let start = out.len();
  if year <= 0 {
    // PostgreSQL prints years before 1 AD as `0002-... BC`, where year 0 is
    // `1 BC`.
    broken
      .set_year(Some(1 - year))
      .map_err(|_| ProtoError::BadValue("timestamp"))?;
    broken
      .format(FORMAT, &mut VecWriter(out))
      .map_err(|_| ProtoError::BadValue("timestamp"))?;
    trim_fraction(out, start);
    out.extend_from_slice(b" BC");
    return Ok(());
  }
  broken
    .format(FORMAT, &mut VecWriter(out))
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  trim_fraction(out, start);
  Ok(())
}

/// Drops trailing zeros and a bare decimal point from a formatted timestamp.
fn trim_fraction(out: &mut Vec<u8>, start: usize) {
  let Some(dot) = out[start..].iter().position(|&byte| byte == b'.') else {
    return;
  };
  let dot = start + dot;
  let mut end = out.len();
  while end > dot + 1 && out[end - 1] == b'0' {
    end -= 1;
  }
  if end == dot + 1 {
    end = dot;
  }
  out.truncate(end);
}
