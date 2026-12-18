//! Temporal text and binary codecs for `date`, `time`, `timetz`,
//! `timestamp`, `timestamptz` and `interval`.

use super::*;

pub(crate) fn parse_timestamp(text: &str) -> Result<Timestamp> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("timestamp", "infinity"));
  }
  // A `timestamp without time zone` ignores any zone suffix instead of
  // shifting the value.
  let (body, _offset) = split_tz_offset(text)?;
  let broken = BrokenDownTime::parse("%Y-%m-%d %H:%M:%S%.f", body)
    .or_else(|_| BrokenDownTime::parse("%Y-%m-%dT%H:%M:%S%.f", body))
    .or_else(|_| BrokenDownTime::parse("%Y-%m-%d", body))
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let datetime = broken
    .to_datetime()
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let zoned = datetime
    .to_zoned_datetime(TimeZone::UTC)
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  Ok(zoned.timestamp())
}

fn is_timestamp_infinity(text: &str) -> bool {
  text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("-infinity")
}

/// Parses `timestamptz` text, normalizing the numeric offset to UTC.
pub(crate) fn parse_timestamp_tz(text: &str) -> Result<Timestamp> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("timestamptz", "infinity"));
  }
  if let Ok(timestamp) = Timestamp::from_str(text) {
    return Ok(timestamp);
  }
  let (body, offset_sec) = split_tz_offset(text)?;
  let local = parse_timestamp(body)?;
  let offset_micro = i64::from(offset_sec)
    .checked_mul(1_000_000)
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  let unix = local
    .as_microsecond()
    .checked_sub(offset_micro)
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  Timestamp::from_microsecond(unix).map_err(|_| ProtoError::BadValue("timestamptz"))
}

/// Splits a trailing numeric or `Z` zone offset from a date, time or timestamp.
///
/// A date separator is followed by other components, so only a true
/// `±HH[:MM[:SS]]`, `±HHMM[SS]`, or `Z` suffix passes validation.
fn split_tz_offset(text: &str) -> Result<(&str, i32)> {
  if let Some(body) = text.strip_suffix(['Z', 'z'])
    && !body.is_empty()
  {
    return Ok((body.trim_ascii(), 0));
  }
  let raw = text.as_bytes();
  let Some(index) = raw.iter().rposition(|&byte| byte == b'+' || byte == b'-') else {
    return Ok((text, 0));
  };
  // A zone offset only follows a time component; without a `:` before the
  // sign the character is part of a date literal such as `2023-11-14`.
  if !text[..index].contains(':') {
    return Ok((text, 0));
  }
  let Some(offset_text) = text.get(index + 1..) else {
    return Ok((text, 0));
  };
  if index == 0
    || offset_text.is_empty()
    || !offset_text
      .bytes()
      .all(|byte| byte.is_ascii_digit() || byte == b':')
  {
    return Ok((text, 0));
  }
  let offset = parse_utc_offset(raw[index], offset_text)?;
  Ok((text[..index].trim_ascii(), offset))
}

/// Parses `HH[:MM[:SS]]` or compact `HHMM[SS]` seconds east of UTC.
fn parse_utc_offset(sign: u8, offset_text: &str) -> Result<i32> {
  let (hour, minute, second) = if offset_text.contains(':') {
    let mut part_iter = offset_text.split(':');
    let hour = parse_offset_part(part_iter.next())?;
    let minute = parse_offset_part(part_iter.next())?;
    let second = parse_offset_part(part_iter.next())?;
    if part_iter.next().is_some() {
      return Err(ProtoError::BadValue("time zone offset"));
    }
    (hour, minute, second)
  } else {
    match offset_text.len() {
      1 | 2 => (parse_offset_part(Some(offset_text))?, 0, 0),
      4 => (
        parse_offset_part(Some(&offset_text[..2]))?,
        parse_offset_part(Some(&offset_text[2..4]))?,
        0,
      ),
      6 => (
        parse_offset_part(Some(&offset_text[..2]))?,
        parse_offset_part(Some(&offset_text[2..4]))?,
        parse_offset_part(Some(&offset_text[4..6]))?,
      ),
      _ => return Err(ProtoError::BadValue("time zone offset")),
    }
  };
  if hour > 15 || minute > 59 || second > 59 {
    return Err(ProtoError::BadValue("time zone offset"));
  }
  let total = hour * 3_600 + minute * 60 + second;
  Ok(if sign == b'-' { -total } else { total })
}

fn parse_offset_part(part: Option<&str>) -> Result<i32> {
  match part {
    None => Ok(0),
    Some(text) => text
      .parse()
      .map_err(|_| ProtoError::BadValue("time zone offset")),
  }
}

/// Parses PostgreSQL `date` text as days since the Unix epoch.
pub(crate) fn parse_date(text: &str) -> Result<i32> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("date", "infinity"));
  }
  let (body, before_common_era) = match text.rsplit_once(' ') {
    Some((body, era)) if era.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  };
  let mut part_iter = body.split('-');
  let year_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  let month_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  let day_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  if part_iter.next().is_some() {
    return Err(ProtoError::BadValue("date"));
  }
  let year: i32 = year_text
    .parse()
    .map_err(|_| ProtoError::BadValue("date"))?;
  let month: u32 = month_text
    .parse()
    .map_err(|_| ProtoError::BadValue("date"))?;
  let day: u32 = day_text.parse().map_err(|_| ProtoError::BadValue("date"))?;
  if year <= 0 {
    return Err(ProtoError::BadValue("date"));
  }
  let year = if before_common_era { 1 - year } else { year };
  if !(1..=12).contains(&month) || day == 0 || day > day_in_month(year, month) {
    return Err(ProtoError::BadValue("date"));
  }
  i32::try_from(day_from_civil(i64::from(year), month, day))
    .map_err(|_| ProtoError::BadValue("date"))
}

/// Days from the Unix epoch to a proleptic Gregorian date.
const fn day_from_civil(year: i64, month: u32, day: u32) -> i64 {
  let year = if month <= 2 { year - 1 } else { year };
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let year_of_era = year - era * 400;
  let month_index = if month <= 2 {
    month as i64 + 9
  } else {
    month as i64 - 3
  };
  let day_of_year = (153 * month_index + 2) / 5 + day as i64 - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  era * 146_097 + day_of_era - 719_468
}

const fn day_in_month(year: i32, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if is_leap_year(year) => 29,
    2 => 28,
    _ => 0,
  }
}

const fn is_leap_year(year: i32) -> bool {
  year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// Parses `time` text as microseconds since midnight.
///
/// PostgreSQL accepts `00:00:00` through `24:00:00` for `time` and `timetz`.
pub(crate) fn parse_time_of_day(text: &str) -> Result<i64> {
  let micro = parse_clock(text)?;
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(ProtoError::BadValue("time"));
  }
  Ok(micro)
}

/// Parses a signed clock component for `interval`, allowing arbitrary hours.
fn parse_clock(text: &str) -> Result<i64> {
  let text = text.trim_ascii();
  let (negative, body) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.strip_prefix('+').unwrap_or(text)),
  };
  let (clock, fraction) = match body.split_once('.') {
    Some((clock, fraction)) => (clock, fraction),
    None => (body, ""),
  };
  let mut part_iter = clock.split(':');
  let hour = parse_time_part(part_iter.next(), true)?;
  let minute = parse_time_part(part_iter.next(), false)?;
  let second = parse_time_part(part_iter.next(), false)?;
  if part_iter.next().is_some() || minute > 59 || second > 59 {
    return Err(ProtoError::BadValue("time"));
  }
  let fraction_micro = parse_fraction(fraction)?;
  let micro = i64::from(hour)
    .checked_mul(3_600_000_000)
    .and_then(|hours| {
      i64::from(minute)
        .checked_mul(60_000_000)
        .and_then(|min| hours.checked_add(min))
    })
    .and_then(|secs| {
      i64::from(second)
        .checked_mul(1_000_000)
        .and_then(|sec| secs.checked_add(sec))
    })
    .and_then(|base| base.checked_add(fraction_micro))
    .ok_or(ProtoError::BadValue("time"))?;
  if negative {
    micro.checked_neg().ok_or(ProtoError::BadValue("time"))
  } else {
    Ok(micro)
  }
}

fn parse_time_part(part: Option<&str>, required: bool) -> Result<u32> {
  match part {
    None if required => Err(ProtoError::BadValue("time")),
    None => Ok(0),
    Some(text) => text.parse().map_err(|_| ProtoError::BadValue("time")),
  }
}

/// Parses fractional-second digits into microseconds, truncating beyond six
/// digits as PostgreSQL does.
fn parse_fraction(fraction: &str) -> Result<i64> {
  let mut micro = 0_i64;
  for (index, byte) in fraction.bytes().enumerate() {
    if !byte.is_ascii_digit() {
      return Err(ProtoError::BadValue("time"));
    }
    if index < 6 {
      micro = micro * 10 + i64::from(byte - b'0');
    }
  }
  for _ in fraction.len()..6 {
    micro *= 10;
  }
  Ok(micro)
}

/// Parses `timetz` text as microseconds plus seconds east of UTC.
pub(crate) fn parse_time_tz(text: &str) -> Result<(i64, i32)> {
  let (body, offset) = split_tz_offset(text.trim_ascii())?;
  Ok((parse_time_of_day(body)?, offset))
}

/// Parses PostgreSQL `interval` text.
pub(crate) fn parse_interval(text: &str) -> Result<SqlInterval> {
  let mut interval = SqlInterval::default();
  let mut pending = None;
  let mut saw_token = false;
  for token in text.split_ascii_whitespace() {
    saw_token = true;
    if token.contains(':') {
      // A clock component cannot follow a bare number.
      if pending.is_some() {
        return Err(ProtoError::BadValue("interval"));
      }
      let micro = parse_clock(token)?;
      interval.micro = interval
        .micro
        .checked_add(micro)
        .ok_or(ProtoError::BadValue("interval"))?;
      continue;
    }
    if let Ok(value) = token.parse::<i64>() {
      // Two consecutive bare numbers have no unit to apply.
      if pending.replace(value).is_some() {
        return Err(ProtoError::BadValue("interval"));
      }
      continue;
    }
    let value = pending.take().ok_or(ProtoError::BadValue("interval"))?;
    apply_interval_unit(&mut interval, token, value)?;
  }
  // A trailing bare number has no unit.
  if pending.is_some() || !saw_token {
    return Err(ProtoError::BadValue("interval"));
  }
  Ok(interval)
}

fn apply_interval_unit(interval: &mut SqlInterval, unit: &str, value: i64) -> Result<()> {
  if unit.eq_ignore_ascii_case("year") || unit.eq_ignore_ascii_case("years") {
    add_interval_i32(&mut interval.month, value, 12)
  } else if unit.eq_ignore_ascii_case("mon")
    || unit.eq_ignore_ascii_case("mons")
    || unit.eq_ignore_ascii_case("month")
    || unit.eq_ignore_ascii_case("months")
  {
    add_interval_i32(&mut interval.month, value, 1)
  } else if unit.eq_ignore_ascii_case("day") || unit.eq_ignore_ascii_case("days") {
    add_interval_i32(&mut interval.day, value, 1)
  } else if unit.eq_ignore_ascii_case("hour") || unit.eq_ignore_ascii_case("hours") {
    add_interval_i64(&mut interval.micro, value, 3_600_000_000)
  } else if unit.eq_ignore_ascii_case("min")
    || unit.eq_ignore_ascii_case("mins")
    || unit.eq_ignore_ascii_case("minute")
    || unit.eq_ignore_ascii_case("minutes")
  {
    add_interval_i64(&mut interval.micro, value, 60_000_000)
  } else if unit.eq_ignore_ascii_case("sec")
    || unit.eq_ignore_ascii_case("secs")
    || unit.eq_ignore_ascii_case("second")
    || unit.eq_ignore_ascii_case("seconds")
  {
    add_interval_i64(&mut interval.micro, value, 1_000_000)
  } else if unit.eq_ignore_ascii_case("millisecond")
    || unit.eq_ignore_ascii_case("milliseconds")
    || unit.eq_ignore_ascii_case("ms")
  {
    add_interval_i64(&mut interval.micro, value, 1_000)
  } else if unit.eq_ignore_ascii_case("microsecond")
    || unit.eq_ignore_ascii_case("microseconds")
    || unit.eq_ignore_ascii_case("us")
  {
    add_interval_i64(&mut interval.micro, value, 1)
  } else {
    Err(ProtoError::BadValue("interval"))
  }
}

fn add_interval_i32(target: &mut i32, value: i64, factor: i64) -> Result<()> {
  let scaled = value
    .checked_mul(factor)
    .and_then(|scaled| i32::try_from(scaled).ok())
    .ok_or(ProtoError::BadValue("interval"))?;
  *target = target
    .checked_add(scaled)
    .ok_or(ProtoError::BadValue("interval"))?;
  Ok(())
}

fn add_interval_i64(target: &mut i64, value: i64, factor: i64) -> Result<()> {
  let scaled = value
    .checked_mul(factor)
    .ok_or(ProtoError::BadValue("interval"))?;
  *target = target
    .checked_add(scaled)
    .ok_or(ProtoError::BadValue("interval"))?;
  Ok(())
}

pub(crate) fn decode_timestamp(raw: &[u8]) -> Result<Datum<'_>> {
  let micro = i64::from_be_bytes(fixed(raw)?);
  if micro == i64::MAX || micro == i64::MIN {
    return Err(ProtoError::Unsupported("timestamp", "infinity"));
  }
  let unix = micro
    .checked_add(PG_EPOCH_UNIX_MICRO)
    .ok_or(ProtoError::BadValue("timestamp"))?;
  Timestamp::from_microsecond(unix)
    .map(Datum::Timestamp)
    .map_err(|_| ProtoError::BadValue("timestamp"))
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
