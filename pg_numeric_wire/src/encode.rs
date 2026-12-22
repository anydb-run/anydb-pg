use super::{BASE, Error, HEADER, MAX_SCALE, NEG, POWER};

fn sign(negative: bool) -> u16 {
  if negative { NEG } else { 0 }
}

pub(super) fn header(out: &mut Vec<u8>, count: u16, weight: i16, sign: u16, scale: u16) {
  out.reserve(HEADER + count as usize * 2);
  out.extend_from_slice(&count.to_be_bytes());
  out.extend_from_slice(&weight.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&scale.to_be_bytes());
}

pub(super) fn small(out: &mut Vec<u8>, coef: i128, scale: i16) -> Result<(), Error> {
  if !(0..=MAX_SCALE).contains(&i64::from(scale)) {
    return Err(Error::Scale(i64::from(scale)));
  }
  if coef == 0 {
    header(out, 0, 0, 0, scale as u16);
    return Ok(());
  }
  let mut value = coef.unsigned_abs();
  // At most 39 significant digits and three padding zeros.
  let mut group = [0_u16; 11];
  let mut len = 0;
  let rem = scale as usize % 4;
  if rem != 0 {
    let div = u128::from(POWER[rem]);
    group[0] = (value % div) as u16 * POWER[4 - rem];
    value /= div;
    len = 1;
  }
  while value != 0 {
    group[len] = (value % u128::from(BASE)) as u16;
    value /= u128::from(BASE);
    len += 1;
  }
  let weight = len as i16 - 1 - (scale + 3) / 4;
  let mut start = 0;
  while group[start] == 0 {
    start += 1;
  }
  header(
    out,
    (len - start) as u16,
    weight,
    sign(coef < 0),
    scale as u16,
  );
  for digit in group[start..len].iter().rev() {
    out.extend_from_slice(&digit.to_be_bytes());
  }
  Ok(())
}

pub(super) fn decimal(out: &mut Vec<u8>, coef: &str, scale: i64) -> Result<(), Error> {
  if scale > MAX_SCALE {
    return Err(Error::Scale(scale));
  }
  let raw = coef.strip_prefix(['-', '+']).unwrap_or(coef);
  if raw.is_empty() || !raw.as_bytes().iter().all(u8::is_ascii_digit) {
    return Err(Error::Digit);
  }
  let display = scale.max(0) as u16;
  let raw = raw.trim_start_matches('0');
  if raw.is_empty() {
    header(out, 0, 0, 0, display);
    return Ok(());
  }
  let high = (raw.len() as i64 - 1)
    .checked_sub(scale)
    .ok_or(Error::Weight)?;
  let weight = i16::try_from(high.div_euclid(4)).map_err(|_| Error::Weight)?;
  let first = high.rem_euclid(4) as usize + 1;
  let mut digit = raw.trim_end_matches('0').as_bytes();
  let count = 1 + digit.len().saturating_sub(first).div_ceil(4);
  let count = u16::try_from(count).map_err(|_| Error::Count(count as i64))?;
  header(out, count, weight, sign(coef.starts_with('-')), display);
  let mut width = first;
  while !digit.is_empty() {
    let (chunk, tail) = digit.split_at(width.min(digit.len()));
    let value = chunk
      .iter()
      .fold(0_u16, |n, b| n * 10 + u16::from(b - b'0'));
    out.extend_from_slice(&(value * POWER[width - chunk.len()]).to_be_bytes());
    digit = tail;
    width = 4;
  }
  Ok(())
}
