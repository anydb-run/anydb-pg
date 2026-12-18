//! PostgreSQL `numeric` text and binary codecs.

use super::*;

const NUMERIC_POS: u16 = 0x0000;
/// PostgreSQL `numeric` negative sign.
const NUMERIC_NEG: u16 = 0x4000;
/// PostgreSQL `numeric` NaN marker.
const NUMERIC_NAN: u16 = 0xC0_00;
/// PostgreSQL `numeric` positive infinity marker.
const NUMERIC_PINF: u16 = 0xD0_00;
/// PostgreSQL `numeric` negative infinity marker.
const NUMERIC_NINF: u16 = 0xF0_00;
/// PostgreSQL's base for `numeric` digits.
const NUMERIC_BASE: u16 = 10_000;
/// Largest `numeric` display scale PostgreSQL accepts.
const NUMERIC_MAX_SCALE: usize = 16_383;
/// Upper bound on decimal digits expanded while coding one `numeric`.
const NUMERIC_MAX_DIGIT: usize = 131_072;

struct NumericSplit {
  negative: bool,
  integer: String,
  fraction: String,
}

fn finite_numeric_split(value: &SqlDecimal) -> Result<NumericSplit> {
  let (unscaled, exp) = value.unscaled().ok_or(ProtoError::BadValue("numeric"))?;
  let text = unscaled.to_string();
  let (negative, digit_raw) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.as_str()),
  };
  if digit_raw.len() > NUMERIC_MAX_DIGIT {
    return Err(ProtoError::LengthLimit {
      what: "numeric digits",
      len: digit_raw.len(),
    });
  }
  let all_zero = digit_raw.bytes().all(|byte| byte == b'0');
  if all_zero {
    let scale = if exp > 0 {
      usize::try_from(exp).map_err(|_| ProtoError::BadValue("numeric scale"))?
    } else {
      0
    };
    if scale > NUMERIC_MAX_SCALE {
      return Err(ProtoError::LengthLimit {
        what: "numeric scale",
        len: scale,
      });
    }
    return Ok(NumericSplit {
      negative: false,
      integer: String::from("0"),
      fraction: "0".repeat(scale),
    });
  }
  if exp <= 0 {
    let zero_len =
      usize::try_from(exp.unsigned_abs()).map_err(|_| ProtoError::BadValue("numeric scale"))?;
    if zero_len > NUMERIC_MAX_DIGIT {
      return Err(ProtoError::LengthLimit {
        what: "numeric digits",
        len: zero_len,
      });
    }
    let mut integer = String::with_capacity(digit_raw.len() + zero_len);
    integer.push_str(digit_raw);
    integer.extend(repeat_n('0', zero_len));
    return Ok(NumericSplit {
      negative,
      integer,
      fraction: String::new(),
    });
  }
  let scale = usize::try_from(exp).map_err(|_| ProtoError::BadValue("numeric scale"))?;
  if scale > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: scale,
    });
  }
  if digit_raw.len() > scale {
    let split = digit_raw.len() - scale;
    Ok(NumericSplit {
      negative,
      integer: digit_raw[..split].to_owned(),
      fraction: digit_raw[split..].to_owned(),
    })
  } else {
    let pad = scale - digit_raw.len();
    let mut fraction = String::with_capacity(scale);
    fraction.extend(repeat_n('0', pad));
    fraction.push_str(digit_raw);
    Ok(NumericSplit {
      negative,
      integer: String::from("0"),
      fraction,
    })
  }
}

pub(crate) fn write_numeric_text(out: &mut Vec<u8>, value: &SqlDecimal) -> Result<()> {
  if value.is_finite() || value.is_nan() || value.is_infinite() {
    value.write_text_bytes(out);
  }
  Ok(())
}

/// Fast zero-allocation PostgreSQL `numeric` wire binary encoder for `Small`.
fn write_small_numeric_binary(out: &mut Vec<u8>, coef: i128, scale: i16) -> Result<()> {
  const POW10_U128: [u128; 4] = [1, 10, 100, 1000];
  if !(0..=MAX_SMALL_SCALE).contains(&scale) {
    return Err(ProtoError::BadValue("numeric scale"));
  }
  let scale_u = usize::try_from(scale).map_err(|_| ProtoError::BadValue("numeric scale"))?;
  if coef == 0 {
    out.extend_from_slice(&0_i16.to_be_bytes());
    out.extend_from_slice(&0_i16.to_be_bytes());
    out.extend_from_slice(&NUMERIC_POS.to_be_bytes());
    out.extend_from_slice(&(scale_u as u16).to_be_bytes());
    return Ok(());
  }
  let mut cur = coef.unsigned_abs();
  let mut rev_group_li = [0_u16; 24];
  let mut group_cnt = 0_usize;

  let rem = scale_u % 4;
  let full_frac = scale_u / 4;
  if rem != 0 {
    let div = POW10_U128[rem];
    let tail = (cur % div) as u16;
    cur /= div;
    rev_group_li[group_cnt] = tail * (POW10_U128[4 - rem] as u16);
    group_cnt += 1;
  }
  for _ in 0..full_frac {
    rev_group_li[group_cnt] = (cur % 10_000) as u16;
    cur /= 10_000;
    group_cnt += 1;
  }
  let mut int_group_cnt = 0_usize;
  while cur > 0 {
    rev_group_li[group_cnt] = (cur % 10_000) as u16;
    cur /= 10_000;
    group_cnt += 1;
    int_group_cnt += 1;
  }

  let mut start = 0_usize;
  let mut weight = int_group_cnt as i16 - 1;
  while start < group_cnt && rev_group_li[group_cnt - 1 - start] == 0 {
    start += 1;
    weight -= 1;
  }
  let mut end = group_cnt;
  while end > start && rev_group_li[group_cnt - end] == 0 {
    end -= 1;
  }
  let digit_len = (end - start) as i16;
  let sign = if coef < 0 { NUMERIC_NEG } else { NUMERIC_POS };
  out.extend_from_slice(&digit_len.to_be_bytes());
  out.extend_from_slice(&weight.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&(scale_u as u16).to_be_bytes());
  for idx in start..end {
    out.extend_from_slice(&rev_group_li[group_cnt - 1 - idx].to_be_bytes());
  }
  Ok(())
}

pub(crate) fn write_numeric_binary(out: &mut Vec<u8>, value: &SqlDecimal) -> Result<()> {
  match value {
    SqlDecimal::NaN => return write_numeric_special(out, NUMERIC_NAN),
    SqlDecimal::Infinity => return write_numeric_special(out, NUMERIC_PINF),
    SqlDecimal::NegInfinity => return write_numeric_special(out, NUMERIC_NINF),
    SqlDecimal::Small(small) if (0..=MAX_SMALL_SCALE).contains(&small.scale()) => {
      return write_small_numeric_binary(out, small.coef(), small.scale());
    }
    SqlDecimal::Small(_) | SqlDecimal::Big(_) => {}
  }
  let split = finite_numeric_split(value)?;
  let mut int_group_li = group_integer(&split.integer);
  let mut weight = int_group_li.len() as i32 - 1;
  int_group_li.extend(group_fraction(&split.fraction));
  let mut start = 0;
  while start < int_group_li.len() && int_group_li[start] == 0 {
    start += 1;
    weight -= 1;
  }
  let mut end = int_group_li.len();
  while end > start && int_group_li[end - 1] == 0 {
    end -= 1;
  }
  let digit_li = &int_group_li[start..end];
  let (digit_len, weight, sign) = if digit_li.is_empty() {
    (0, 0, NUMERIC_POS)
  } else {
    let sign = if split.negative {
      NUMERIC_NEG
    } else {
      NUMERIC_POS
    };
    (digit_li.len(), weight, sign)
  };
  let scale = split.fraction.len();
  if scale > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: scale,
    });
  }
  let digit_len = i16::try_from(digit_len)
    .map_err(|_| ProtoError::BadNumber("numeric digits", digit_len as i64))?;
  let weight = i16::try_from(weight)
    .map_err(|_| ProtoError::BadNumber("numeric weight", i64::from(weight)))?;
  out.extend_from_slice(&digit_len.to_be_bytes());
  out.extend_from_slice(&weight.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&(scale as u16).to_be_bytes());
  for &digit in digit_li {
    out.extend_from_slice(&digit.to_be_bytes());
  }
  Ok(())
}

fn write_numeric_special(out: &mut Vec<u8>, sign: u16) -> Result<()> {
  out.extend_from_slice(&0_i16.to_be_bytes());
  out.extend_from_slice(&0_i16.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&0_u16.to_be_bytes());
  Ok(())
}

fn group_integer(digit_raw: &str) -> SmallVec<[u16; 32]> {
  let raw = digit_raw.as_bytes();
  let mut group_li = SmallVec::new();
  let mut end = raw.len();
  while end > 0 {
    let start = end.saturating_sub(4);
    let mut group = 0_u16;
    for &byte in &raw[start..end] {
      group = group * 10 + u16::from(byte - b'0');
    }
    group_li.push(group);
    end = start;
  }
  group_li.reverse();
  group_li
}

fn group_fraction(digit_raw: &str) -> SmallVec<[u16; 32]> {
  let raw = digit_raw.as_bytes();
  let mut group_li = SmallVec::new();
  for chunk in raw.chunks(4) {
    let mut group = 0_u16;
    for &byte in chunk {
      group = group * 10 + u16::from(byte - b'0');
    }
    for _ in chunk.len()..4 {
      group *= 10;
    }
    group_li.push(group);
  }
  group_li
}

pub(crate) fn read_numeric_binary(raw: &[u8]) -> Result<SqlDecimal> {
  let mut r = Reader::new(raw);
  let digit_len = r.i16()?;
  if digit_len < 0 {
    return Err(ProtoError::BadNumber(
      "numeric digits",
      i64::from(digit_len),
    ));
  }
  let weight = r.i16()?;
  let sign = r.u16()?;
  let dscale = r.u16()?;
  match sign {
    NUMERIC_NAN => {
      r.finish()?;
      return Ok(SqlDecimal::NaN);
    }
    NUMERIC_PINF => {
      r.finish()?;
      return Ok(SqlDecimal::Infinity);
    }
    NUMERIC_NINF => {
      r.finish()?;
      return Ok(SqlDecimal::NegInfinity);
    }
    NUMERIC_POS | NUMERIC_NEG => {}
    _ => return Err(ProtoError::BadValue("numeric sign")),
  }
  let count = digit_len as usize;
  let mut digit_li = Vec::with_capacity(count.min(r.remaining() / 2));
  for _ in 0..count {
    let digit = r.u16()?;
    if digit >= NUMERIC_BASE {
      return Err(ProtoError::BadValue("numeric digit"));
    }
    digit_li.push(digit);
  }
  r.finish()?;
  if dscale as usize > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: dscale as usize,
    });
  }
  if i16::try_from(dscale).is_ok_and(|s| s <= MAX_SMALL_SCALE)
    && let Some(small) = try_read_small_numeric(&digit_li, weight, sign == NUMERIC_NEG, dscale)?
  {
    return Ok(small);
  }
  let mut text = String::with_capacity(16 + count * 4);
  if sign == NUMERIC_NEG {
    text.push('-');
  }
  if digit_li.is_empty() {
    text.push('0');
  } else if weight >= 0 {
    for index in 0..=weight {
      let group = digit_li.get(index as usize).copied().unwrap_or(0);
      if index == 0 {
        push_group_unpadded(&mut text, group);
      } else {
        push_group(&mut text, group);
      }
    }
  } else {
    text.push('0');
  }
  let frac_start = i32::from(weight) + 1;
  let mut fraction = String::new();
  if frac_start < 0 {
    // `weight` below -1 means the first stored digit starts after some empty
    // fraction groups, each worth four decimal digits.
    fraction.extend(repeat_n('0', frac_start.unsigned_abs() as usize * 4));
    for &group in &digit_li {
      push_group(&mut fraction, group);
    }
  } else {
    let start = (frac_start as usize).min(count);
    for &group in &digit_li[start..] {
      push_group(&mut fraction, group);
    }
  }
  let scale = dscale as usize;
  if fraction.len() > scale {
    // Truncating non-zero digits would silently lose precision.
    if fraction.as_bytes()[scale..]
      .iter()
      .any(|&byte| byte != b'0')
    {
      return Err(ProtoError::BadValue("numeric"));
    }
    fraction.truncate(scale);
  } else {
    fraction.extend(repeat_n('0', scale - fraction.len()));
  }
  if !fraction.is_empty() {
    text.push('.');
    text.push_str(&fraction);
  }
  text
    .parse::<SqlDecimal>()
    .map_err(|_| ProtoError::BadValue("numeric"))
}

fn push_group(text: &mut String, group: u16) {
  push_padded4(text, group);
}

fn push_group_unpadded(text: &mut String, mut value: u16) {
  let mut buf = [0_u8; 4];
  let mut pos = buf.len();
  loop {
    pos -= 1;
    buf[pos] = b'0' + (value % 10) as u8;
    value /= 10;
    if value == 0 {
      break;
    }
  }
  // SAFETY: `buf` only contains ASCII digits.
  text.push_str(unsafe { str::from_utf8_unchecked(&buf[pos..]) });
}

fn push_padded4(text: &mut String, mut value: u16) {
  let mut buf = [b'0'; 4];
  for slot in buf.iter_mut().rev() {
    *slot = b'0' + (value % 10) as u8;
    value /= 10;
  }
  // SAFETY: `buf` only contains ASCII digits.
  text.push_str(unsafe { str::from_utf8_unchecked(&buf) });
}

fn try_read_small_numeric(
  digit_li: &[u16],
  weight: i16,
  negative: bool,
  dscale: u16,
) -> Result<Option<SqlDecimal>> {
  const POW10_U128: [u128; 39] = build_pow10_u128();
  let scale = i32::from(dscale);
  let mut acc: u128 = 0;

  for (idx, &group) in digit_li.iter().enumerate() {
    let pos = i32::from(weight) - i32::try_from(idx).unwrap_or(i32::MAX);
    if pos < 0 {
      let frac_group = -pos;
      if frac_group * 4 > scale {
        if (frac_group - 1) * 4 >= scale {
          if group != 0 {
            return Err(ProtoError::BadValue("numeric"));
          }
          continue;
        }
        let keep = (scale - (frac_group - 1) * 4) as usize;
        let div = POW10_U128[4 - keep] as u16;
        if group % div != 0 {
          return Err(ProtoError::BadValue("numeric"));
        }
        let Some(next) = acc.checked_add(u128::from(group / div)) else {
          return Ok(None);
        };
        acc = next;
        continue;
      }
    }
    let exp10 = pos * 4 + scale;
    let Ok(exp_u) = usize::try_from(exp10) else {
      return Ok(None);
    };
    if exp_u >= POW10_U128.len() {
      return Ok(None);
    }
    let Some(term) = u128::from(group).checked_mul(POW10_U128[exp_u]) else {
      return Ok(None);
    };
    let Some(next) = acc.checked_add(term) else {
      return Ok(None);
    };
    acc = next;
  }

  let Ok(signed) = i128::try_from(acc) else {
    return Ok(None);
  };
  let coef = if negative {
    let Some(neg) = signed.checked_neg() else {
      return Ok(None);
    };
    neg
  } else {
    signed
  };
  Ok(Some(SqlDecimal::small(coef, dscale as i16)))
}

const fn build_pow10_u128() -> [u128; 39] {
  let mut table = [1_u128; 39];
  let mut idx = 1;
  while idx < 39 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}
