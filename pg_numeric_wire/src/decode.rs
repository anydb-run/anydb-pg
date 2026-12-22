use super::{BASE, Error, HEADER, MAX_SCALE, NEG, Numeric, POWER, Special};

pub(super) fn read(raw: &[u8]) -> Result<Numeric, Error> {
  let Some((head, body)) = raw.split_first_chunk::<HEADER>() else {
    return Err(Error::Length {
      need: HEADER,
      got: raw.len(),
    });
  };
  // PostgreSQL numeric_recv reads an unsigned count but a signed weight.
  let count = u16::from_be_bytes([head[0], head[1]]);
  let weight = i32::from(i16::from_be_bytes([head[2], head[3]]));
  let sign = u16::from_be_bytes([head[4], head[5]]);
  let scale = u16::from_be_bytes([head[6], head[7]]);
  let need = HEADER + count as usize * 2;
  if raw.len() != need {
    return Err(Error::Length {
      need,
      got: raw.len(),
    });
  }
  if i64::from(scale) > MAX_SCALE {
    return Err(Error::Scale(scale.into()));
  }
  if !matches!(sign, 0 | NEG) {
    if count != 0 {
      return Err(Error::Sign);
    }
    return Ok(Numeric::Special(match sign {
      0xc000 => Special::NaN,
      0xd000 => Special::Infinity,
      0xf000 => Special::NegInfinity,
      _ => return Err(Error::Sign),
    }));
  }
  let (mut group, _) = body.as_chunks::<2>();
  while let Some(([0, 0], tail)) = group.split_last() {
    group = tail;
  }
  let Some((last, prefix)) = group.split_last() else {
    return Ok(Numeric::Small(0, scale as i16));
  };
  // Only the final nonzero group may need decimal places removed.
  let power = 4 * (weight - prefix.len() as i32) + i32::from(scale);
  if power < -3 {
    return Err(Error::Precision);
  }
  let last = u16::from_be_bytes(*last);
  if last >= BASE {
    return Err(Error::Digit);
  }
  let div = POWER[(-power).max(0) as usize];
  if div != 1 && !last.is_multiple_of(div) {
    return Err(Error::Precision);
  }
  let mut acc = Some(0_u128);
  for &pair in prefix {
    let digit = u16::from_be_bytes(pair);
    if digit >= BASE {
      return Err(Error::Digit);
    }
    acc = acc.and_then(|v| v.checked_mul(BASE.into())?.checked_add(digit.into()));
  }
  let mag = acc.and_then(|v| {
    let coef = v
      .checked_mul((BASE / div).into())?
      .checked_add((last / div).into())?;
    if power > 0 {
      coef.checked_mul(10_u128.checked_pow(power as u32)?)
    } else {
      Some(coef)
    }
  });
  if let Some(mag) = mag {
    if sign == NEG && mag == i128::MIN.unsigned_abs() {
      return Ok(Numeric::Small(i128::MIN, scale as i16));
    }
    if let Ok(coef) = i128::try_from(mag) {
      return Ok(Numeric::Small(
        if sign == NEG { -coef } else { coef },
        scale as i16,
      ));
    }
  }
  Ok(Numeric::Decimal(text(group, weight, scale, sign == NEG)))
}

fn text(group: &[[u8; 2]], weight: i32, scale: u16, negative: bool) -> String {
  let mut buf = String::with_capacity((weight.max(0) as usize + 1) * 4 + scale as usize + 2);
  if negative {
    buf.push('-');
  }
  let mut started = false;
  let end = -(i32::from(scale) + 3) / 4;
  for pos in (end..=weight.max(0)).rev() {
    if pos == -1 {
      buf.push('.');
    }
    let digit = group
      .get((weight - pos) as usize)
      .copied()
      .map_or(0, u16::from_be_bytes);
    for (i, div) in POWER.iter().rev().enumerate() {
      if pos < 0 && (-pos - 1) * 4 + i as i32 >= i32::from(scale) {
        break;
      }
      let byte = (digit / div % 10) as u8;
      started |= byte != 0 || (pos == 0 && i == 3);
      if started {
        buf.push(char::from(b'0' + byte));
      }
    }
  }
  buf
}
