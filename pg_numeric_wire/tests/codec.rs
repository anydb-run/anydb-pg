use pg_numeric_wire::{Numeric, Special, error::Error};

#[test]
fn fixed_and_arbitrary_agree() {
  let mut buf = Vec::new();
  let mut other = Vec::new();
  let mut state = 123_i128;
  for scale in (0..=42).chain([100, 16383]) {
    for _ in 0..100 {
      state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
      for coef in [i128::MIN, i128::MAX, 0, 1, -10, 10000, -990001, state] {
        buf.clear();
        other.clear();
        Numeric::write_i128(&mut buf, coef, scale).unwrap();
        Numeric::write_coefficient(&mut other, &coef.to_string(), scale.into()).unwrap();
        assert_eq!(buf, other, "{coef} scale={scale}");
        assert_eq!(Numeric::decode(&buf), Ok(Numeric::Small(coef, scale)));
      }
    }
  }
}

#[test]
fn golden_and_special() {
  let mut buf = vec![99];
  Numeric::write_i128(&mut buf, -1234500, 4).unwrap();
  assert_eq!(&buf[1..], &[0, 2, 0, 0, 64, 0, 0, 4, 0, 123, 17, 148]);
  for value in [Special::NaN, Special::Infinity, Special::NegInfinity] {
    buf.clear();
    value.write(&mut buf);
    assert_eq!(Numeric::decode(&buf), Ok(Numeric::Special(value)));
    buf[1] = 1;
    buf.extend_from_slice(&[0, 0]);
    assert_eq!(Numeric::decode(&buf), Err(Error::Sign));
  }
}

#[test]
fn exact_decimal_fallback() {
  let raw = "12345678901234567890123456789012345678900100";
  for scale in [-6_i64, 0, 1, 4, 7, 41, 44, 49, 16383] {
    let mut buf = vec![];
    Numeric::write_coefficient(&mut buf, &format!("-000{raw}"), scale).unwrap();
    let expected = if scale <= 0 {
      format!("-{raw}{}", "0".repeat((-scale) as usize))
    } else if scale as usize >= raw.len() {
      format!("-0.{}{raw}", "0".repeat(scale as usize - raw.len()))
    } else {
      let (a, b) = raw.split_at(raw.len() - scale as usize);
      format!("-{a}.{b}")
    };
    assert_eq!(Numeric::decode(&buf), Ok(Numeric::Decimal(expected)));
  }
}

#[test]
fn malformed_and_boundary() {
  let mut buf = vec![7];
  for raw in ["", "+", "١", "1_0", "12.3"] {
    assert_eq!(
      Numeric::write_coefficient(&mut buf, raw, 0),
      Err(Error::Digit)
    );
  }
  assert_eq!(
    Numeric::write_coefficient(&mut buf, "9", i64::MIN),
    Err(Error::Weight)
  );
  assert_eq!(
    Numeric::write_coefficient(&mut buf, "1", -131072),
    Err(Error::Weight)
  );
  assert_eq!(
    Numeric::write_i128(&mut buf, 1, 16384),
    Err(Error::Scale(16384))
  );
  assert_eq!(buf, [7]);
  buf.clear();
  Numeric::write_coefficient(&mut buf, "1", -131071).unwrap();
  assert_eq!(
    Numeric::decode(&buf),
    Ok(Numeric::Decimal(format!("1{}", "0".repeat(131071))))
  );
  for n in 0..buf.len() {
    assert!(Numeric::decode(&buf[..n]).is_err());
  }
  buf.push(0);
  assert!(Numeric::decode(&buf).is_err());
  assert_eq!(
    Numeric::decode(&[0, 1, 255, 255, 0, 0, 0, 2, 4, 210]),
    Err(Error::Precision)
  );
  assert_eq!(
    Numeric::decode(&[0, 1, 0, 0, 0, 0, 0, 0, 39, 16]),
    Err(Error::Digit)
  );
}

#[test]
fn full_width_group_count_is_unsigned() {
  let integer = "9".repeat(131072);
  let fraction = "7".repeat(16383);
  for tail in ["", fraction.as_str()] {
    let mut buf = Vec::new();
    let coef = format!("-{integer}{tail}");
    Numeric::write_coefficient(&mut buf, &coef, tail.len() as i64).unwrap();
    let count = 32768 + tail.len().div_ceil(4);
    assert_eq!(u16::from_be_bytes([buf[0], buf[1]]) as usize, count);
    let expected = if tail.is_empty() {
      coef
    } else {
      format!("-{integer}.{tail}")
    };
    assert_eq!(Numeric::decode(&buf), Ok(Numeric::Decimal(expected)));
  }
}
