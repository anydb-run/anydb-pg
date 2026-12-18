//! Low-level bounded binary reader and writer primitives for catalog objects.

use core::str::from_utf8;

use anydb_runtime::{Error, Result};
use hipstr::LocalHipStr;

/// Payload format version across all object tables.
pub(crate) const PAYLOAD_VER: u8 = 1;

pub(crate) fn corrupt(reason: &'static str) -> Error {
  Error::Config(Box::new(String::from(reason)))
}

pub(crate) fn expect_ver(r: &mut Reader<'_>) -> Result<()> {
  if r.u8()? != PAYLOAD_VER {
    return Err(corrupt("unsupported catalog object payload version"));
  }
  Ok(())
}

pub(crate) fn put_bool(w: &mut Vec<u8>, val: bool) {
  w.push(u8::from(val));
}

pub(crate) fn put_u32(w: &mut Vec<u8>, val: u32) {
  w.extend_from_slice(&val.to_be_bytes());
}

pub(crate) fn put_u64(w: &mut Vec<u8>, val: u64) {
  w.extend_from_slice(&val.to_be_bytes());
}

pub(crate) fn put_i64(w: &mut Vec<u8>, val: i64) {
  w.extend_from_slice(&val.to_be_bytes());
}

pub(crate) fn put_len(w: &mut Vec<u8>, len: usize) {
  match u32::try_from(len) {
    Ok(encoded) => put_u32(w, encoded),
    Err(_) => {
      // A payload longer than the wire length prefix cannot be represented.
      // Clear the buffer and emit an impossible length so every reader rejects
      // the object instead of silently truncating it.
      w.clear();
      put_u32(w, u32::MAX);
    }
  }
}

pub(crate) fn put_str(w: &mut Vec<u8>, s: &str) {
  put_raw_buf(w, s.as_bytes());
}

pub(crate) fn put_opt_str(w: &mut Vec<u8>, s: Option<&str>) {
  match s {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_str(w, inner);
    }
  }
}

pub(crate) fn put_opt_u32(w: &mut Vec<u8>, v: Option<u32>) {
  match v {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_u32(w, inner);
    }
  }
}

pub(crate) fn put_opt_u64(w: &mut Vec<u8>, v: Option<u64>) {
  match v {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      put_u64(w, inner);
    }
  }
}

pub(crate) fn put_raw_buf(w: &mut Vec<u8>, raw: &[u8]) {
  put_len(w, raw.len());
  w.extend_from_slice(raw);
}

pub(crate) struct Reader<'a> {
  buf: &'a [u8],
}

impl<'a> Reader<'a> {
  pub(crate) fn new(buf: &'a [u8]) -> Self {
    Self { buf }
  }

  pub(crate) fn remaining(&self) -> usize {
    self.buf.len()
  }

  pub(crate) fn finish(&self) -> Result<()> {
    if self.buf.is_empty() {
      Ok(())
    } else {
      Err(corrupt("trailing bytes in catalog object payload"))
    }
  }

  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let (head, tail) = self
      .buf
      .split_at_checked(len)
      .ok_or_else(|| corrupt("truncated catalog object payload"))?;
    self.buf = tail;
    Ok(head)
  }

  pub(crate) fn take_fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
    let raw = self.take(N)?;
    raw
      .try_into()
      .map_err(|_| corrupt("catalog object slice mismatch"))
  }

  pub(crate) fn u8(&mut self) -> Result<u8> {
    Ok(self.take_fixed::<1>()?[0])
  }

  pub(crate) fn bool(&mut self) -> Result<bool> {
    match self.u8()? {
      0 => Ok(false),
      1 => Ok(true),
      _ => Err(corrupt("invalid bool tag")),
    }
  }

  pub(crate) fn u32(&mut self) -> Result<u32> {
    Ok(u32::from_be_bytes(self.take_fixed::<4>()?))
  }

  pub(crate) fn bounded_len(&mut self, min_wire: usize) -> Result<usize> {
    let cnt = self.u32()? as usize;
    if cnt > self.buf.len() / min_wire.max(1) {
      return Err(corrupt("catalog object length exceeds remaining bytes"));
    }
    Ok(cnt)
  }

  pub(crate) fn u64(&mut self) -> Result<u64> {
    Ok(u64::from_be_bytes(self.take_fixed::<8>()?))
  }

  pub(crate) fn i64(&mut self) -> Result<i64> {
    Ok(i64::from_be_bytes(self.take_fixed::<8>()?))
  }

  pub(crate) fn raw_buf(&mut self) -> Result<&'a [u8]> {
    let len = self.bounded_len(1)?;
    self.take(len)
  }

  pub(crate) fn string(&mut self) -> Result<String> {
    let raw = self.raw_buf()?;
    from_utf8(raw)
      .map(str::to_owned)
      .map_err(|_| corrupt("invalid utf-8 in catalog object payload"))
  }

  pub(crate) fn hip(&mut self) -> Result<LocalHipStr<'static>> {
    let s = self.string()?;
    Ok(LocalHipStr::from(s))
  }

  pub(crate) fn opt_hip(&mut self) -> Result<Option<LocalHipStr<'static>>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.hip()?)),
      _ => Err(corrupt("invalid opt string tag")),
    }
  }

  pub(crate) fn opt_u32(&mut self) -> Result<Option<u32>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.u32()?)),
      _ => Err(corrupt("invalid opt u32 tag")),
    }
  }

  pub(crate) fn opt_u64(&mut self) -> Result<Option<u64>> {
    match self.u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.u64()?)),
      _ => Err(corrupt("invalid opt u64 tag")),
    }
  }
}
