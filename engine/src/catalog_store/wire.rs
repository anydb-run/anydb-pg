//! Low-level bounded binary reader and writer primitives for catalog objects.
//!
//! The byte layout is owned by `anydb_base::wire`; this module only adapts the
//! catalog spellings (`Reader::finish`, bounded-length checks and local string
//! helpers) over [`anydb_base::WireReader`] and [`anydb_base::WireWriter`].

use core::{mem, str};

use anydb_base::{WireReader, WireWriter};
use anydb_runtime::{Error, Result};
use hipstr::LocalHipStr;

/// Payload format version across all object tables.
pub const PAYLOAD_VER: u8 = 1;

pub(crate) fn corrupt(reason: &'static str) -> Error {
  Error::Config(Box::new(String::from(reason)))
}

pub fn expect_ver(r: &mut Reader<'_>) -> Result<()> {
  if r.u8()? != PAYLOAD_VER {
    return Err(corrupt("unsupported catalog object payload version"));
  }
  Ok(())
}

fn with_writer<T>(w: &mut Vec<u8>, write: impl FnOnce(&mut WireWriter) -> T) -> T {
  let mut writer = WireWriter {
    buf: mem::take(w),
  };
  let out = write(&mut writer);
  *w = writer.buf;
  out
}

pub fn put_bool(w: &mut Vec<u8>, val: bool) {
  with_writer(w, |w| w.bool(val));
}

pub fn put_u32(w: &mut Vec<u8>, val: u32) {
  with_writer(w, |w| w.u32(val));
}

pub fn put_u64(w: &mut Vec<u8>, val: u64) {
  with_writer(w, |w| w.u64(val));
}

pub(crate) fn put_i64(w: &mut Vec<u8>, val: i64) {
  with_writer(w, |w| w.i64(val));
}

pub fn put_len(w: &mut Vec<u8>, len: usize) {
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

pub fn put_str(w: &mut Vec<u8>, s: &str) {
  put_raw_buf(w, s.as_bytes());
}

pub fn put_opt_str(w: &mut Vec<u8>, s: Option<&str>) {
  with_writer(w, |w| {
    let _ = w.opt_text(s);
  });
}

pub(crate) fn put_opt_u32(w: &mut Vec<u8>, v: Option<u32>) {
  with_writer(w, |w| {
    let _ = w.opt_u32(v);
  });
}

pub(crate) fn put_opt_u64(w: &mut Vec<u8>, v: Option<u64>) {
  with_writer(w, |w| {
    let _ = w.opt_u64(v);
  });
}

pub(crate) fn put_raw_buf(w: &mut Vec<u8>, raw: &[u8]) {
  with_writer(w, |w| {
    if w.raw(raw).is_err() {
      w.buf.clear();
      w.u32(u32::MAX);
    }
  });
}

/// Bounds-checked reader with the catalog payload error spellings.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a>(WireReader<'a>);

impl<'a> Reader<'a> {
  pub const fn new(buf: &'a [u8]) -> Self {
    Self(WireReader::new(buf))
  }

  pub(crate) fn remaining(&self) -> usize {
    self.0.remaining()
  }

  pub fn finish(&self) -> Result<()> {
    if self.0.is_empty() {
      Ok(())
    } else {
      Err(corrupt("trailing bytes in catalog object payload"))
    }
  }

  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    self
      .0
      .take(len)
      .map_err(|_| corrupt("truncated catalog object payload"))
  }

  pub(crate) fn take_fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
    self
      .take(N)?
      .try_into()
      .map_err(|_| corrupt("catalog object slice mismatch"))
  }

  pub(crate) fn u8(&mut self) -> Result<u8> {
    self
      .0
      .u8()
      .map_err(|_| corrupt("truncated catalog object payload"))
  }

  pub fn bool(&mut self) -> Result<bool> {
    self.0.bool().map_err(|_| corrupt("invalid bool tag"))
  }

  pub fn u32(&mut self) -> Result<u32> {
    self
      .0
      .u32()
      .map_err(|_| corrupt("truncated catalog object payload"))
  }

  pub fn bounded_len(&mut self, min_wire: usize) -> Result<usize> {
    let cnt = self.u32()? as usize;
    if cnt > self.0.remaining() / min_wire.max(1) {
      return Err(corrupt("catalog object length exceeds remaining bytes"));
    }
    Ok(cnt)
  }

  pub fn u64(&mut self) -> Result<u64> {
    self
      .0
      .u64()
      .map_err(|_| corrupt("truncated catalog object payload"))
  }

  pub(crate) fn i64(&mut self) -> Result<i64> {
    self
      .0
      .i64()
      .map_err(|_| corrupt("truncated catalog object payload"))
  }

  pub(crate) fn raw_buf(&mut self) -> Result<&'a [u8]> {
    let len = self.bounded_len(1)?;
    self.take(len)
  }

  pub fn string(&mut self) -> Result<String> {
    let raw = self.raw_buf()?;
    str::from_utf8(raw)
      .map(str::to_owned)
      .map_err(|_| corrupt("invalid utf-8 in catalog object payload"))
  }

  pub(crate) fn hip(&mut self) -> Result<LocalHipStr<'static>> {
    let s = self.string()?;
    Ok(LocalHipStr::from(s))
  }

  pub fn opt_hip(&mut self) -> Result<Option<LocalHipStr<'static>>> {
    match self.0.opt_raw().map_err(|_| corrupt("invalid opt string tag"))? {
      None => Ok(None),
      Some(raw) => str::from_utf8(raw)
        .map(|s| Some(LocalHipStr::from(s.to_owned())))
        .map_err(|_| corrupt("invalid utf-8 in catalog object payload")),
    }
  }

  pub(crate) fn opt_u32(&mut self) -> Result<Option<u32>> {
    self
      .0
      .opt_u32()
      .map_err(|_| corrupt("invalid opt u32 tag"))
  }

  pub(crate) fn opt_u64(&mut self) -> Result<Option<u64>> {
    self
      .0
      .opt_u64()
      .map_err(|_| corrupt("invalid opt u64 tag"))
  }
}
