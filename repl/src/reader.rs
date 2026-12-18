//! Shared bounds-checked big-endian reader for persisted rows and wire frames.
//!
//! Slot rows, snapshot rows and frontend `DataRow` bodies all use the same
//! length-prefixed big-endian layout. Keeping one reader avoids three subtly
//! different copies; each caller maps a `None` to its own error type.

use core::str;

/// Bounds-checked big-endian cursor.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Creates a cursor at the start of `raw`.
  #[inline]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Number of bytes left.
  #[inline]
  pub const fn remaining(&self) -> usize {
    self.raw.len() - self.pos
  }

  /// Reads exactly `len` bytes.
  pub fn take(&mut self, len: usize) -> Option<&'a [u8]> {
    let end = self.pos.checked_add(len)?;
    let chunk = self.raw.get(self.pos..end)?;
    self.pos = end;
    Some(chunk)
  }

  /// Reads one byte.
  #[inline]
  pub fn u8(&mut self) -> Option<u8> {
    Some(self.take(1)?[0])
  }

  /// Reads one big-endian `u16`.
  pub fn u16(&mut self) -> Option<u16> {
    Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
  }

  /// Reads one big-endian `u64`.
  pub fn u64(&mut self) -> Option<u64> {
    Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
  }

  /// Reads one big-endian `i16`.
  pub fn i16(&mut self) -> Option<i16> {
    Some(i16::from_be_bytes(self.take(2)?.try_into().ok()?))
  }

  /// Reads one big-endian `i32`.
  pub fn i32(&mut self) -> Option<i32> {
    Some(i32::from_be_bytes(self.take(4)?.try_into().ok()?))
  }

  /// Reads a `u16`-length-prefixed UTF-8 string.
  pub fn u16_string(&mut self) -> Option<String> {
    let len = usize::from(self.u16()?);
    str::from_utf8(self.take(len)?).ok().map(str::to_owned)
  }

  /// Whether every byte was consumed.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.pos == self.raw.len()
  }
}
