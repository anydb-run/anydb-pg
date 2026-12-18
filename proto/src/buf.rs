//! Bounds checked readers, frame length probes and big-endian writers.

use core::str::from_utf8;

use memchr::memchr;
use zerocopy::{FromBytes, Immutable, KnownLayout, Unaligned, byteorder::big_endian::U32};

use crate::{
  error::{ProtoError, Result},
  limit::{MAX_FIELD_COUNT, MAX_PARAM_COUNT},
};

/// Width of a tagged frame length field.
pub(crate) const LEN_WIDTH: usize = 4;
/// Total width of one tagged frame header: tag plus length.
pub(crate) const TAG_HEADER_LEN: usize = 1 + LEN_WIDTH;

/// Fixed leading `Int32` length of an untagged startup packet.
#[repr(C)]
#[derive(FromBytes, Immutable, KnownLayout, Unaligned)]
struct FrameLen {
  len: U32,
}

/// Fixed tagged frame header: one tag byte followed by a big-endian length.
#[repr(C)]
#[derive(FromBytes, Immutable, KnownLayout, Unaligned)]
struct TaggedHead {
  tag: u8,
  len: U32,
}

/// Splits one tagged frame into its tag and body.
///
/// # Errors
///
/// Returns [`ProtoError::Eof`] when the fixed header is incomplete.
pub(crate) fn split_tagged(frame: &[u8]) -> Result<(u8, &[u8])> {
  let (head, body) = TaggedHead::ref_from_prefix(frame).map_err(|_| ProtoError::Eof {
    need: TAG_HEADER_LEN,
    got: frame.len(),
  })?;
  Ok((head.tag, body))
}

/// Cursor over a borrowed message body.
///
/// Every accessor checks the requested width first, so malformed input cannot
/// read out of bounds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  #[inline]
  pub(crate) const fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  #[inline]
  pub(crate) fn remaining(&self) -> usize {
    self.buf.len() - self.pos
  }

  #[inline]
  fn eof(need: usize, got: usize) -> ProtoError {
    ProtoError::Eof { need, got }
  }

  #[inline]
  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(head) = rest.get(..len) else {
      return Err(Self::eof(len, rest.len()));
    };
    self.pos += len;
    Ok(head)
  }

  #[inline]
  pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let mut out = [0u8; N];
    out.copy_from_slice(self.take(N)?);
    Ok(out)
  }

  #[inline]
  pub(crate) fn u8(&mut self) -> Result<u8> {
    let rest = &self.buf[self.pos..];
    let Some(&first) = rest.first() else {
      return Err(Self::eof(1, 0));
    };
    self.pos += 1;
    Ok(first)
  }

  #[inline]
  pub(crate) fn i16(&mut self) -> Result<i16> {
    Ok(i16::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u16(&mut self) -> Result<u16> {
    Ok(u16::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn i32(&mut self) -> Result<i32> {
    Ok(i32::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u32(&mut self) -> Result<u32> {
    Ok(u32::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn i64(&mut self) -> Result<i64> {
    Ok(i64::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u64(&mut self) -> Result<u64> {
    Ok(u64::from_be_bytes(self.array()?))
  }

  /// Reads a NUL terminated byte string without its terminator.
  pub(crate) fn cstr_raw(&mut self) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(offset) = memchr(0, rest) else {
      return Err(ProtoError::MissingNul);
    };
    let raw = &rest[..offset];
    self.pos += offset + 1;
    Ok(raw)
  }

  /// Reads a NUL terminated UTF-8 string without its terminator.
  pub(crate) fn cstr(&mut self) -> Result<&'a str> {
    Ok(from_utf8(self.cstr_raw()?)?)
  }

  /// Rejects any byte left after the last field.
  pub(crate) fn finish(&self) -> Result<()> {
    match self.remaining() {
      0 => Ok(()),
      len => Err(ProtoError::Trailing(len)),
    }
  }
}

/// Total length one tagged frame at the front of `raw` will occupy.
///
/// Returns `Ok(None)` when the tag or the four length bytes are missing, and
/// `Ok(Some(total))` even when the body has not fully arrived, so callers can
/// report the exact number of bytes still required.
pub(crate) fn tagged_need(raw: &[u8], max: usize) -> Result<Option<usize>> {
  let Ok((head, _)) = TaggedHead::ref_from_prefix(raw) else {
    return Ok(None);
  };
  let len = head.len.get();
  if len < LEN_WIDTH as u32 {
    return Err(ProtoError::BadLength(len));
  }
  let Ok(len) = usize::try_from(len) else {
    return Err(ProtoError::TooLarge);
  };
  let Some(total) = len.checked_add(1) else {
    return Err(ProtoError::TooLarge);
  };
  if total > max {
    return Err(ProtoError::LengthLimit {
      what: "frame",
      len: total,
    });
  }
  Ok(Some(total))
}

/// Length of one complete tagged frame at the front of `raw`.
///
/// Returns `Ok(None)` until every byte of the frame has arrived.
pub(crate) fn tagged_len(raw: &[u8], max: usize) -> Result<Option<usize>> {
  Ok(tagged_need(raw, max)?.filter(|&total| raw.len() >= total))
}

/// Total length one untagged startup packet at the front of `raw` will occupy.
///
/// Returns `Ok(Some(len))` even when the body has not fully arrived.
pub(crate) fn startup_need(raw: &[u8], max: usize) -> Result<Option<usize>> {
  let Ok((head, _)) = FrameLen::ref_from_prefix(raw) else {
    return Ok(None);
  };
  let len = head.len.get();
  if len < 8 {
    return Err(ProtoError::BadLength(len));
  }
  let Ok(len) = usize::try_from(len) else {
    return Err(ProtoError::TooLarge);
  };
  if len > max {
    return Err(ProtoError::LengthLimit {
      what: "startup packet",
      len,
    });
  }
  Ok(Some(len))
}

/// Length of one complete untagged startup packet at the front of `raw`.
///
/// Startup packets have no tag: the leading `Int32` length covers itself.
pub(crate) fn startup_len(raw: &[u8], max: usize) -> Result<Option<usize>> {
  Ok(startup_need(raw, max)?.filter(|&len| raw.len() >= len))
}

/// Checks a signed wire count against a hard limit.
pub(crate) fn check_count(count: i16, what: &'static str, max: usize) -> Result<usize> {
  if count < 0 {
    return Err(ProtoError::BadNumber(what, i64::from(count)));
  }
  let count = count as usize;
  if count > max {
    return Err(ProtoError::LengthLimit { what, len: count });
  }
  Ok(count)
}

/// Checks an unsigned 16-bit count of protocol parameters or formats.
///
/// PostgreSQL reads these counts with `pq_getmsgint(msg, 2)`, which is an
/// unsigned 16-bit value in `0..=65_535`.
#[inline]
pub(crate) fn check_param_count(count: u16, what: &'static str) -> Result<usize> {
  let count = usize::from(count);
  if count > MAX_PARAM_COUNT {
    return Err(ProtoError::LengthLimit { what, len: count });
  }
  Ok(count)
}

/// Checks the count of result or copy columns.
#[inline]
pub(crate) fn check_field_count(count: i16, what: &'static str) -> Result<usize> {
  check_count(count, what, MAX_FIELD_COUNT)
}

/// Decodes an `Int32` length where `-1` means SQL NULL.
pub(crate) fn nullable_len(len: i32, what: &'static str) -> Result<Option<usize>> {
  match len {
    -1 => Ok(None),
    len if len < -1 => Err(ProtoError::BadNumber(what, i64::from(len))),
    len => Ok(Some(len as usize)),
  }
}

/// Writable byte sink behind one protocol message.
///
/// `Vec<u8>` is the default backing store. The PostgreSQL network layer
/// implements it for a pooled write block, so an outbound message is encoded
/// straight into the block and its length field is patched in place instead of
/// being copied out of a scratch vector.
pub trait WireBuf {
  /// Visible initialized byte count.
  fn len(&self) -> usize;

  /// Whether no byte is visible.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Appends one byte.
  fn push(&mut self, value: u8);

  /// Appends every byte of `src`.
  fn extend_from_slice(&mut self, src: &[u8]);

  /// Hides every byte after `len`.
  fn truncate(&mut self, len: usize);

  /// Overwrites the big-endian `u32` at `pos`; the caller proves it fits.
  fn patch_u32(&mut self, pos: usize, value: u32);
}

impl WireBuf for Vec<u8> {
  #[inline]
  fn len(&self) -> usize {
    self.len()
  }

  #[inline]
  fn push(&mut self, value: u8) {
    self.push(value);
  }

  #[inline]
  fn extend_from_slice(&mut self, src: &[u8]) {
    self.extend_from_slice(src);
  }

  #[inline]
  fn truncate(&mut self, len: usize) {
    self.truncate(len);
  }

  #[inline]
  fn patch_u32(&mut self, pos: usize, value: u32) {
    self[pos..pos + LEN_WIDTH].copy_from_slice(&value.to_be_bytes());
  }
}

/// Big-endian writers into a growable output buffer.
pub(crate) mod write {
  use memchr::memchr;

  use super::{LEN_WIDTH, ProtoError, Result, WireBuf};

  #[inline]
  pub(crate) fn u8<W: WireBuf + ?Sized>(out: &mut W, value: u8) {
    out.push(value);
  }

  #[inline]
  pub(crate) fn i16<W: WireBuf + ?Sized>(out: &mut W, value: i16) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn u16<W: WireBuf + ?Sized>(out: &mut W, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn i32<W: WireBuf + ?Sized>(out: &mut W, value: i32) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn u32<W: WireBuf + ?Sized>(out: &mut W, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn i64<W: WireBuf + ?Sized>(out: &mut W, value: i64) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn u64<W: WireBuf + ?Sized>(out: &mut W, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends a NUL terminated byte string.
  pub(crate) fn cstr_raw<W: WireBuf + ?Sized>(out: &mut W, raw: &[u8]) -> Result<()> {
    if memchr(0, raw).is_some() {
      return Err(ProtoError::EmbeddedNul("C string"));
    }
    out.extend_from_slice(raw);
    out.push(0);
    Ok(())
  }

  /// Appends a NUL terminated UTF-8 string.
  #[inline]
  pub(crate) fn cstr<W: WireBuf + ?Sized>(out: &mut W, value: &str) -> Result<()> {
    cstr_raw(out, value.as_bytes())
  }

  /// Appends a NUL terminated ASCII string without the embedded-NUL scan.
  ///
  /// # Safety
  ///
  /// The caller guarantees `value` is ASCII and contains no interior NUL, so
  /// the wire terminator is unambiguous.
  #[inline]
  pub(crate) unsafe fn cstr_ascii_unchecked<W: WireBuf + ?Sized>(out: &mut W, value: &str) {
    out.extend_from_slice(value.as_bytes());
    out.push(0);
  }

  /// Starts a frame, optionally with a tag, and returns its length offset.
  #[inline]
  pub(crate) fn begin<W: WireBuf + ?Sized>(out: &mut W, tag: Option<u8>) -> usize {
    if let Some(tag) = tag {
      out.push(tag);
    }
    let pos = out.len();
    out.extend_from_slice(&[0; LEN_WIDTH]);
    pos
  }

  /// Fills the length field opened by [`begin`].
  ///
  /// The field covers itself and the body, but not the tag.
  pub(crate) fn end<W: WireBuf + ?Sized>(out: &mut W, pos: usize) -> Result<()> {
    let len = u32::try_from(out.len() - pos).map_err(|_| ProtoError::TooLarge)?;
    out.patch_u32(pos, len);
    Ok(())
  }

  /// Appends a tagged frame with an empty body.
  #[inline]
  pub(crate) fn empty<W: WireBuf + ?Sized>(out: &mut W, tag: u8) -> Result<()> {
    let pos = begin(out, Some(tag));
    end(out, pos)
  }

  /// Converts a collection length into the signed `Int16` count field.
  #[inline]
  pub(crate) fn count_i16(len: usize) -> Result<i16> {
    i16::try_from(len).map_err(|_| ProtoError::TooLarge)
  }

  /// Converts a collection length into the unsigned 16-bit count field used by
  /// parameter and format counts.
  #[inline]
  pub(crate) fn count_u16(len: usize) -> Result<u16> {
    u16::try_from(len).map_err(|_| ProtoError::TooLarge)
  }
}
