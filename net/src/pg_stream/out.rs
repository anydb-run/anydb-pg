//! Direct backend-message encoding into the pooled write segment.
//!
//! The encoder writes a message straight into the shared framed channel's tail
//! block and patches each length field in place, so an outbound response is
//! never staged in a scratch vector first.

use anydb_net::{ManagedFrameRead, RecvBuf};
use anydb_pg_proto::{BeMessage, WireBuf};
use hio::buf::{AsyncReadRent, AsyncWriteRentVec};

use super::{AUTH_TAG, Error, LEN_FIELD_LEN, PgStream, Result};

/// Writable view of one pending write segment.
struct FrameSink<'a> {
  /// Tail segment borrowed from the shared channel.
  buf: &'a mut RecvBuf,
}

impl WireBuf for FrameSink<'_> {
  #[inline]
  fn len(&self) -> usize {
    self.buf.len()
  }

  #[inline]
  fn push(&mut self, value: u8) {
    self.buf.push(&[value]);
  }

  #[inline]
  fn extend_from_slice(&mut self, src: &[u8]) {
    self.buf.push(src);
  }

  #[inline]
  fn truncate(&mut self, len: usize) {
    truncate_recv(self.buf, len);
  }

  #[inline]
  fn patch_u32(&mut self, pos: usize, value: u32) {
    let dst = match self.buf {
      RecvBuf::Pooled(buf) => &mut buf.as_mut_slice()[pos..pos + LEN_FIELD_LEN],
      RecvBuf::Heap(vec) => &mut vec[pos..pos + LEN_FIELD_LEN],
    };
    dst.copy_from_slice(&value.to_be_bytes());
  }
}

/// Hides every byte after `len` while keeping the block allocation.
fn truncate_recv(buf: &mut RecvBuf, len: usize) {
  match buf {
    RecvBuf::Pooled(inner) => inner.truncate(len),
    RecvBuf::Heap(vec) => vec.truncate(len),
  }
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead> PgStream<S> {
  /// Encodes one backend message directly into the pending write segment.
  ///
  /// The message writes its tag, a four-byte placeholder and its body into the
  /// pooled block, then patches the length field in place. No scratch vector is
  /// involved, so a response batch never copies a frame twice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_message(&mut self, message: &BeMessage<'_>) -> Result<()> {
    let need = message.encoded_len().map_err(Error::Proto)?;
    let max = self.base().max_frame;
    let (_, auth_ok) = self.tail_mut(need, |buf| {
      let start = buf.len();
      let mut sink = FrameSink { buf };
      if let Err(err) = message.encode(&mut sink) {
        sink.truncate(start);
        return Err(Error::Proto(err));
      }
      let total = sink.len() - start;
      if total > max {
        sink.truncate(start);
        return Err(Error::FrameTooLarge(total, max));
      }
      // Every authentication request shares tag `R`; only
      // `AuthenticationOk` carries the four-byte code zero and ends the
      // password exchange.
      let raw = &sink.buf.as_slice()[start..];
      let auth_ok = raw.first() == Some(&AUTH_TAG) && raw.get(5..9) == Some(&[0, 0, 0, 0]);
      Ok((total, auth_ok))
    })??;
    if auth_ok {
      self.mark_authenticated();
    }
    Ok(())
  }
}
