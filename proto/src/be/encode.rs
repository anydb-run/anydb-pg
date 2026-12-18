//! Backend message encoder.

use super::BeMessage;
use crate::{
  buf::{WireBuf, write},
  error::{ProtoError, Result},
  startup::{MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN},
};

/// `WireBuf` that only counts bytes, used to size a frame before writing it.
#[derive(Default)]
struct LenSink(usize);

impl WireBuf for LenSink {
  #[inline]
  fn len(&self) -> usize {
    self.0
  }

  #[inline]
  fn push(&mut self, _value: u8) {
    self.0 += 1;
  }

  #[inline]
  fn extend_from_slice(&mut self, src: &[u8]) {
    self.0 += src.len();
  }

  #[inline]
  fn truncate(&mut self, len: usize) {
    self.0 = len;
  }

  #[inline]
  fn patch_u32(&mut self, _pos: usize, _value: u32) {}
}

impl<'a> BeMessage<'a> {
  /// Exact encoded frame length, including the tag and length field.
  ///
  /// The writer reserves one write segment before encoding, so a message never
  /// grows and copies frames already queued in that segment.
  pub fn encoded_len(&self) -> Result<usize> {
    let mut sink = LenSink::default();
    self.encode(&mut sink)?;
    Ok(sink.0)
  }

  /// Appends the encoded frame to `out`.
  ///
  /// On failure the buffer is truncated back to its starting length, so a
  /// partially written frame never reaches the caller's write queue.
  pub fn encode<W: WireBuf + ?Sized>(&self, out: &mut W) -> Result<()> {
    let start = out.len();
    let res = self.encode_inner(out);
    if res.is_err() {
      out.truncate(start);
    }
    res
  }

  fn encode_inner<W: WireBuf + ?Sized>(&self, out: &mut W) -> Result<()> {
    match self {
      Self::AuthenticationOk => encode_auth(out, 0),
      Self::AuthenticationCleartextPassword => encode_auth(out, 3),
      Self::AuthenticationMd5Password { salt } => {
        let pos = write::begin(out, Some(b'R'));
        write::i32(out, 5);
        out.extend_from_slice(salt);
        write::end(out, pos)
      }
      Self::AuthenticationSasl { method_li } => {
        let pos = write::begin(out, Some(b'R'));
        write::i32(out, 10);
        for method in method_li.iter() {
          if method.is_empty() {
            return Err(ProtoError::BadValue("SASL method"));
          }
          write::cstr(out, method)?;
        }
        out.push(0);
        write::end(out, pos)
      }
      Self::AuthenticationSaslContinue { data } => encode_auth_data(out, 11, data),
      Self::AuthenticationSaslFinal { data } => encode_auth_data(out, 12, data),
      Self::ParameterStatus { name, value } => {
        let pos = write::begin(out, Some(b'S'));
        write::cstr(out, name)?;
        write::cstr(out, value)?;
        write::end(out, pos)
      }
      Self::BackendKeyData { process_id, secret } => {
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
          return Err(ProtoError::BadValue("backend key secret"));
        }
        let pos = write::begin(out, Some(b'K'));
        write::i32(out, *process_id);
        out.extend_from_slice(secret);
        write::end(out, pos)
      }
      Self::ReadyForQuery { status } => {
        let pos = write::begin(out, Some(b'Z'));
        write::u8(out, status.as_byte());
        write::end(out, pos)
      }
      Self::RowDescription(field_li) => {
        let pos = write::begin(out, Some(b'T'));
        write::i16(out, write::count_i16(field_li.len())?);
        for field in field_li.iter() {
          write::cstr(out, field.name)?;
          write::u32(out, field.table_oid.get());
          write::i16(out, field.column_attnum);
          write::u32(out, field.type_oid.get());
          write::i16(out, field.type_len);
          write::i32(out, field.type_mod);
          write::i16(out, field.format.as_i16());
        }
        write::end(out, pos)
      }
      Self::DataRow(column_li) => {
        let pos = write::begin(out, Some(b'D'));
        write::i16(out, write::count_i16(column_li.len())?);
        for column in column_li.iter() {
          match column {
            Some(raw) => {
              write::i32(
                out,
                i32::try_from(raw.len()).map_err(|_| ProtoError::TooLarge)?,
              );
              out.extend_from_slice(raw);
            }
            None => write::i32(out, -1),
          }
        }
        write::end(out, pos)
      }
      Self::CommandComplete { tag } => {
        let pos = write::begin(out, Some(b'C'));
        write::cstr(out, tag)?;
        write::end(out, pos)
      }
      Self::EmptyQueryResponse => write::empty(out, b'I'),
      Self::ErrorResponse(response) => response.encode(out, b'E'),
      Self::NoticeResponse(response) => response.encode(out, b'N'),
      Self::ParseComplete => write::empty(out, b'1'),
      Self::BindComplete => write::empty(out, b'2'),
      Self::CloseComplete => write::empty(out, b'3'),
      Self::ParameterDescription(oid_li) => {
        let pos = write::begin(out, Some(b't'));
        write::u16(out, write::count_u16(oid_li.len())?);
        for oid in oid_li.iter() {
          write::u32(out, oid.get());
        }
        write::end(out, pos)
      }
      Self::NoData => write::empty(out, b'n'),
      Self::PortalSuspended => write::empty(out, b's'),
      Self::NegotiateProtocolVersion {
        version,
        unrecognized_option_li,
      } => {
        let pos = write::begin(out, Some(b'v'));
        write::u32(out, version.as_u32());
        write::i32(
          out,
          i32::try_from(unrecognized_option_li.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        for option in unrecognized_option_li.iter() {
          write::cstr(out, option)?;
        }
        write::end(out, pos)
      }
      Self::NotificationResponse {
        process_id,
        channel,
        payload,
      } => {
        let pos = write::begin(out, Some(b'A'));
        write::i32(out, *process_id);
        write::cstr(out, channel)?;
        write::cstr(out, payload)?;
        write::end(out, pos)
      }
      Self::CopyInResponse(response) => response.encode(out, b'G'),
      Self::CopyOutResponse(response) => response.encode(out, b'H'),
      Self::CopyBothResponse(response) => response.encode(out, b'W'),
      Self::CopyData(data) => {
        let pos = write::begin(out, Some(b'd'));
        out.extend_from_slice(data);
        write::end(out, pos)
      }
      Self::CopyDone => write::empty(out, b'c'),
      Self::CopyFail { message } => {
        let pos = write::begin(out, Some(b'f'));
        write::cstr(out, message)?;
        write::end(out, pos)
      }
    }
  }
}

fn encode_auth<W: WireBuf + ?Sized>(out: &mut W, code: i32) -> Result<()> {
  let pos = write::begin(out, Some(b'R'));
  write::i32(out, code);
  write::end(out, pos)
}

fn encode_auth_data<W: WireBuf + ?Sized>(out: &mut W, code: i32, data: &[u8]) -> Result<()> {
  let pos = write::begin(out, Some(b'R'));
  write::i32(out, code);
  out.extend_from_slice(data);
  write::end(out, pos)
}
