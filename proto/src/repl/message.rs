//! `CopyBoth` replication frame codec.

use super::{ReplMsg, util::decode_flag};
use crate::{
  buf::{Reader, write},
  error::{ProtoError, Result},
};

impl<'a> ReplMsg<'a> {
  /// Decodes one replication frame from the payload of a `CopyData` message.
  pub fn parse(raw: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    let tag = r.u8()?;
    let message = match tag {
      b'w' => Self::XLogData {
        wal_start: r.u64()?,
        wal_end: r.u64()?,
        send_time: r.i64()?,
        data: r.take(r.remaining())?,
      },
      b'k' => Self::PrimaryKeepalive {
        wal_end: r.u64()?,
        send_time: r.i64()?,
        reply_requested: decode_flag(r.u8()?, "keepalive reply flag")?,
      },
      b'r' => Self::StandbyStatusUpdate {
        write_lsn: r.u64()?,
        flush_lsn: r.u64()?,
        apply_lsn: r.u64()?,
        reply_time: r.i64()?,
        reply_requested: decode_flag(r.u8()?, "standby reply flag")?,
      },
      b'h' => Self::HotStandbyFeedback {
        send_time: r.i64()?,
        xmin: r.u32()?,
        xmin_epoch: r.u32()?,
        catalog_xmin: r.u32()?,
        catalog_xmin_epoch: r.u32()?,
      },
      tag => return Err(ProtoError::UnknownTag(tag)),
    };
    r.finish()?;
    Ok(message)
  }

  /// Appends one replication frame, without the surrounding `CopyData` tag.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::XLogData {
        wal_start,
        wal_end,
        send_time,
        data,
      } => {
        write::u8(out, b'w');
        write::u64(out, *wal_start);
        write::u64(out, *wal_end);
        write::i64(out, *send_time);
        out.extend_from_slice(data);
      }
      Self::PrimaryKeepalive {
        wal_end,
        send_time,
        reply_requested,
      } => {
        write::u8(out, b'k');
        write::u64(out, *wal_end);
        write::i64(out, *send_time);
        write::u8(out, u8::from(*reply_requested));
      }
      Self::StandbyStatusUpdate {
        write_lsn,
        flush_lsn,
        apply_lsn,
        reply_time,
        reply_requested,
      } => {
        write::u8(out, b'r');
        write::u64(out, *write_lsn);
        write::u64(out, *flush_lsn);
        write::u64(out, *apply_lsn);
        write::i64(out, *reply_time);
        write::u8(out, u8::from(*reply_requested));
      }
      Self::HotStandbyFeedback {
        send_time,
        xmin,
        xmin_epoch,
        catalog_xmin,
        catalog_xmin_epoch,
      } => {
        write::u8(out, b'h');
        write::i64(out, *send_time);
        write::u32(out, *xmin);
        write::u32(out, *xmin_epoch);
        write::u32(out, *catalog_xmin);
        write::u32(out, *catalog_xmin_epoch);
      }
    }
    Ok(())
  }
}
