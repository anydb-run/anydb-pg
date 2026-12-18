//! `pgoutput` logical decoding messages for protocol versions 1 through 4.

use super::{
  OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  util::{decode_tuple_data, encode_old_tuple, encode_tuple_data, expect_tag},
};
use crate::{
  buf::{Reader, check_field_count, nullable_len, write},
  error::{ProtoError, Result},
  limit::MAX_FIELD_COUNT,
};

impl<'a> PgOutputMsg<'a> {
  /// Decodes one non-streaming `pgoutput` message under the negotiated version.
  pub fn parse(version: PgOutputVersion, raw: &'a [u8]) -> Result<Self> {
    Self::parse_in_stream(version, false, raw)
  }

  /// Decodes one `pgoutput` message, expecting leading streaming `xid` fields
  /// on `Message`, `Type`, and `Relation` when `in_streaming` is `true`.
  pub fn parse_in_stream(
    version: PgOutputVersion,
    in_streaming: bool,
    raw: &'a [u8],
  ) -> Result<Self> {
    let mut r = Reader::new(raw);
    let tag = r.u8()?;
    let message = match tag {
      b'B' => Self::Begin {
        final_lsn: r.u64()?,
        commit_time: r.i64()?,
        xid: r.u32()?,
      },
      b'C' => Self::Commit {
        flag: r.u8()?,
        commit_lsn: r.u64()?,
        end_lsn: r.u64()?,
        commit_time: r.i64()?,
      },
      b'O' => Self::Origin {
        origin_lsn: r.u64()?,
        name: r.cstr()?,
      },
      b'M' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let flag = r.u8()?;
        let lsn = r.u64()?;
        let prefix = r.cstr()?;
        let content = match nullable_len(r.i32()?, "logical message length")? {
          Some(len) => Some(r.take(len)?),
          None => None,
        };
        Self::Message {
          stream_xid,
          flag,
          lsn,
          prefix,
          content,
        }
      }
      b'Y' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let remote_oid = r.u32()?;
        let nspname = normalize_nspname(r.cstr()?);
        let typname = r.cstr()?;
        Self::Type {
          stream_xid,
          remote_oid,
          nspname,
          typname,
        }
      }
      b'R' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let nspname = normalize_nspname(r.cstr()?);
        let relname = r.cstr()?;
        let replica_identity = r.u8()?;
        let col_cnt = check_field_count(r.i16()?, "relation column count")?;
        let mut col_li = Vec::with_capacity(col_cnt.min(r.remaining() / 10));
        for _ in 0..col_cnt {
          let flag = r.u8()?;
          let name = r.cstr()?;
          let data_type = r.u32()?;
          let type_modifier = r.i32()?;
          col_li.push(PgOutputColumn {
            flag,
            name,
            data_type,
            type_modifier,
          });
        }
        Self::Relation {
          stream_xid,
          rel_id,
          nspname,
          relname,
          replica_identity,
          col_li,
        }
      }
      b'I' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        expect_tag(&mut r, b'N')?;
        Self::Insert {
          stream_xid,
          rel_id,
          tuple: decode_tuple_data(&mut r)?,
        }
      }
      b'U' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let marker = r.u8()?;
        let old = match marker {
          b'K' => Some(OldTuple::Key(decode_tuple_data(&mut r)?)),
          b'O' => Some(OldTuple::Full(decode_tuple_data(&mut r)?)),
          b'N' => None,
          _ => return Err(ProtoError::UnknownTag(marker)),
        };
        if old.is_some() {
          expect_tag(&mut r, b'N')?;
        }
        Self::Update {
          stream_xid,
          rel_id,
          old,
          tuple: decode_tuple_data(&mut r)?,
        }
      }
      b'D' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_id = r.u32()?;
        let marker = r.u8()?;
        let old = match marker {
          b'K' => OldTuple::Key(decode_tuple_data(&mut r)?),
          b'O' => OldTuple::Full(decode_tuple_data(&mut r)?),
          _ => return Err(ProtoError::UnknownTag(marker)),
        };
        Self::Delete {
          stream_xid,
          rel_id,
          old,
        }
      }
      b'T' => {
        let stream_xid = decode_stream_xid(&mut r, version, in_streaming)?;
        let rel_cnt = r.u32()?;
        let cnt = usize::try_from(rel_cnt)
          .map_err(|_| ProtoError::BadNumber("truncate relation count", i64::from(rel_cnt)))?;
        if cnt > MAX_FIELD_COUNT {
          return Err(ProtoError::LengthLimit {
            what: "truncate relation count",
            len: cnt,
          });
        }
        let opt = r.u8()?;
        let mut rel_id_li = Vec::with_capacity(cnt.min(r.remaining() / 4));
        for _ in 0..cnt {
          rel_id_li.push(r.u32()?);
        }
        Self::Truncate {
          stream_xid,
          opt,
          rel_id_li,
        }
      }
      b'S' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamStart {
          xid: r.u32()?,
          first_seg: r.u8()?,
        }
      }
      b'E' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamStop
      }
      b'c' => {
        require_version(version, PgOutputVersion::V2)?;
        Self::StreamCommit {
          xid: r.u32()?,
          flag: r.u8()?,
          commit_lsn: r.u64()?,
          end_lsn: r.u64()?,
          commit_time: r.i64()?,
        }
      }
      b'A' => {
        require_version(version, PgOutputVersion::V2)?;
        let xid = r.u32()?;
        let subxid = r.u32()?;
        // PostgreSQL only appends the abort LSN and time under
        // `streaming = 'parallel'`, so the 16 extra bytes are optional even in
        // protocol v4.
        let (abort_lsn, abort_time) = if version >= PgOutputVersion::V4 && r.remaining() > 0 {
          (Some(r.u64()?), Some(r.i64()?))
        } else {
          (None, None)
        };
        Self::StreamAbort {
          xid,
          subxid,
          abort_lsn,
          abort_time,
        }
      }
      b'b' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::BeginPrepare {
          final_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'P' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::Prepare {
          flag: r.u8()?,
          prepare_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'K' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::CommitPrepared {
          flag: r.u8()?,
          commit_lsn: r.u64()?,
          end_lsn: r.u64()?,
          commit_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'r' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::RollbackPrepared {
          flag: r.u8()?,
          prepare_end_lsn: r.u64()?,
          rollback_end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          rollback_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      b'p' => {
        require_version(version, PgOutputVersion::V3)?;
        Self::StreamPrepare {
          flag: r.u8()?,
          prepare_lsn: r.u64()?,
          end_lsn: r.u64()?,
          prepare_time: r.i64()?,
          xid: r.u32()?,
          gid: r.cstr()?,
        }
      }
      tag => return Err(ProtoError::UnknownTag(tag)),
    };
    r.finish()?;
    Ok(message)
  }

  /// Appends one `pgoutput` message under the negotiated version.
  ///
  /// On failure the buffer is truncated back to its starting length.
  pub fn encode(&self, version: PgOutputVersion, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    let res = self.encode_inner(version, out);
    if res.is_err() {
      out.truncate(start);
    }
    res
  }

  fn encode_inner(&self, version: PgOutputVersion, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Begin {
        final_lsn,
        commit_time,
        xid,
      } => {
        write::u8(out, b'B');
        write::u64(out, *final_lsn);
        write::i64(out, *commit_time);
        write::u32(out, *xid);
      }
      Self::Commit {
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
      } => {
        write::u8(out, b'C');
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
      }
      Self::Origin { origin_lsn, name } => {
        write::u8(out, b'O');
        write::u64(out, *origin_lsn);
        write::cstr(out, name)?;
      }
      Self::Message {
        stream_xid,
        flag,
        lsn,
        prefix,
        content,
      } => {
        write::u8(out, b'M');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u8(out, *flag);
        write::u64(out, *lsn);
        write::cstr(out, prefix)?;
        match content {
          Some(content) => {
            write::i32(
              out,
              i32::try_from(content.len()).map_err(|_| ProtoError::TooLarge)?,
            );
            out.extend_from_slice(content);
          }
          // PostgreSQL never writes a negative message length here.
          None => write::i32(out, 0),
        }
      }
      Self::Type {
        stream_xid,
        remote_oid,
        nspname,
        typname,
      } => {
        write::u8(out, b'Y');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *remote_oid);
        write::cstr(out, nspname)?;
        write::cstr(out, typname)?;
      }
      Self::Relation {
        stream_xid,
        rel_id,
        nspname,
        relname,
        replica_identity,
        col_li,
      } => {
        write::u8(out, b'R');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        write::cstr(out, nspname)?;
        write::cstr(out, relname)?;
        write::u8(out, *replica_identity);
        write::i16(out, write::count_i16(col_li.len())?);
        for col in col_li {
          write::u8(out, col.flag);
          write::cstr(out, col.name)?;
          write::u32(out, col.data_type);
          write::i32(out, col.type_modifier);
        }
      }
      Self::BeginPrepare {
        final_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'b');
        write::u64(out, *final_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::Insert {
        stream_xid,
        rel_id,
        tuple,
      } => {
        write::u8(out, b'I');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        write::u8(out, b'N');
        encode_tuple_data(tuple, out)?;
      }
      Self::Update {
        stream_xid,
        rel_id,
        old,
        tuple,
      } => {
        write::u8(out, b'U');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        if let Some(old) = old {
          encode_old_tuple(old, out)?;
        }
        write::u8(out, b'N');
        encode_tuple_data(tuple, out)?;
      }
      Self::Delete {
        stream_xid,
        rel_id,
        old,
      } => {
        write::u8(out, b'D');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, *rel_id);
        encode_old_tuple(old, out)?;
      }
      Self::Truncate {
        stream_xid,
        opt,
        rel_id_li,
      } => {
        let cnt = u32::try_from(rel_id_li.len()).map_err(|_| ProtoError::TooLarge)?;
        write::u8(out, b'T');
        encode_stream_xid(out, *stream_xid, version)?;
        write::u32(out, cnt);
        write::u8(out, *opt);
        for rel_id in rel_id_li {
          write::u32(out, *rel_id);
        }
      }
      Self::StreamStart { xid, first_seg } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'S');
        write::u32(out, *xid);
        write::u8(out, *first_seg);
      }
      Self::StreamStop => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'E');
      }
      Self::StreamCommit {
        xid,
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
      } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'c');
        write::u32(out, *xid);
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
      }
      Self::StreamAbort {
        xid,
        subxid,
        abort_lsn,
        abort_time,
      } => {
        require_version(version, PgOutputVersion::V2)?;
        write::u8(out, b'A');
        write::u32(out, *xid);
        write::u32(out, *subxid);
        match (abort_lsn, abort_time) {
          (Some(lsn), Some(time)) => {
            require_version(version, PgOutputVersion::V4)?;
            write::u64(out, *lsn);
            write::i64(out, *time);
          }
          (None, None) => {}
          _ => return Err(ProtoError::BadValue("stream abort payload")),
        }
      }
      Self::Prepare {
        flag,
        prepare_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'P');
        write::u8(out, *flag);
        write::u64(out, *prepare_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::CommitPrepared {
        flag,
        commit_lsn,
        end_lsn,
        commit_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'K');
        write::u8(out, *flag);
        write::u64(out, *commit_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *commit_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::RollbackPrepared {
        flag,
        prepare_end_lsn,
        rollback_end_lsn,
        prepare_time,
        rollback_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'r');
        write::u8(out, *flag);
        write::u64(out, *prepare_end_lsn);
        write::u64(out, *rollback_end_lsn);
        write::i64(out, *prepare_time);
        write::i64(out, *rollback_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
      Self::StreamPrepare {
        flag,
        prepare_lsn,
        end_lsn,
        prepare_time,
        xid,
        gid,
      } => {
        require_version(version, PgOutputVersion::V3)?;
        write::u8(out, b'p');
        write::u8(out, *flag);
        write::u64(out, *prepare_lsn);
        write::u64(out, *end_lsn);
        write::i64(out, *prepare_time);
        write::u32(out, *xid);
        write::cstr(out, gid)?;
      }
    }
    Ok(())
  }
}

/// Maps the wire's empty schema name to `pg_catalog`, as
/// `logicalrep_read_namespace` does for catalog objects.
#[inline]
fn normalize_nspname(name: &str) -> &str {
  if name.is_empty() { "pg_catalog" } else { name }
}

/// Rejects a message introduced after `version`.
fn require_version(version: PgOutputVersion, min: PgOutputVersion) -> Result<()> {
  if version < min {
    return Err(ProtoError::BadValue("pgoutput protocol version"));
  }
  Ok(())
}

/// Reads the optional leading streaming transaction id of `Message`, `Type`, and `Relation`.
///
/// Inside a streaming transaction from protocol v2+, PostgreSQL sends `Int32`
/// `xid` immediately after the message tag byte.
fn decode_stream_xid(
  r: &mut Reader<'_>,
  version: PgOutputVersion,
  in_streaming: bool,
) -> Result<Option<u32>> {
  if !in_streaming {
    return Ok(None);
  }
  require_version(version, PgOutputVersion::V2)?;
  Ok(Some(r.u32()?))
}

/// Writes the optional leading streaming transaction id of `Message`, `Type`, and `Relation`.
fn encode_stream_xid(out: &mut Vec<u8>, xid: Option<u32>, version: PgOutputVersion) -> Result<()> {
  if let Some(xid) = xid {
    require_version(version, PgOutputVersion::V2)?;
    write::u32(out, xid);
  }
  Ok(())
}
