//! Incremental PostgreSQL binary and text `COPY` parsers.
//!
//! Both parsers keep a cursor across frames, so a row or line split over many
//! chunks is scanned once instead of from byte zero on every arrival.

use core::mem;

use crate::{
  error::{Error, Result},
  source::REPL_INBOUND_SOURCE,
  subscriber::decode::{InboundRelation, InboundRow, InboundSink, parse_text_copy_line},
};

/// Fixed length of the binary `COPY` header before its extension.
const PG_COPY_BINARY_HEADER_LEN: usize = 19;

/// Signature of a binary `COPY` stream.
const PG_COPY_SIGNATURE: [u8; 11] = *b"PGCOPY\n\xff\r\n\0";

/// Critical flag mask of the binary `COPY` header; unknown critical bits abort.
const COPY_CRITICAL_FLAG_MASK: u32 = 0xFFFF_0000;

/// Maximum rows in one initial-`COPY` TiKV transaction.
pub(crate) const COPY_TXN_ROW_MAX: u64 = 10_000;

/// Maximum approximately buffered bytes in one initial-`COPY` transaction.
pub(crate) const COPY_TXN_BYTE_MAX: usize = 4 * 1024 * 1024;

/// Bounds one initial-`COPY` TiKV transaction.
pub(crate) struct CopyBatch {
  row_cnt: u64,
  byte_cnt: usize,
}

impl CopyBatch {
  /// Starts one inbound transaction.
  pub(crate) async fn begin<S: InboundSink>(sink: &mut S) -> Result<Self> {
    sink.begin(REPL_INBOUND_SOURCE).await?;
    Ok(Self {
      row_cnt: 0,
      byte_cnt: 0,
    })
  }

  /// Records one applied row and rotates the transaction at the bound.
  pub(crate) async fn account<S: InboundSink>(&mut self, sink: &mut S, bytes: usize) -> Result<()> {
    self.row_cnt = self.row_cnt.saturating_add(1);
    self.byte_cnt = self.byte_cnt.saturating_add(bytes);
    if self.row_cnt >= COPY_TXN_ROW_MAX || self.byte_cnt >= COPY_TXN_BYTE_MAX {
      sink.commit(0).await?;
      sink.begin(REPL_INBOUND_SOURCE).await?;
      self.row_cnt = 0;
      self.byte_cnt = 0;
    }
    Ok(())
  }

  /// Commits the final chunk.
  pub(crate) async fn finish<S: InboundSink>(self, sink: &mut S) -> Result<()> {
    sink.commit(0).await
  }
}

/// State of one partially received binary `COPY` row.
struct PartialRow {
  /// Offset of the two-byte column count that opened this row.
  start: usize,
  col: usize,
  scan: usize,
  value_li: Vec<Option<Vec<u8>>>,
}

/// Incremental binary `COPY` parser.
pub(crate) struct BinaryCopyParser {
  header_done: bool,
  trailer_done: bool,
  pos: usize,
  partial: Option<PartialRow>,
}

impl BinaryCopyParser {
  /// Creates a parser at the start of the stream.
  pub(crate) const fn new() -> Self {
    Self {
      header_done: false,
      trailer_done: false,
      pos: 0,
      partial: None,
    }
  }

  /// Drains every complete row from `buf`, applying each through `sink`.
  pub(crate) async fn drain<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    if !self.header_done {
      if buf.len() < PG_COPY_BINARY_HEADER_LEN {
        return Ok(0);
      }
      if buf[..11] != PG_COPY_SIGNATURE {
        return Err(Error::Protocol("invalid binary COPY header".into()));
      }
      let flags = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
      if flags & COPY_CRITICAL_FLAG_MASK != 0 {
        return Err(Error::Protocol(
          "unsupported critical flags in binary COPY header".into(),
        ));
      }
      let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
      let hdr_end = PG_COPY_BINARY_HEADER_LEN
        .checked_add(ext_len)
        .ok_or_else(|| Error::Protocol("binary COPY header extension overflow".into()))?;
      if buf.len() < hdr_end {
        return Ok(0);
      }
      self.pos = hdr_end;
      self.header_done = true;
    }
    let mut applied = 0_u64;
    while !self.trailer_done {
      if self.partial.is_none() {
        if self.pos + 2 > buf.len() {
          break;
        }
        let ncol = i16::from_be_bytes([buf[self.pos], buf[self.pos + 1]]);
        if ncol == -1 {
          self.pos += 2;
          self.trailer_done = true;
          break;
        }
        if ncol < 0 || ncol as usize != expected_col_cnt {
          return Err(Error::Protocol("binary COPY column count mismatch".into()));
        }
        self.partial = Some(PartialRow {
          start: self.pos,
          col: 0,
          scan: self.pos + 2,
          value_li: Vec::with_capacity(expected_col_cnt),
        });
      }
      let Some(partial) = self.partial.as_mut() else {
        break;
      };
      let mut complete = true;
      while partial.col < expected_col_cnt {
        if partial.scan + 4 > buf.len() {
          complete = false;
          break;
        }
        let len_at = partial.scan;
        let len = i32::from_be_bytes([
          buf[len_at],
          buf[len_at + 1],
          buf[len_at + 2],
          buf[len_at + 3],
        ]);
        partial.scan += 4;
        if len == -1 {
          partial.value_li.push(None);
          partial.col += 1;
          continue;
        }
        if len < -1 {
          return Err(Error::Protocol("negative binary COPY field length".into()));
        }
        let size = usize::try_from(len)
          .map_err(|_| Error::Protocol("binary COPY field length overflow".into()))?;
        let Some(end) = partial.scan.checked_add(size) else {
          return Err(Error::Protocol("binary COPY field length overflow".into()));
        };
        if end > buf.len() {
          // Rewind to the length prefix so the next chunk re-reads only it; the
          // already decoded columns stay cached in `value_li`.
          partial.scan = len_at;
          complete = false;
          break;
        }
        partial.value_li.push(Some(buf[partial.scan..end].to_vec()));
        partial.scan = end;
        partial.col += 1;
      }
      if !complete {
        break;
      }
      let Some(partial) = self.partial.take() else {
        break;
      };
      self.pos = partial.scan;
      let row = InboundRow {
        value_li: partial.value_li,
        binary_li: vec![true; expected_col_cnt],
      };
      sink.insert(relation, &row).await?;
      // Account the wire bytes of this row instead of a fixed estimate, so a
      // batch of very large binary values rotates at the real size bound.
      batch
        .account(sink, partial.scan.saturating_sub(partial.start))
        .await?;
      applied += 1;
    }
    if self.pos > 0 {
      let pos = self.pos;
      buf.drain(..pos);
      if let Some(partial) = self.partial.as_mut() {
        partial.scan -= pos;
        partial.start -= pos;
      }
      self.pos = 0;
    }
    Ok(applied)
  }

  /// Whether the stream ended with an unterminated row or header.
  pub(crate) const fn is_complete(&self) -> bool {
    self.header_done && self.trailer_done && self.partial.is_none()
  }
}

/// Incremental text `COPY` parser.
pub(crate) struct TextCopyParser {
  scan: usize,
}

impl TextCopyParser {
  /// Creates a parser at the start of the stream.
  pub(crate) const fn new() -> Self {
    Self { scan: 0 }
  }

  /// Drains every complete line from `buf`, applying each through `sink`.
  pub(crate) async fn drain<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    let mut start = 0_usize;
    let mut applied = 0_u64;
    loop {
      let Some(offset) = buf[self.scan..].iter().position(|byte| *byte == b'\n') else {
        self.scan = buf.len();
        break;
      };
      let end = self.scan + offset;
      let mut line = &buf[start..end];
      if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
      }
      let line_len = end - start;
      start = end + 1;
      self.scan = start;
      if line == b"\\." {
        continue;
      }
      let row = parse_text_copy_line(line, expected_col_cnt)?;
      sink.insert(relation, &row).await?;
      batch.account(sink, line_len).await?;
      applied += 1;
    }
    if start > 0 {
      buf.drain(..start);
      self.scan -= start;
    }
    Ok(applied)
  }

  /// Flushes a trailing line that did not end with a newline.
  pub(crate) async fn finish_line<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    if buf.is_empty() {
      return Ok(0);
    }
    let raw = mem::take(buf);
    self.scan = 0;
    let mut line = raw.as_slice();
    if line.last() == Some(&b'\r') {
      line = &line[..line.len() - 1];
    }
    if line == b"\\." {
      return Ok(0);
    }
    let row = parse_text_copy_line(line, expected_col_cnt)?;
    sink.insert(relation, &row).await?;
    batch.account(sink, line.len()).await?;
    Ok(1)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::subscriber::decode::InboundColumn;
  use hio::MockRuntime;

  #[derive(Default)]
  struct ByteSink {
    insert_cnt: u64,
    commit_cnt: u32,
    begin_cnt: u32,
  }

  impl InboundSink for ByteSink {
    async fn begin(&mut self, _txn_source: u64) -> Result<()> {
      self.begin_cnt += 1;
      Ok(())
    }

    async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
      self.commit_cnt += 1;
      Ok(())
    }

    async fn abort(&mut self) -> Result<()> {
      Ok(())
    }

    async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
      Ok(())
    }

    async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
      self.insert_cnt += 1;
      Ok(())
    }

    async fn update(
      &mut self,
      _relation: &InboundRelation,
      _old: Option<&InboundRow>,
      _row: &InboundRow,
    ) -> Result<()> {
      Ok(())
    }

    async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
      Ok(())
    }

    async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
      Ok(())
    }

    async fn read_row(
      &mut self,
      _relation: &InboundRelation,
      _key: &InboundRow,
    ) -> Result<Option<InboundRow>> {
      Ok(None)
    }

    async fn copy_row(&mut self, _raw: &[u8]) -> Result<()> {
      Ok(())
    }

    async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
      Ok(())
    }
  }

  fn relation() -> InboundRelation {
    InboundRelation {
      rel_id: 1,
      nspname: String::from("public"),
      relname: String::from("t"),
      replica_identity: b'd',
      col_li: vec![InboundColumn {
        name: String::from("v"),
        flag: 0,
        remote_oid: 25,
        type_modifier: -1,
        sql_type: Some(anydb_base::SqlType::Text),
        elem_type: None,
      }],
    }
  }

  fn push_row(buf: &mut Vec<u8>, payload: &[u8]) {
    buf.extend_from_slice(&1_i16.to_be_bytes());
    buf.extend_from_slice(&(payload.len() as i32).to_be_bytes());
    buf.extend_from_slice(payload);
  }

  #[test]
  fn large_row_split_across_frames_still_rotates_the_copy_batch() {
    let runtime = MockRuntime::new().expect("runtime");
    runtime.block_on(async {
      let relation = relation();
      let mut sink = ByteSink::default();
      let mut batch = CopyBatch::begin(&mut sink).await.expect("begin");
      let mut parser = BinaryCopyParser::new();

      let mut buf = Vec::new();
      buf.extend_from_slice(&PG_COPY_SIGNATURE);
      buf.extend_from_slice(&0_u32.to_be_bytes());
      buf.extend_from_slice(&0_u32.to_be_bytes());
      push_row(&mut buf, b"a");

      let big_len = COPY_TXN_BYTE_MAX + 10 - 6;
      let big = vec![b'x'; big_len];
      let big_start = buf.len();
      buf.extend_from_slice(&1_i16.to_be_bytes());
      buf.extend_from_slice(&(big_len as i32).to_be_bytes());
      let prefix_len = 4096.min(big_len);
      buf.extend_from_slice(&big[..prefix_len]);
      let applied = parser
        .drain(&mut buf, 1, &relation, &mut sink, &mut batch)
        .await
        .expect("drain prefix");
      assert_eq!(applied, 1);
      assert!(batch.byte_cnt > 0, "small row bytes must be accounted");
      assert_eq!(sink.commit_cnt, 0);
      assert_eq!(big_start, 19 + 7);

      buf.extend_from_slice(&big[prefix_len..]);
      let applied = parser
        .drain(&mut buf, 1, &relation, &mut sink, &mut batch)
        .await
        .expect("drain large row");
      assert_eq!(applied, 1);
      assert_eq!(sink.insert_cnt, 2);
      assert_eq!(
        sink.commit_cnt, 1,
        "the 4 MiB byte bound must rotate the COPY transaction"
      );
      assert!(parser.is_complete() || buf.is_empty());
    });
  }
}
