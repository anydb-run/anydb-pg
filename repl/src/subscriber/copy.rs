//! Incremental PostgreSQL binary and text `COPY` parsers.
//!
//! Both parsers delegate wire framing and escape decoding to [`pg_copy_wire`]
//! and retain consumed-byte cursors so records split across chunks are scanned
//! once.

use core::mem::take;

use pg_copy_wire::{BinaryReader, TextCopyDecoder, TextCopyOpt, TextRowBuf};

use crate::{
  error::{Error, Result},
  source::REPL_INBOUND_SOURCE,
  subscriber::decode::{InboundRelation, InboundRow, InboundSink},
};

/// Maximum capacity retained by one pooled column buffer between rows.
const MAX_POOLED_CELL_CAP: usize = 64 * 1024;

/// Reusable row scratch avoiding per-row `InboundRow`, `binary_li`, and cell `Vec` allocations.
struct CopyRowBuf {
  row: InboundRow,
  cell_pool: Vec<Vec<u8>>,
  binary: bool,
}

impl CopyRowBuf {
  const fn new(binary: bool) -> Self {
    Self {
      row: InboundRow {
        value_li: Vec::new(),
        binary_li: Vec::new(),
      },
      cell_pool: Vec::new(),
      binary,
    }
  }

  fn fill<'a, I>(&mut self, expected_col_cnt: usize, cols: I)
  where
    I: Iterator<Item = Option<&'a [u8]>>,
  {
    if self.row.binary_li.len() != expected_col_cnt {
      self.row.binary_li.resize(expected_col_cnt, self.binary);
      self.row.binary_li.fill(self.binary);
    }
    for (slot, pool) in self.row.value_li.iter_mut().zip(self.cell_pool.iter_mut()) {
      if let Some(mut cell) = slot.take()
        && cell.capacity() <= MAX_POOLED_CELL_CAP
      {
        cell.clear();
        *pool = cell;
      }
    }
    if self.row.value_li.len() != expected_col_cnt {
      self.row.value_li.resize(expected_col_cnt, None);
    }
    if self.cell_pool.len() != expected_col_cnt {
      self.cell_pool.resize_with(expected_col_cnt, Vec::new);
    }
    for ((slot, pool), col) in self
      .row
      .value_li
      .iter_mut()
      .zip(self.cell_pool.iter_mut())
      .zip(cols)
    {
      if let Some(bytes) = col {
        let mut cell = take(pool);
        cell.clear();
        cell.extend_from_slice(bytes);
        *slot = Some(cell);
      } else {
        *slot = None;
      }
    }
  }
}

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
  #[inline(never)]
  pub(crate) async fn begin<S: InboundSink>(sink: &mut S) -> Result<Self> {
    sink.begin(REPL_INBOUND_SOURCE).await?;
    Ok(Self {
      row_cnt: 0,
      byte_cnt: 0,
    })
  }

  /// Records one applied row and rotates the transaction at the bound.
  #[inline(never)]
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
  #[inline(never)]
  pub(crate) async fn finish<S: InboundSink>(self, sink: &mut S) -> Result<()> {
    sink.commit(0).await
  }
}

/// Incremental binary `COPY` parser backed by [`BinaryReader`].
pub(crate) struct BinaryCopyParser {
  reader: BinaryReader,
  row_buf: CopyRowBuf,
  trailing_after_eof: bool,
}

impl BinaryCopyParser {
  /// Creates a parser at the start of the stream.
  pub(crate) const fn new() -> Self {
    Self {
      reader: BinaryReader::new(),
      row_buf: CopyRowBuf::new(true),
      trailing_after_eof: false,
    }
  }

  /// Drains every complete row from `buf`, applying each through `sink`.
  #[inline(never)]
  pub(crate) async fn drain<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    if self.reader.is_complete() {
      if !buf.is_empty() {
        self.trailing_after_eof = true;
        return Err(Error::Protocol(
          "unexpected bytes after binary COPY trailer".into(),
        ));
      }
      return Ok(0);
    }
    if !self.reader.header_done()
      && self
        .reader
        .poll_header(buf)
        .map_err(|err| Error::Protocol(err.to_string()))?
        .is_none()
    {
      return Ok(0);
    }
    let mut applied = 0_u64;
    let mut col_li = Vec::with_capacity(expected_col_cnt);
    while !self.reader.is_complete() {
      let row_start = self.reader.consumed();
      let got = self
        .reader
        .next_row_into(buf, expected_col_cnt, &mut col_li)
        .map_err(|err| Error::Protocol(err.to_string()))?;
      if !got {
        break;
      }
      let row_bytes = self.reader.consumed().saturating_sub(row_start);
      self.row_buf.fill(expected_col_cnt, col_li.iter().copied());
      sink.insert(relation, &self.row_buf.row).await?;
      // Account the wire bytes of this row instead of a fixed estimate, so a
      // batch of very large binary values rotates at the real size bound.
      batch.account(sink, row_bytes).await?;
      applied += 1;
    }
    self.reader.drain_consumed(buf);
    if self.reader.is_complete() && !buf.is_empty() {
      self.trailing_after_eof = true;
      return Err(Error::Protocol(
        "unexpected bytes after binary COPY trailer".into(),
      ));
    }
    Ok(applied)
  }

  /// Whether the stream ended with a valid header and `-1` trailer.
  pub(crate) const fn is_complete(&self) -> bool {
    self.reader.is_complete() && !self.trailing_after_eof
  }
}

/// Incremental text `COPY` parser backed by [`TextCopyDecoder`].
pub(crate) struct TextCopyParser {
  decoder: TextCopyDecoder,
  text_row: TextRowBuf,
  row_buf: CopyRowBuf,
}

impl TextCopyParser {
  /// Creates a parser at the start of the stream.
  pub(crate) fn new() -> Self {
    Self {
      decoder: TextCopyDecoder::new(TextCopyOpt::text()),
      text_row: TextRowBuf::new(),
      row_buf: CopyRowBuf::new(false),
    }
  }

  /// Drains every complete line from `buf`, applying each through `sink`.
  #[inline(never)]
  pub(crate) async fn drain<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    let mut applied = 0_u64;
    while !self.decoder.ended() {
      let before = self.decoder.consumed();
      let got = self
        .decoder
        .next_record_buf_into(buf, &mut self.text_row)
        .map_err(|err| Error::Protocol(err.to_string()))?;
      if !got {
        break;
      }
      let line_len = self.decoder.consumed().saturating_sub(before);
      fill_text_row(&mut self.row_buf, &self.text_row, expected_col_cnt)?;
      sink.insert(relation, &self.row_buf.row).await?;
      batch.account(sink, line_len).await?;
      applied += 1;
    }
    self.decoder.drain_consumed(buf);
    Ok(applied)
  }

  /// Flushes a trailing line that did not end with a newline.
  #[inline(never)]
  pub(crate) async fn finish_line<S: InboundSink>(
    &mut self,
    buf: &mut Vec<u8>,
    expected_col_cnt: usize,
    relation: &InboundRelation,
    sink: &mut S,
    batch: &mut CopyBatch,
  ) -> Result<u64> {
    if buf.is_empty() || self.decoder.ended() {
      buf.clear();
      return Ok(0);
    }
    let mut applied = 0_u64;
    while !self.decoder.ended() {
      let before = self.decoder.consumed();
      let got = self
        .decoder
        .next_record_final_buf_into(buf, &mut self.text_row)
        .map_err(|err| Error::Protocol(err.to_string()))?;
      if !got {
        break;
      }
      let line_len = self.decoder.consumed().saturating_sub(before);
      fill_text_row(&mut self.row_buf, &self.text_row, expected_col_cnt)?;
      sink.insert(relation, &self.row_buf.row).await?;
      batch.account(sink, line_len).await?;
      applied += 1;
    }
    self.decoder.drain_consumed(buf);
    Ok(applied)
  }
}

fn fill_text_row(
  dst: &mut CopyRowBuf,
  row_buf: &TextRowBuf,
  expected_col_cnt: usize,
) -> Result<()> {
  if row_buf.len() != expected_col_cnt {
    return Err(Error::Protocol("text COPY field count mismatch".into()));
  }
  dst.fill(expected_col_cnt, row_buf.iter());
  Ok(())
}
