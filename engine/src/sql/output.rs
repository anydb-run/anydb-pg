//! Statement output buffers and portal row limits.

use core::mem::size_of;

use anydb_spi_kv::KvStore;

use super::{prelude::*, *};

/// High-water mark for retaining session output buffer capacity (64 KiB).
pub const OUTPUT_HIGH_WATER_BYTES: usize = 64 * 1024;

/// Legacy rendered row list.
pub type OutRowLi = Vec<Vec<Option<Vec<u8>>>>;

/// Shrinks `buf` down to [`OUTPUT_HIGH_WATER_BYTES`] when its capacity exceeds it.
#[inline]
pub fn shrink_flat_buf(buf: &mut Vec<u8>) {
  buf.clear();
  if buf.capacity() > OUTPUT_HIGH_WATER_BYTES {
    buf.shrink_to(OUTPUT_HIGH_WATER_BYTES);
  }
}

/// Shrinks `span_li` down to the span count fitting in [`OUTPUT_HIGH_WATER_BYTES`].
#[inline]
pub fn shrink_flat_span_li(span_li: &mut Vec<(u32, u32)>) {
  span_li.clear();
  let cap = OUTPUT_HIGH_WATER_BYTES / size_of::<(u32, u32)>();
  if span_li.capacity() > cap {
    span_li.shrink_to(cap);
  }
}

/// Shrinks legacy row buffers down to a bounded idle capacity.
#[inline]
pub fn shrink_out_row_li(row_li: &mut OutRowLi) {
  row_li.clear();
  if row_li.capacity() > 256 {
    row_li.shrink_to(256);
  }
}

/// Whether a single column type may depend on the session `TimeZone` when formatted as text.
#[inline]
fn col_ty_needs_time_zone(ty: SqlType) -> bool {
  const fn is_calendar_or_unknown(candidate: SqlType) -> bool {
    matches!(
      candidate,
      SqlType::Date
        | SqlType::Time
        | SqlType::TimeTz
        | SqlType::Timestamp
        | SqlType::TimestampTz
        | SqlType::Unknown
    )
  }
  is_calendar_or_unknown(ty) || ty.array_element().is_some_and(is_calendar_or_unknown)
}

/// Whether any output column requires parsing the session `TimeZone`.
#[inline]
pub(super) fn result_needs_time_zone(col_ty_li: &[SqlType], col_fmt_li: &[FormatCode]) -> bool {
  col_ty_li
    .iter()
    .zip(col_fmt_li)
    .any(|(&ty, &fmt)| fmt == FormatCode::Text && col_ty_needs_time_zone(ty))
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Flat-encodes statement rows into the output buffers.
  ///
  /// Shared by the generic execution tail and the zero-transaction point
  /// select, so both produce the same wire-facing buffers.
  pub(super) fn encode_flat_row_li(
    &mut self,
    row_li: &mut Vec<Vec<OwnedDatum>>,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> PgResult<()> {
    let out_col_cnt = col_ty_li.len();
    let col_fmt_li = resolve_col_fmt_li(&col_ty_li, result_fmt_li);
    let time_zone = result_needs_time_zone(&col_ty_li, &col_fmt_li)
      .then(|| TimeZoneSpec::parse(self.effective_time_zone_str()));
    self.output.col_name_li = Some(name_li);
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self
      .output
      .out_flat_span_li
      .reserve(row_li.len().saturating_mul(out_col_cnt));
    for row in row_li.drain(..) {
      for i in 0..out_col_cnt {
        let Some(val) = row.get(i).filter(|value| !value.is_null()) else {
          self.output.out_flat_span_li.push((FLAT_NULL_START, 0));
          continue;
        };
        let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
        let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        let start = self.output.out_flat_buf.len();
        encode_row_cell_into(
          &mut self.output.out_flat_buf,
          val.as_datum(),
          ty,
          fmt,
          time_zone.as_ref(),
        )?;
        let len = self.output.out_flat_buf.len() - start;
        let start = u32::try_from(start)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
        let len = u32::try_from(len)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
        self.output.out_flat_span_li.push((start, len));
      }
      self.output.out_flat_row_cnt += 1;
    }
    self.output.out_flat_col_cnt = out_col_cnt;
    self.output.col_ty_li = Some(col_ty_li);
    self.output.col_tymod_li = Some(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li;
    Ok(())
  }

  /// Initializes the session flat output buffer for streaming chunk encoding.
  pub(super) fn begin_flat_encode(
    &mut self,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> (Vec<FormatCode>, Option<TimeZoneSpec>) {
    let out_col_cnt = col_ty_li.len();
    let col_fmt_li = resolve_col_fmt_li(&col_ty_li, result_fmt_li);
    let time_zone = result_needs_time_zone(&col_ty_li, &col_fmt_li)
      .then(|| TimeZoneSpec::parse(self.effective_time_zone_str()));
    self.output.col_name_li = Some(name_li);
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = out_col_cnt;
    self.output.col_ty_li = Some(col_ty_li);
    self.output.col_tymod_li = Some(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li.clone();
    (col_fmt_li, time_zone)
  }

  /// Appends one [`DataChunk`] into the flat output buffer and returns encoded bytes added.
  pub(super) fn append_flat_chunk(
    &mut self,
    chunk: &DataChunk,
    col_ty_li: &[SqlType],
    col_fmt_li: &[FormatCode],
    time_zone: Option<&TimeZoneSpec>,
  ) -> PgResult<usize> {
    let out_col_cnt = col_ty_li.len();
    let row_cnt = chunk.row_len();
    self
      .output
      .out_flat_span_li
      .reserve(row_cnt.saturating_mul(out_col_cnt));
    let before_buf = self.output.out_flat_buf.len();
    let before_span = self.output.out_flat_span_li.len();
    for row in 0..row_cnt {
      for i in 0..out_col_cnt {
        let Some(val) = chunk.datum(row, i).filter(|value| !value.is_null()) else {
          self.output.out_flat_span_li.push((FLAT_NULL_START, 0));
          continue;
        };
        let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
        let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        let start = self.output.out_flat_buf.len();
        encode_row_cell_into(&mut self.output.out_flat_buf, val, ty, fmt, time_zone)?;
        let len = self.output.out_flat_buf.len() - start;
        let start = u32::try_from(start)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
        let len = u32::try_from(len)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
        self.output.out_flat_span_li.push((start, len));
      }
      self.output.out_flat_row_cnt += 1;
    }
    let buf_added = self.output.out_flat_buf.len().saturating_sub(before_buf);
    let span_added = self
      .output
      .out_flat_span_li
      .len()
      .saturating_sub(before_span)
      .saturating_mul(size_of::<(u32, u32)>());
    Ok(buf_added.saturating_add(span_added))
  }

  /// Flat-encodes column batches without materializing owning rows.
  ///
  /// The protocol exit walks each selected row and column directly through
  /// [`DataChunk::datum`], so a streamed result never builds a second
  /// row-major copy before it reaches the wire buffers.
  pub(super) fn encode_flat_chunk_li(
    &mut self,
    chunk_li: &mut Vec<DataChunk>,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> PgResult<()> {
    let (col_fmt_li, time_zone) =
      self.begin_flat_encode(name_li, Rc::clone(&col_ty_li), col_tymod_li, result_fmt_li);
    let row_cnt: usize = chunk_li.iter().map(DataChunk::row_len).sum();
    self
      .output
      .out_flat_span_li
      .reserve(row_cnt.saturating_mul(col_ty_li.len()));
    for chunk in chunk_li.drain(..) {
      self.append_flat_chunk(&chunk, &col_ty_li, &col_fmt_li, time_zone.as_ref())?;
    }
    Ok(())
  }

  pub(super) fn reset_output(&mut self) {
    self.output.col_name_li = None;
    self.output.col_ty_li = None;
    self.output.col_tymod_li = None;
    self.output.col_fmt_li.clear();
    shrink_out_row_li(&mut self.output.out_row_li);
    shrink_flat_buf(&mut self.output.out_flat_buf);
    shrink_flat_span_li(&mut self.output.out_flat_span_li);
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = 0;
    self.output.out_suspended = false;
    self.output.out_tag.clear();
    self.output.out_copy = None;
    self.output.out_copy_in = None;
    // The live `COPY TO STDOUT` cursor itself is reaped at the next statement
    // entry, where its autocommit rollback can be awaited.
  }

  pub(super) fn apply_portal_limit(&mut self, max_row: usize) {
    if self.output.out_flat_col_cnt > 0 {
      if max_row == 0 || self.output.out_flat_row_cnt <= max_row {
        return;
      }
      self.output.out_flat_row_cnt = max_row;
      self
        .output
        .out_flat_span_li
        .truncate(max_row.saturating_mul(self.output.out_flat_col_cnt));
      self.output.out_suspended = true;
      return;
    }
    let total = self.output.out_row_li.len();
    if max_row == 0 || total <= max_row {
      return;
    }
    self.output.out_row_li.truncate(max_row);
    self.output.out_suspended = true;
  }

  pub(super) fn set_single_text_column(&mut self, name: &str, value: &str) {
    self.output.col_name_li = Some(Rc::new(vec![name.to_owned()]));
    self.output.col_ty_li = Some(Rc::new(vec![SqlType::Text]));
    self.output.col_tymod_li = Some(Rc::new(vec![-1]));
    self.output.col_fmt_li = vec![FormatCode::Text];
    self.output.out_row_li = vec![vec![Some(value.as_bytes().to_vec())]];
  }
}
