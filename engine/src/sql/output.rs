//! Statement output buffers and portal row limits.

use anydb_kv::KvClient;

use super::{prelude::*, *};

impl<B: KvClient> EmbedSqlSession<B> {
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
    let time_zone = TimeZoneSpec::parse(&self.effective_time_zone());
    self.output.col_name_li = Rc::unwrap_or_clone(name_li);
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
          Some(&time_zone),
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
    self.output.col_ty_li = Rc::unwrap_or_clone(col_ty_li);
    self.output.col_tymod_li = Rc::unwrap_or_clone(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li;
    Ok(())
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
    let out_col_cnt = col_ty_li.len();
    let col_fmt_li = resolve_col_fmt_li(&col_ty_li, result_fmt_li);
    let time_zone = TimeZoneSpec::parse(&self.effective_time_zone());
    self.output.col_name_li = Rc::unwrap_or_clone(name_li);
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    let row_cnt: usize = chunk_li.iter().map(DataChunk::row_len).sum();
    self
      .output
      .out_flat_span_li
      .reserve(row_cnt.saturating_mul(out_col_cnt));
    for chunk in chunk_li.drain(..) {
      for row in 0..chunk.row_len() {
        for i in 0..out_col_cnt {
          let Some(val) = chunk.datum(row, i).filter(|value| !value.is_null()) else {
            self.output.out_flat_span_li.push((FLAT_NULL_START, 0));
            continue;
          };
          let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
          let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
          let start = self.output.out_flat_buf.len();
          encode_row_cell_into(
            &mut self.output.out_flat_buf,
            val,
            ty,
            fmt,
            Some(&time_zone),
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
    }
    self.output.out_flat_col_cnt = out_col_cnt;
    self.output.col_ty_li = Rc::unwrap_or_clone(col_ty_li);
    self.output.col_tymod_li = Rc::unwrap_or_clone(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li;
    Ok(())
  }

  pub(super) fn reset_output(&mut self) {
    self.output.col_name_li.clear();
    self.output.col_ty_li.clear();
    self.output.col_tymod_li.clear();
    self.output.col_fmt_li.clear();
    self.output.out_row_li.clear();
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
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
    self.output.col_name_li = vec![name.to_owned()];
    self.output.col_ty_li = vec![SqlType::Text];
    self.output.col_tymod_li = vec![-1];
    self.output.col_fmt_li = vec![FormatCode::Text];
    self.output.out_row_li = vec![vec![Some(value.as_bytes().to_vec())]];
  }
}
