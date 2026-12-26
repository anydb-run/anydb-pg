use super::*;

impl CopyInDecoder {
  /// Decodes text/CSV records until the batch budget is reached.
  pub(super) fn decode_text_batch(&mut self) -> PgResult<()> {
    let mut added: Vec<(DataRow, usize)> = Vec::new();
    let mut added_byte = 0_usize;
    let mut parse_diag = None;
    loop {
      if self.row_byte.saturating_add(added_byte) >= self.batch_byte
        || self.row_li.len().saturating_add(added.len()) >= self.row_cap
      {
        break;
      }
      let Some(record_end) = self.scan_record_end() else {
        break;
      };
      let row_start = self.tail_head;
      if record_end <= row_start {
        break;
      }
      let mut pos = row_start;
      match self
        .parser
        .next_row_final(&self.tail[..record_end], &mut pos)
      {
        Ok(Some(row)) => {
          let row_byte = decoded_row_byte(&row);
          let first = self.row_li.is_empty() && added.is_empty();
          let next_byte = self
            .row_byte
            .saturating_add(added_byte)
            .saturating_add(row_byte);
          let remaining = self.tail.len().saturating_sub(pos);
          let too_big = next_byte > self.batch_byte;
          let over_stage = next_byte.saturating_add(remaining) > self.raw_cap;
          if row_byte > self.raw_cap {
            self.reset_stream();
            return Err(cap_diag());
          }
          if !first && (too_big || over_stage) {
            self.tail_pos = row_start;
            self.flush_requested = true;
            break;
          }
          added_byte = added_byte.saturating_add(row_byte);
          added.push((row, row_byte));
          self.tail_head = pos;
          self.tail_pos = pos;
          // A single record may exceed the batch target up to `work_mem`; it
          // becomes a batch of its own so the decoded staging stays bounded.
          if first && (too_big || over_stage) {
            self.flush_requested = true;
            break;
          }
        }
        Ok(None) => {
          if self.parser.ended() {
            self.clear_tail();
            break;
          }
          // Empty lines and headers also consume their framed record.
          self.tail_head = record_end;
        }
        Err(err) => {
          parse_diag = Some(bad_copy(err));
          break;
        }
      }
    }
    self.compact_text();
    if let Some(diag) = parse_diag {
      self.fail_deferred(diag);
      return Ok(());
    }
    self.row_byte = self.row_byte.saturating_add(added_byte);
    for (row, _) in added {
      self.row_li.push(row);
    }
    Ok(())
  }

  /// Advances the incremental scanner to the end of one complete record.
  fn scan_record_end(&mut self) -> Option<usize> {
    let chunk = &self.tail[self.tail_pos..];
    let end = self.tail_scan.as_mut()?.feed(chunk);
    let consumed = end.unwrap_or(chunk.len());
    self.scan_byte = self.scan_byte.saturating_add(consumed);
    self.tail_pos += consumed;
    end.map(|_| self.tail_pos)
  }

  pub(super) fn clear_tail(&mut self) {
    self.tail.clear();
    self.tail_head = 0;
    self.tail_pos = 0;
    if let Some(scanner) = &mut self.tail_scan {
      scanner.reset();
    }
  }

  /// Drops the consumed prefix once it reaches half of the text buffer.
  fn compact_text(&mut self) {
    let head = self.tail_head;
    if head == 0 {
      return;
    }
    if head >= self.tail.len() {
      self.clear_tail();
      return;
    }
    if head.saturating_mul(2) < self.tail.len() {
      return;
    }
    let remain = self.tail.len() - head;
    self.tail.copy_within(head.., 0);
    self.tail.truncate(remain);
    self.copy_byte = self.copy_byte.saturating_add(remain);
    self.tail_head = 0;
    self.tail_pos -= head;
  }

  /// Drops the consumed prefix once it reaches half of the binary buffer.
  fn compact_binary(&mut self) {
    let head = self.bin_reader.consumed();
    if head == 0 {
      return;
    }
    if head >= self.bin_buf.len() {
      self.bin_buf.clear();
      self.bin_reader.reset_cursor();
      return;
    }
    if head.saturating_mul(2) < self.bin_buf.len() {
      return;
    }
    let remain = self.bin_buf.len() - head;
    self.bin_buf.copy_within(head.., 0);
    self.bin_buf.truncate(remain);
    self.copy_byte = self.copy_byte.saturating_add(remain);
    self.bin_reader.reset_cursor();
  }

  /// Decodes binary records until the batch budget is reached.
  pub(super) fn decode_binary_batch(&mut self) -> PgResult<()> {
    if self.bin_reader.is_complete() {
      return Ok(());
    }
    if !self.bin_reader.header_done() {
      match self.bin_reader.poll_header(&self.bin_buf) {
        Ok(Some(header)) => {
          if PG_COPY_HEADER_LEN
            .checked_add(header.ext_len as usize)
            .is_none_or(|len| len > self.raw_cap)
          {
            self.fail_deferred(cap_diag());
            return Ok(());
          }
          self.compact_binary();
        }
        Ok(None) => {
          if let Some(ext_raw) = self
            .bin_buf
            .get(15..PG_COPY_HEADER_LEN)
            .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
          {
            let ext_len = u32::from_be_bytes(ext_raw) as usize;
            if PG_COPY_HEADER_LEN
              .checked_add(ext_len)
              .is_none_or(|len| len > self.raw_cap)
            {
              self.fail_deferred(cap_diag());
            }
          }
          return Ok(());
        }
        Err(err) => {
          self.fail_deferred(pg_error(SQLSTATE_BAD_COPY, err.to_string()));
          return Ok(());
        }
      }
    }
    let col_cnt = self.parser.col_ty().len();
    let mut added: Vec<(DataRow, usize)> = Vec::new();
    let mut added_byte = 0_usize;
    let mut decode_diag = None;
    let mut raw_li: Vec<Option<&[u8]>> = Vec::with_capacity(col_cnt);
    let mut decode = DecodeBuf::new();
    loop {
      if self.row_byte.saturating_add(added_byte) >= self.batch_byte
        || self.row_li.len().saturating_add(added.len()) >= self.row_cap
      {
        break;
      }
      let saved_reader = self.bin_reader.clone();
      match self
        .bin_reader
        .next_row_into(&self.bin_buf, col_cnt, &mut raw_li)
      {
        Ok(true) => {
          let mut row = Vec::with_capacity(col_cnt);
          for (raw, ty) in raw_li.iter().zip(self.parser.col_ty()) {
            let Some(raw) = raw else {
              row.push(OwnedDatum::Null);
              continue;
            };
            match decode.decode_binary(*ty, raw) {
              Ok(val) => row.push(val.into_owned()),
              Err(err) => {
                decode_diag = Some(pg_error(SQLSTATE_BAD_COPY, err.to_string()));
                break;
              }
            }
          }
          if decode_diag.is_some() {
            break;
          }
          let row_byte = decoded_row_byte(&row);
          let first = self.row_li.is_empty() && added.is_empty();
          let next_byte = self
            .row_byte
            .saturating_add(added_byte)
            .saturating_add(row_byte);
          let remaining = self
            .bin_buf
            .len()
            .saturating_sub(self.bin_reader.consumed());
          let too_big = next_byte > self.batch_byte;
          let over_stage = next_byte.saturating_add(remaining) > self.raw_cap;
          if row_byte > self.raw_cap {
            self.reset_stream();
            return Err(cap_diag());
          }
          if !first && (too_big || over_stage) {
            self.bin_reader = saved_reader;
            self.flush_requested = true;
            break;
          }
          added_byte = added_byte.saturating_add(row_byte);
          added.push((row, row_byte));
          if first && (too_big || over_stage) {
            self.flush_requested = true;
            break;
          }
        }
        Ok(false) => break,
        Err(err) => {
          decode_diag = Some(pg_error(SQLSTATE_BAD_COPY, err.to_string()));
          break;
        }
      }
    }
    self.compact_binary();
    if let Some(diag) = decode_diag {
      self.fail_deferred(diag);
      return Ok(());
    }
    self.row_byte = self.row_byte.saturating_add(added_byte);
    for (row, _) in added {
      self.row_li.push(row);
    }
    Ok(())
  }
}
