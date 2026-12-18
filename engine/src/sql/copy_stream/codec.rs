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
      match self.parser.next_row(&self.tail[..record_end], &mut pos) {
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
            self.tail_scan = RecordScan::start(row_start);
            self.flush_requested = true;
            break;
          }
          added_byte = added_byte.saturating_add(row_byte);
          added.push((row, row_byte));
          self.tail_head = pos;
          self.tail_scan = RecordScan::start(pos);
          // A single record may exceed the batch target up to `work_mem`; it
          // becomes a batch of its own so the decoded staging stays bounded.
          if first && (too_big || over_stage) {
            self.flush_requested = true;
            break;
          }
        }
        Ok(None) => {
          if pos > self.tail_head {
            self.tail_head = pos;
            self.tail_scan = RecordScan::start(pos);
          } else {
            self.tail_head = record_end;
            self.tail_scan = RecordScan::start(record_end);
          }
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
    let mut pos = self.tail_scan.pos.max(self.tail_head);
    if pos > self.tail.len() {
      pos = self.tail.len();
    }
    match self.format {
      CopyFormat::Text => {
        while pos < self.tail.len() {
          let byte = self.tail[pos];
          self.scan_byte = self.scan_byte.saturating_add(1);
          pos += 1;
          if self.tail_scan.escape {
            self.tail_scan.escape = false;
            continue;
          }
          if byte == b'\\' {
            self.tail_scan.escape = true;
            continue;
          }
          if byte == b'\n' {
            self.tail_scan.pos = pos;
            return Some(pos);
          }
        }
      }
      CopyFormat::Csv => {
        while pos < self.tail.len() {
          let byte = self.tail[pos];
          self.scan_byte = self.scan_byte.saturating_add(1);
          if self.tail_scan.quote_pending {
            self.tail_scan.quote_pending = false;
            if byte == self.quote {
              pos += 1;
              continue;
            }
            self.tail_scan.quoted = false;
            self.tail_scan.after_quote = true;
          }
          if self.tail_scan.quoted {
            if self.tail_scan.escape {
              self.tail_scan.escape = false;
              if byte == self.quote || byte == self.escape {
                pos += 1;
                continue;
              }
            }
            if byte == self.escape && self.escape != self.quote {
              self.tail_scan.escape = true;
              pos += 1;
              continue;
            }
            if byte == self.quote {
              if self.escape == self.quote {
                self.tail_scan.quote_pending = true;
              } else {
                self.tail_scan.quoted = false;
                self.tail_scan.after_quote = true;
              }
              pos += 1;
              continue;
            }
            pos += 1;
            continue;
          }
          if self.tail_scan.after_quote {
            if byte == self.delimiter {
              self.tail_scan.after_quote = false;
              self.tail_scan.was_quoted = false;
              self.tail_scan.field_empty = true;
            } else if byte == b'\n' {
              self.tail_scan.pos = pos + 1;
              return Some(pos + 1);
            } else if byte != b'\r' {
              self.tail_scan.after_quote = false;
              self.tail_scan.field_empty = false;
            }
            pos += 1;
            continue;
          }
          if byte == self.quote && self.tail_scan.field_empty && !self.tail_scan.was_quoted {
            self.tail_scan.quoted = true;
            self.tail_scan.was_quoted = true;
          } else if byte == b'\n' {
            self.tail_scan.pos = pos + 1;
            return Some(pos + 1);
          } else if byte == self.delimiter {
            self.tail_scan.field_empty = true;
            self.tail_scan.was_quoted = false;
          } else if byte != b'\r' {
            self.tail_scan.field_empty = false;
          }
          pos += 1;
        }
      }
      CopyFormat::Binary => return None,
    }
    self.tail_scan.pos = pos;
    None
  }

  /// Drops the consumed prefix once it reaches half of the text buffer.
  fn compact_text(&mut self) {
    let head = self.tail_head;
    if head == 0 {
      return;
    }
    if head >= self.tail.len() {
      self.tail.clear();
      self.tail_head = 0;
      self.tail_scan = RecordScan::start(0);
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
    self.tail_scan.pos = self.tail_scan.pos.saturating_sub(head);
  }

  /// Drops the consumed prefix once it reaches half of the binary buffer.
  fn compact_binary(&mut self) {
    let head = self.bin_head;
    if head == 0 {
      return;
    }
    if head >= self.bin_buf.len() {
      self.bin_buf.clear();
      self.bin_head = 0;
      return;
    }
    if head.saturating_mul(2) < self.bin_buf.len() {
      return;
    }
    let remain = self.bin_buf.len() - head;
    self.bin_buf.copy_within(head.., 0);
    self.bin_buf.truncate(remain);
    self.copy_byte = self.copy_byte.saturating_add(remain);
    self.bin_head = 0;
  }

  /// Decodes binary records until the batch budget is reached.
  pub(super) fn decode_binary_batch(&mut self) -> PgResult<()> {
    if self.binary_trailer_done {
      return Ok(());
    }
    if !self.binary_header_done {
      match self.parse_binary_header() {
        Ok(true) => {}
        Ok(false) => return Ok(()),
        Err(diag) => {
          self.fail_deferred(diag);
          return Ok(());
        }
      }
    }
    let col_cnt = self.parser.col_ty().len();
    let mut pos = self.bin_head;
    let mut added: Vec<(DataRow, usize)> = Vec::new();
    let mut added_byte = 0_usize;
    let mut decode_diag = None;
    loop {
      if self.row_byte.saturating_add(added_byte) >= self.batch_byte
        || self.row_li.len().saturating_add(added.len()) >= self.row_cap
      {
        break;
      }
      let row_start = pos;
      let Some(header) = self.bin_buf.get(pos..pos.saturating_add(2)) else {
        break;
      };
      let Ok(raw_cnt) = <[u8; 2]>::try_from(header) else {
        break;
      };
      let field_cnt = i16::from_be_bytes(raw_cnt);
      if field_cnt == -1 {
        pos = pos.saturating_add(2);
        self.binary_trailer_done = true;
        break;
      }
      if field_cnt < 0 || field_cnt as usize != col_cnt {
        decode_diag = Some(pg_error(
          SQLSTATE_BAD_COPY,
          "binary COPY row has the wrong field count",
        ));
        break;
      }
      match self.decode_binary_row(pos, col_cnt) {
        Ok(Some((row, cursor))) => {
          let row_byte = decoded_row_byte(&row);
          let first = self.row_li.is_empty() && added.is_empty();
          let next_byte = self
            .row_byte
            .saturating_add(added_byte)
            .saturating_add(row_byte);
          let remaining = self.bin_buf.len().saturating_sub(cursor);
          let too_big = next_byte > self.batch_byte;
          let over_stage = next_byte.saturating_add(remaining) > self.raw_cap;
          if row_byte > self.raw_cap {
            self.reset_stream();
            return Err(cap_diag());
          }
          if !first && (too_big || over_stage) {
            pos = row_start;
            self.flush_requested = true;
            break;
          }
          added_byte = added_byte.saturating_add(row_byte);
          added.push((row, row_byte));
          pos = cursor;
          if first && (too_big || over_stage) {
            self.flush_requested = true;
            break;
          }
        }
        Ok(None) => break,
        Err(diag) => {
          decode_diag = Some(diag);
          break;
        }
      }
    }
    if pos > self.bin_head {
      self.bin_head = pos;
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

  /// Parses the optional extension bytes of the binary stream header.
  fn parse_binary_header(&mut self) -> PgResult<bool> {
    const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";
    const HEADER_LEN: usize = 19;
    if self.bin_buf.len().saturating_sub(self.bin_head) < HEADER_LEN {
      return Ok(false);
    }
    let start = self.bin_head;
    let Some(header) = self.bin_buf.get(start..start.saturating_add(HEADER_LEN)) else {
      return Ok(false);
    };
    if header.get(..SIGNATURE.len()) != Some(SIGNATURE) {
      return Err(pg_error(SQLSTATE_BAD_COPY, "invalid binary COPY header"));
    }
    let Some(flag_raw) = header
      .get(11..15)
      .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
    else {
      return Ok(false);
    };
    let Some(ext_raw) = header
      .get(15..19)
      .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
    else {
      return Ok(false);
    };
    let flag_word = u32::from_be_bytes(flag_raw);
    let ext_len = u32::from_be_bytes(ext_raw);
    // PostgreSQL clears the obsolete WITH OIDS bit and then rejects every
    // remaining critical flag in the high half. Bit 31 is critical too, so
    // the mask must not drop it.
    if flag_word & 0xFFFE_0000 != 0 {
      return Err(pg_error(
        SQLSTATE_BAD_COPY,
        "unrecognized critical flags in binary COPY header",
      ));
    }
    let header_byte = HEADER_LEN
      .checked_add(ext_len as usize)
      .filter(|&len| len <= self.raw_cap)
      .ok_or_else(cap_diag)?;
    let Some(available) = self.bin_buf.len().checked_sub(start) else {
      return Ok(false);
    };
    if available < header_byte {
      return Ok(false);
    }
    let header_end = start
      .checked_add(HEADER_LEN)
      .and_then(|end| end.checked_add(ext_len as usize))
      .ok_or_else(cap_diag)?;
    self.bin_head = header_end;
    self.compact_binary();
    self.binary_header_done = true;
    Ok(true)
  }

  /// Decodes one complete binary record starting at `start`.
  fn decode_binary_row(&self, start: usize, col_cnt: usize) -> PgResult<Option<(DataRow, usize)>> {
    let mut cursor = start.saturating_add(2);
    let mut raw_li: Vec<Option<&[u8]>> = Vec::with_capacity(col_cnt);
    for _ in 0..col_cnt {
      let Some(len_raw) = self.bin_buf.get(cursor..cursor.saturating_add(4)) else {
        return Ok(None);
      };
      let Ok(len_raw) = <[u8; 4]>::try_from(len_raw) else {
        return Ok(None);
      };
      let len = i32::from_be_bytes(len_raw);
      cursor = cursor.saturating_add(4);
      if len == -1 {
        raw_li.push(None);
        continue;
      }
      let len = usize::try_from(len)
        .map_err(|_| pg_error(SQLSTATE_BAD_COPY, "negative binary COPY field length"))?;
      let Some(raw) = self.bin_buf.get(cursor..cursor.saturating_add(len)) else {
        return Ok(None);
      };
      raw_li.push(Some(raw));
      cursor = cursor.saturating_add(len);
    }
    let mut decode = DecodeBuf::new();
    let mut row = Vec::with_capacity(col_cnt);
    for (raw, ty) in raw_li.into_iter().zip(self.parser.col_ty()) {
      let Some(raw) = raw else {
        row.push(OwnedDatum::Null);
        continue;
      };
      row.push(
        decode
          .decode_binary(*ty, raw)
          .map_err(|err| pg_error(SQLSTATE_BAD_COPY, err.to_string()))?
          .into_owned(),
      );
    }
    Ok(Some((row, cursor)))
  }
}
