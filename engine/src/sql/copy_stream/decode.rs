use super::*;

impl CopyInDecoder {
  /// Creates a decoder for one target column list and budget.
  ///
  /// `work_mem` bounds both the partial raw record and one decoded batch, so a
  /// large stream flows through bounded batches instead of being rejected.
  pub(crate) fn new(spec: CopyInSpec, work_mem: usize, owns_txn: bool) -> Self {
    let CopyInSpec { col_ty_li, config } = spec;
    let format = config.format;
    let delimiter = config.delimiter;
    let quote = config.quote;
    let escape = config.escape;
    let raw_cap = work_mem.max(1);
    Self {
      parser: CopyParser::owned(config, col_ty_li),
      format,
      delimiter,
      quote,
      escape,
      tail: Vec::new(),
      tail_head: 0,
      tail_scan: RecordScan::start(0),
      bin_buf: Vec::new(),
      bin_head: 0,
      binary_header_done: false,
      binary_trailer_done: false,
      row_li: Vec::new(),
      row_byte: 0,
      raw_cap,
      batch_byte: raw_cap.min(CopyCfg::BATCH_BYTE),
      row_cap: CopyCfg::BATCH_ROW_CNT,
      flush_requested: false,
      batch_cnt: 0,
      max_batch_byte: 0,
      max_batch_row: 0,
      max_buffer_byte: 0,
      scan_byte: 0,
      copy_byte: 0,
      error: None,
      stream: None,
      owns_txn,
      worker_cpu_used: Rc::new(Cell::new(0)),
      worker_cpu_reported: 0,
      pending_worker_meter: None,
    }
  }

  /// Whether an insert worker was already started.
  pub(crate) fn has_stream(&self) -> bool {
    self.stream.is_some()
  }

  /// Mutable access to the live insert worker.
  pub(crate) fn stream_mut(&mut self) -> Option<&mut CopyInStream> {
    self.stream.as_mut()
  }

  /// Installs the live insert worker.
  pub(crate) fn set_stream(&mut self, stream: CopyInStream) {
    self.stream = Some(stream);
  }

  /// Takes the live insert worker out.
  pub(crate) fn take_stream(&mut self) -> Option<CopyInStream> {
    self.stream.take()
  }

  /// Shares the cumulative worker CPU counter of this stream.
  pub(crate) fn worker_cpu_rc(&self) -> Rc<Cell<u64>> {
    Rc::clone(&self.worker_cpu_used)
  }

  /// Primes the statement meter a not-yet-started worker will inherit.
  pub(crate) fn prime_worker_meter(&mut self, meter: CpuMeter) {
    if self.stream.is_none() {
      self.pending_worker_meter = Some(meter);
    }
  }

  /// Takes the primed worker meter when the worker starts.
  pub(crate) fn take_worker_meter(&mut self) -> Option<CpuMeter> {
    self.pending_worker_meter.take()
  }

  /// Returns worker CPU nanoseconds not yet reported to the session meter.
  pub(crate) fn take_worker_cpu_ns(&mut self) -> u64 {
    let used = self.worker_cpu_used.get();
    let delta = used.saturating_sub(self.worker_cpu_reported);
    self.worker_cpu_reported = used;
    delta
  }

  /// Whether the current stream owns an autocommit transaction.
  pub(crate) const fn owns_txn(&self) -> bool {
    self.owns_txn
  }

  /// `(batch count, max batch bytes, max batch rows, max staged bytes)`.
  pub(crate) const fn batch_report(&self) -> (u64, usize, usize, usize) {
    (
      self.batch_cnt,
      self.max_batch_byte,
      self.max_batch_row,
      self.max_buffer_byte,
    )
  }

  /// `(raw scan bytes, buffer compaction copy bytes)` accumulated so far.
  pub(crate) const fn decode_cost(&self) -> (usize, usize) {
    (self.scan_byte, self.copy_byte)
  }

  /// Unparsed raw bytes currently retained by the active format buffer.
  pub(super) fn raw_len(&self) -> usize {
    if self.format == CopyFormat::Binary {
      self.bin_buf.len().saturating_sub(self.bin_head)
    } else {
      self.tail.len().saturating_sub(self.tail_head)
    }
  }

  /// Records one batch handed to the insert worker.
  pub(super) fn observe_batch(&mut self, row_cnt: usize, byte: usize) {
    self.batch_cnt = self.batch_cnt.saturating_add(1);
    self.max_batch_byte = self.max_batch_byte.max(byte);
    self.max_batch_row = self.max_batch_row.max(row_cnt);
  }

  /// Records the current combined raw and decoded staging footprint.
  pub(super) fn observe_buffer(&mut self) {
    let raw_len = self.raw_len();
    self.max_buffer_byte = self
      .max_buffer_byte
      .max(self.row_byte.saturating_add(raw_len));
  }

  /// Consumes as much of `data` as the current batch and raw buffer allow.
  ///
  /// Returns the number of bytes consumed. A decode failure is deferred to
  /// [`Self::take_pending`], matching the wire protocol behavior; a single
  /// record larger than `work_mem` fails the stream immediately. A record
  /// larger than the batch target but within `work_mem` becomes its own batch.
  pub(crate) fn push_data(&mut self, data: &[u8]) -> PgResult<usize> {
    if self.error.is_some() {
      return Ok(data.len());
    }
    if self.binary_trailer_done {
      if self.raw_len() > 0 || !data.is_empty() {
        self.fail_deferred(after_eof_diag());
      }
      return Ok(data.len());
    }
    if self.pending_full() {
      return Ok(0);
    }
    self.decode_pending()?;
    if self.error.is_some() {
      return Ok(data.len());
    }
    if self.pending_full() {
      return Ok(0);
    }
    if data.is_empty() {
      return Ok(0);
    }
    let raw_len = if self.format == CopyFormat::Binary {
      self.bin_buf.len().saturating_sub(self.bin_head)
    } else {
      self.tail.len().saturating_sub(self.tail_head)
    };
    // One combined budget covers the raw tail and the decoded pending rows.
    let room = self
      .raw_cap
      .saturating_sub(self.row_byte.saturating_add(raw_len));
    if room == 0 {
      if !self.row_li.is_empty() {
        self.flush_requested = true;
        return Ok(0);
      }
      self.reset_stream();
      return Err(cap_diag());
    }
    let take = data.len().min(room).min(COPY_IN_CHUNK_BYTE);
    let Some(chunk) = data.get(..take) else {
      return Ok(0);
    };
    if self.format == CopyFormat::Binary {
      self.bin_buf.extend_from_slice(chunk);
    } else {
      self.tail.extend_from_slice(chunk);
    }
    self.decode_pending()?;
    self.observe_buffer();
    if self.error.is_some() {
      return Ok(data.len());
    }
    Ok(take)
  }

  /// Decodes more buffered records into the current batch.
  pub(crate) fn decode_more(&mut self) -> PgResult<()> {
    let result = self.decode_pending();
    self.observe_buffer();
    result
  }

  /// Takes one full batch, if the pending rows reached a budget ceiling.
  pub(crate) fn take_batch(&mut self) -> Option<Vec<DataRow>> {
    if self.error.is_some() || (!self.pending_full() && !self.flush_requested) {
      return None;
    }
    self.flush_requested = false;
    let byte = self.row_byte;
    let row_li = take(&mut self.row_li);
    self.row_byte = 0;
    self.observe_batch(row_li.len(), byte);
    Some(row_li)
  }

  /// Takes the remaining pending rows when the peer finished the stream.
  pub(crate) fn take_pending(&mut self) -> PgResult<Vec<DataRow>> {
    if let Some(diag) = self.error.take() {
      self.clear_staging();
      return Err(diag);
    }
    let byte = self.row_byte;
    self.row_byte = 0;
    self.flush_requested = false;
    let row_li = take(&mut self.row_li);
    if !row_li.is_empty() {
      self.observe_batch(row_li.len(), byte);
    }
    Ok(row_li)
  }

  /// Finalizes the raw tail after every decoded batch was delivered.
  pub(crate) fn take_final_row_li(&mut self) -> PgResult<Vec<DataRow>> {
    if self.format == CopyFormat::Binary {
      if self.binary_trailer_done && self.bin_buf.len() > self.bin_head {
        self.bin_buf.clear();
        self.bin_head = 0;
        return Err(after_eof_diag());
      }
      if self.bin_buf.len() > self.bin_head {
        self.bin_buf.clear();
        self.bin_head = 0;
        return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY row"));
      }
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut byte = 0_usize;
    let mut pos = self.tail_head;
    while let Some(row) = self
      .parser
      .next_row_final(&self.tail, &mut pos)
      .map_err(bad_copy)?
    {
      let row_byte = decoded_row_byte(&row);
      byte = byte.saturating_add(row_byte);
      if row_byte > self.raw_cap || byte > self.raw_cap {
        self.tail.clear();
        self.tail_head = 0;
        self.tail_scan = RecordScan::start(0);
        return Err(cap_diag());
      }
      out.push(row);
    }
    self.tail.clear();
    self.tail_head = 0;
    self.tail_scan = RecordScan::start(0);
    if !out.is_empty() {
      self.observe_batch(out.len(), byte);
    }
    Ok(out)
  }

  /// Whether the pending rows reached the batch budget.
  pub(super) fn pending_full(&self) -> bool {
    !self.row_li.is_empty()
      && (self.row_byte >= self.batch_byte || self.row_li.len() >= self.row_cap)
  }

  /// Decodes buffered records into the pending batch.
  pub(super) fn decode_pending(&mut self) -> PgResult<()> {
    if self.error.is_some() || self.pending_full() || self.flush_requested {
      return Ok(());
    }
    if self.format == CopyFormat::Binary {
      self.decode_binary_batch()
    } else {
      self.decode_text_batch()
    }
  }

  /// Records one deferred decode failure and drops staged buffers.
  pub(super) fn fail_deferred(&mut self, diag: Box<PgDiag>) {
    self.error = Some(diag);
    self.clear_staging();
  }

  /// Drops the inbound buffers of a rejected stream.
  pub(super) fn reset_stream(&mut self) {
    self.clear_staging();
    self.binary_header_done = false;
    self.binary_trailer_done = false;
  }

  /// Drops every decoded and raw staging buffer.
  pub(super) fn clear_staging(&mut self) {
    self.tail.clear();
    self.tail_head = 0;
    self.tail_scan = RecordScan::start(0);
    self.bin_buf.clear();
    self.bin_head = 0;
    self.binary_trailer_done = false;
    self.row_li.clear();
    self.row_byte = 0;
    self.flush_requested = false;
  }
}
