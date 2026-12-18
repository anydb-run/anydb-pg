use super::*;

/// One streaming `COPY TO STDOUT` cursor.
pub(crate) struct CopyOutStream<B: KvClient> {
  exec: PhysExec<B>,
  config: CopyConfig,
  /// Binary `PGCOPY` header not yet merged into a chunk.
  header: Option<Vec<u8>>,
  /// Binary row-count trailer not yet emitted.
  trailer_sent: bool,
  /// Records of the most recent chunk not yet handed to the server.
  pending: VecDeque<Vec<u8>>,
  /// Records emitted so far, used for the `COPY <row_cnt>` completion tag.
  row_cnt: usize,
  /// Whether the next formatted record is the emitted header line.
  header_pending: bool,
  /// Whether this stream owns the autocommit transaction of the statement.
  pub(crate) owns_txn: bool,
  /// Session effect collector carrying the statement time zone.
  effect: Rc<RefCell<EvalEffect>>,
}

impl<B: KvClient> CopyOutStream<B> {
  /// Creates a stream over one formatted or raw scan.
  pub(crate) fn new(
    exec: PhysExec<B>,
    config: CopyConfig,
    owns_txn: bool,
    effect: Rc<RefCell<EvalEffect>>,
  ) -> Self {
    let header_pending = config.header && config.format != CopyFormat::Binary;
    let header = (config.format == CopyFormat::Binary).then(binary_header);
    Self {
      exec,
      config,
      header,
      trailer_sent: false,
      pending: VecDeque::new(),
      row_cnt: 0,
      header_pending,
      owns_txn,
      effect,
    }
  }

  /// Records emitted by the stream so far.
  pub(crate) const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Pulls the next framed record, or `None` once the stream ended.
  pub(crate) async fn next(
    &mut self,
    budget: anydb_base::TimeoutBudget,
    abort: &AbortToken,
    now_micro: i64,
  ) -> PgResult<Option<Vec<u8>>> {
    if let Some(record) = self.pending.pop_front() {
      return Ok(Some(record));
    }
    let mut ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(budget)
      .with_abort(abort.clone())
      .with_effect(Rc::clone(&self.effect));
    ctx.now_micro = now_micro;
    loop {
      let Some(chunk) = self.exec.next_chunk(&mut ctx).await.map_err(exec_diag)? else {
        if self.config.format == CopyFormat::Binary && !self.trailer_sent {
          self.trailer_sent = true;
          // A zero-row stream still needs its header before the trailer.
          let mut last = Vec::new();
          if let Some(header) = self.header.take() {
            last = header;
          }
          last.extend_from_slice(&(-1_i16).to_be_bytes());
          return Ok(Some(last));
        }
        return Ok(None);
      };
      if chunk.is_empty() {
        continue;
      }
      if self.config.format == CopyFormat::Binary {
        self.row_cnt = self.row_cnt.saturating_add(chunk.row_len());
        let frame = self.binary_frame(&chunk)?;
        self.pending.push_back(frame);
      } else {
        // One formatted chunk may hold several records. Text escapes embedded
        // newlines, while CSV keeps quoted newlines, so the split follows the
        // wire format.
        for row in 0..chunk.row_len() {
          for col in 0..chunk.col_len() {
            let Some(Datum::Text(payload)) = chunk.datum(row, col) else {
              continue;
            };
            for record in split_record_li(payload.as_bytes(), self.config.format, &self.config) {
              if self.header_pending {
                self.header_pending = false;
              } else {
                self.row_cnt = self.row_cnt.saturating_add(1);
              }
              self.pending.push_back(record);
            }
          }
        }
      }
      if let Some(record) = self.pending.pop_front() {
        return Ok(Some(record));
      }
    }
  }

  /// Encodes one chunk as PostgreSQL binary `COPY` frames.
  fn binary_frame(&mut self, chunk: &DataChunk) -> PgResult<Vec<u8>> {
    let mut frame = Vec::new();
    if let Some(header) = self.header.take() {
      frame = header;
    }
    let mut field_buf = Vec::with_capacity(64);
    for row in 0..chunk.row_len() {
      let ncol = i16::try_from(chunk.col_len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for col in 0..chunk.col_len() {
        // The column count already reached the wire, so a missing cell must
        // fail the statement instead of emitting a truncated frame.
        let cell = chunk.datum(row, col).ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_INTERNAL_ERROR,
            "COPY output chunk is missing a column",
          )
        })?;
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        field_buf.clear();
        encode_datum_binary(cell, &mut field_buf)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        let len = i32::try_from(field_buf.len())
          .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "COPY field exceeds i32"))?;
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&field_buf);
      }
    }
    Ok(frame)
  }
}

/// PostgreSQL binary `COPY` stream header.
fn binary_header() -> Vec<u8> {
  let mut buf = Vec::with_capacity(19);
  buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf
}
