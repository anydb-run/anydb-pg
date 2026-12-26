use anydb_plan::ir::CopyFormat;

use super::*;

/// One streaming `COPY TO STDOUT` cursor.
pub(crate) struct CopyOutStream<B: KvStore + Clone + 'static> {
  exec: PhysExec<B>,
  binary: bool,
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

impl<B: KvStore + Clone + 'static> CopyOutStream<B> {
  /// Creates a stream over one formatted or raw scan.
  pub(crate) fn new(
    exec: PhysExec<B>,
    config: &CopyConfig,
    owns_txn: bool,
    effect: Rc<RefCell<EvalEffect>>,
  ) -> Self {
    let binary = config.format == CopyFormat::Binary;
    let header_pending = config.header && !binary;
    let header = binary.then(|| {
      let mut buf = Vec::with_capacity(PG_COPY_HEADER_LEN);
      BinaryWriter::write_header(&mut buf);
      buf
    });
    Self {
      exec,
      binary,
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
        if self.binary && !self.trailer_sent {
          self.trailer_sent = true;
          // A zero-row stream still needs its header before the trailer.
          let mut last = self.header.take().unwrap_or_default();
          BinaryWriter::write_trailer(&mut last);
          return Ok(Some(last));
        }
        return Ok(None);
      };
      if chunk.is_empty() {
        continue;
      }
      if self.binary {
        self.row_cnt = self.row_cnt.saturating_add(chunk.row_len());
        return self.binary_frame(&chunk).map(Some);
      }
      // CopyToExec emits exactly one formatted frame per row, including the header.
      self.pending.reserve(chunk.row_len());
      for row in 0..chunk.row_len() {
        let Some(Datum::Text(payload)) = chunk.datum(row, 0) else {
          return Err(pg_error(SQLSTATE_BAD_COPY, "expected a formatted COPY row"));
        };
        if self.header_pending {
          self.header_pending = false;
        } else {
          self.row_cnt = self.row_cnt.saturating_add(1);
        }
        self.pending.push_back(payload.as_bytes().to_vec());
      }
      if let Some(record) = self.pending.pop_front() {
        return Ok(Some(record));
      }
    }
  }

  /// Encodes one chunk as PostgreSQL binary `COPY` frames.
  fn binary_frame(&mut self, chunk: &DataChunk) -> PgResult<Vec<u8>> {
    let mut frame = self.header.take().unwrap_or_default();
    let mut field_buf = Vec::with_capacity(64);
    let mut span_li = Vec::with_capacity(chunk.col_len());
    for row in 0..chunk.row_len() {
      field_buf.clear();
      span_li.clear();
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
          span_li.push(None);
          continue;
        }
        let start = field_buf.len();
        encode_datum_binary(cell, &mut field_buf)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        span_li.push(Some((start, field_buf.len())));
      }
      let row_slices: Vec<Option<&[u8]>> = span_li
        .iter()
        .copied()
        .map(|span| span.and_then(|(start, end)| field_buf.get(start..end)))
        .collect();
      BinaryWriter::write_row(&mut frame, &row_slices)
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
    }
    Ok(frame)
  }
}
