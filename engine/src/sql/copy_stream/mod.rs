//! Incremental `COPY TO STDOUT` output and `COPY FROM STDIN` decoding.
//!
//! A `COPY TO` cursor pulls one input chunk per request and emits one framed
//! record at a time, so a large relation never materializes in memory. The
//! matching decoder turns each `CopyData` payload into typed rows as it
//! arrives, keeping only a partial record across messages.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::size_of,
};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{Datum, OwnedDatum, SqlDecimal, cpu::CpuMeter};
use anydb_exec::{CopyCfg, CopyFormat, CopyParser, DataChunk, DataRow, ExecContext, PhysExec};
use anydb_expr::EvalEffect;
use anydb_pg_proto::{DecodeBuf, PgResult, encode_datum_binary, pg_error};
use anydb_pg_sysview::GucWrite;
use anydb_plan::ir::CopyConfig;
use anydb_sql_dialect::PgDialect;
use hio::{Either, JoinHandle, select, time::sleep};
use hio_sync::{AbortSource, AbortToken, Notify};

use super::{
  exec_bridge::{PgQueryProvider, exec_diag},
  *,
};
use crate::sql::{diag::cpu_diag, dml_host::split_record_li};

mod codec;
mod decode;
mod out;
mod stream;

pub(crate) use out::CopyOutStream;
pub(crate) use stream::{
  CopyInCpu, CopyInMailbox, CopyInOutcome, CopyInRequest, CopyInSpec, CopyInStream,
  recv_copy_in_request,
};

/// Largest slice copied into the raw decoder buffer per append.
const COPY_IN_CHUNK_BYTE: usize = 64 * 1024;

/// Incremental record-boundary scanner state across inbound chunks.
struct RecordScan {
  /// Next unexamined byte in the raw buffer.
  pos: usize,
  /// A text backslash consumed the following byte.
  escape: bool,
  /// A CSV field is currently inside quotes.
  quoted: bool,
  /// A CSV closing quote was seen and the next byte is outside the field.
  after_quote: bool,
  /// A CSV field has not seen any byte yet.
  field_empty: bool,
  /// A CSV field started with a quote.
  was_quoted: bool,
  /// A CSV quote in doubled-quote mode needs its following byte.
  quote_pending: bool,
}

impl RecordScan {
  /// Starts scanning one record at `pos`.
  fn start(pos: usize) -> Self {
    Self {
      pos,
      escape: false,
      quoted: false,
      after_quote: false,
      field_empty: true,
      was_quoted: false,
      quote_pending: false,
    }
  }
}

/// Incremental decoder of one `COPY FROM STDIN` stream.
///
/// Decoded rows stay in a bounded batch and flush once the batch budget is
/// reached, so a large stream never stages its whole relation in memory.
pub(crate) struct CopyInDecoder {
  /// Persistent parse state; options and column types live here once.
  parser: CopyParser<'static>,
  /// Input format of the active stream.
  format: CopyFormat,
  /// CSV delimiter byte.
  delimiter: u8,
  /// CSV quote byte.
  quote: u8,
  /// CSV escape byte.
  escape: u8,
  /// Raw text/CSV buffer; consumed bytes before `tail_head` are compacted away.
  tail: Vec<u8>,
  /// Start of unparsed text/CSV bytes in `tail`.
  tail_head: usize,
  /// Incremental record-boundary scanner over `tail`.
  tail_scan: RecordScan,
  /// Raw binary buffer; consumed bytes before `bin_head` are compacted away.
  bin_buf: Vec<u8>,
  /// Start of unparsed binary bytes in `bin_buf`.
  bin_head: usize,
  binary_header_done: bool,
  /// Whether the binary `-1` trailer already ended the stream.
  binary_trailer_done: bool,
  /// Decoded rows waiting for the current batch budget.
  row_li: Vec<DataRow>,
  /// Estimated heap bytes retained by `row_li`.
  row_byte: usize,
  /// Combined raw and decoded staging ceiling, bounded by `work_mem`.
  raw_cap: usize,
  /// Pending batch byte budget.
  batch_byte: usize,
  /// Pending batch row ceiling.
  row_cap: usize,
  /// Whether the next drain must hand the pending rows to the worker so the
  /// raw buffer can accept the rest of a record.
  flush_requested: bool,
  /// Number of batches handed to the insert worker.
  batch_cnt: u64,
  /// Largest decoded byte count observed in one batch.
  max_batch_byte: usize,
  /// Largest row count observed in one batch.
  max_batch_row: usize,
  /// Largest combined decoded and raw byte count observed while decoding.
  max_buffer_byte: usize,
  /// Raw bytes examined by the incremental record scanner.
  scan_byte: usize,
  /// Bytes moved while compacting consumed raw buffers.
  copy_byte: usize,
  /// First deferred decode failure, reported when the peer finishes the stream.
  error: Option<Box<PgDiag>>,
  /// Live insert worker, created on the first decoded row.
  stream: Option<CopyInStream>,
  /// Whether the worker owns the autocommit transaction of this statement.
  owns_txn: bool,
  /// Cumulative CPU nanoseconds consumed by the COPY insert worker.
  worker_cpu_used: Rc<Cell<u64>>,
  /// Worker CPU nanoseconds already returned to the session meter.
  worker_cpu_reported: u64,
  /// Remaining statement meter handed to the worker when it starts.
  pending_worker_meter: Option<CpuMeter>,
}

/// Maps one executor decode failure to the `COPY` diagnostic.
fn bad_copy(err: anydb_exec::Error) -> Box<PgDiag> {
  pg_error(SQLSTATE_BAD_COPY, err.to_string())
}

/// Diagnostic of a `COPY FROM STDIN` record that outgrew `work_mem`.
fn cap_diag() -> Box<PgDiag> {
  pg_error("54000", "COPY FROM STDIN record exceeds work_mem")
}

/// Diagnostic of a binary stream carrying bytes after its `-1` trailer.
fn after_eof_diag() -> Box<PgDiag> {
  pg_error(SQLSTATE_BAD_COPY, "received copy data after EOF marker")
}

/// Estimated memory retained by one decoded row.
///
/// Only heap bytes owned by the datum count, so a large text, blob, vector or
/// array payload is bounded without running `Display` formatting.
pub(crate) fn decoded_row_byte(row: &DataRow) -> usize {
  row.iter().fold(
    row
      .len()
      .saturating_mul(size_of::<OwnedDatum>())
      .saturating_add(size_of::<Vec<OwnedDatum>>()),
    |acc, value| acc.saturating_add(datum_heap_byte(value)),
  )
}

fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(item_li) => item_li.len().saturating_mul(size_of::<f32>()),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}
