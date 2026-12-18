//! Encoding of backend messages and PostgreSQL diagnostics.
//!
//! `pg/proto` owns the byte layout, so this module only chooses the message and
//! forwards every `PgDiag` field into the matching `ErrorResponse` slot. The
//! message is encoded straight into the channel's pooled write block, where its
//! length field is patched in place.

use std::borrow::Cow;

use anydb_pg_err::PgDiag;
use anydb_pg_net::{Conn, Frame};
use anydb_pg_proto::{
  AuthKind, BeMessage, CopyOutStart, CopyResponse, DataRowFieldList, ErrorResponse, ExecOutput,
  FeMessage, FieldDescription, RowBatch, Severity, SqlState, TransactionStatus,
};

use crate::error::Result;

/// Reads one frame into `dst`, reusing its allocation across frames.
pub async fn read_payload_into(conn: &mut Conn, dst: &mut Vec<u8>) -> Result<Option<u8>> {
  let frame = conn.read_frame().await?;
  Ok(copy_frame_into(frame, dst))
}

/// Completes one ready read into `dst`, reusing its allocation across frames.
pub async fn read_payload_ready_into(conn: &mut Conn, dst: &mut Vec<u8>) -> Result<Option<u8>> {
  let frame = conn.read_frame_ready().await?;
  Ok(copy_frame_into(frame, dst))
}

/// Copies a borrowed frame's body into `dst`, returning its tag byte.
#[inline]
fn copy_frame_into(frame: Option<Frame<'_>>, dst: &mut Vec<u8>) -> Option<u8> {
  frame.map(|frame| {
    dst.clear();
    dst.extend_from_slice(frame.body);
    frame.tag
  })
}

/// Decodes one frontend message from its tag byte and borrowed body slice.
#[inline]
pub fn parse_fe_body<'a>(tag: u8, body: &'a [u8], auth: AuthKind) -> Result<FeMessage<'a>> {
  Ok(FeMessage::parse_body(tag, body, auth)?)
}

/// Queues one backend message straight into the pooled write block.
pub fn send_be(conn: &mut Conn, message: &BeMessage<'_>) -> Result<()> {
  conn.stream.push_message(message)?;
  Ok(())
}

/// Sends a full v3 `ErrorResponse` built from a `PgDiag`.
pub fn send_diag(conn: &mut Conn, diag: &PgDiag, severity: Severity) -> Result<()> {
  let response = ErrorResponse {
    severity,
    sqlstate: SqlState::parse(diag.sqlstate).unwrap_or(SqlState::INTERNAL_ERROR),
    message: &diag.message,
    detail: diag.detail.as_deref(),
    hint: diag.hint.as_deref(),
    position: diag.position,
    internal_position: None,
    internal_query: None,
    where_ctx: None,
    schema: diag.schema.as_deref(),
    table: diag.table.as_deref(),
    column: diag.column.as_deref(),
    data_type: diag.datatype.as_deref(),
    constraint: diag.constraint.as_deref(),
    file: None,
    line: None,
    routine: None,
  };
  send_be(conn, &BeMessage::ErrorResponse(Box::new(response)))
}

/// Sends an `ERROR` diagnostic.
#[inline]
pub fn send_error(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  send_diag(conn, diag, Severity::Error)
}

/// Sends `CommandComplete` with a tag borrowed from the caller.
#[inline]
pub fn send_command(conn: &mut Conn, tag: &str) -> Result<()> {
  send_be(conn, &BeMessage::CommandComplete { tag })
}

/// Sends `ReadyForQuery` for a transaction state.
#[inline]
pub fn send_ready(conn: &mut Conn, status: TransactionStatus) -> Result<()> {
  send_be(conn, &BeMessage::ReadyForQuery { status })
}

/// Sends one `ParameterStatus` pair.
#[inline]
pub fn send_parameter(conn: &mut Conn, name: &str, value: &str) -> Result<()> {
  send_be(conn, &BeMessage::ParameterStatus { name, value })
}

/// Sends a row description.
pub fn send_row_description(conn: &mut Conn, field_li: &[FieldDescription<'_>]) -> Result<()> {
  send_be(conn, &BeMessage::RowDescription(Cow::Borrowed(field_li)))
}

/// Sends every row of one batch.
pub fn send_row_list(conn: &mut Conn, row_li: &[DataRowFieldList<'_>]) -> Result<()> {
  for row in row_li {
    send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
  }
  Ok(())
}

/// Streams one row list, flushing whenever the queued batch crosses the
/// transport threshold.
///
/// A wide row set therefore never waits for every `DataRow` frame before the
/// first bytes leave the core: the pending write block is capped at roughly
/// [`anydb_pg_net::StreamCfg::flush_threshold`] instead of the whole result.
pub async fn send_row_stream(conn: &mut Conn, row_li: &[DataRowFieldList<'_>]) -> Result<()> {
  let threshold = conn.stream.cfg().flush_threshold;
  for row in row_li {
    send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
    if conn.stream.pending_out() >= threshold {
      conn.flush().await?;
    }
  }
  Ok(())
}

/// Sends one row set without its `RowDescription`, used by extended-query `Execute`.
pub async fn send_row_batch_body(conn: &mut Conn, batch: &RowBatch<'_>) -> Result<bool> {
  send_row_stream(conn, &batch.row_li).await?;
  if batch.suspended {
    send_be(conn, &BeMessage::PortalSuspended)?;
  } else {
    send_command(conn, &batch.cmd_tag)?;
  }
  Ok(batch.suspended)
}

/// Sends one row set and reports whether its portal is still suspended.
pub async fn send_row_batch(conn: &mut Conn, batch: &RowBatch<'_>) -> Result<bool> {
  send_row_description(conn, &batch.col_li)?;
  send_row_batch_body(conn, batch).await
}

/// Sends the header of one `COPY ... TO STDOUT` stream.
pub fn send_copy_out_start(conn: &mut Conn, start: &CopyOutStart<'_>) -> Result<()> {
  send_be(
    conn,
    &BeMessage::CopyOutResponse(CopyResponse {
      binary: start.binary,
      column_format_li: Cow::Borrowed(start.col_format_li.as_ref()),
    }),
  )
}

/// Ends one `COPY ... TO STDOUT` stream with `CopyDone` and its tag.
pub fn send_copy_out_end(conn: &mut Conn, tag: &str) -> Result<()> {
  send_be(conn, &BeMessage::CopyDone)?;
  send_command(conn, tag)
}

async fn send_output_with_mode(
  conn: &mut Conn,
  out: &ExecOutput<'_>,
  include_row_desc: bool,
) -> Result<bool> {
  match out {
    ExecOutput::RowSet(batch) => {
      if include_row_desc {
        send_row_batch(conn, batch).await
      } else {
        send_row_batch_body(conn, batch).await
      }
    }
    ExecOutput::Command { cmd_tag } => {
      if cmd_tag.is_empty() {
        // An empty statement produces `EmptyQueryResponse`, never an empty
        // `CommandComplete` tag.
        send_be(conn, &BeMessage::EmptyQueryResponse)?;
      } else {
        send_command(conn, cmd_tag)?;
      }
      Ok(false)
    }
    ExecOutput::CopyIn {
      binary,
      col_format_li,
    } => {
      send_be(
        conn,
        &BeMessage::CopyInResponse(CopyResponse {
          binary: *binary,
          column_format_li: Cow::Borrowed(col_format_li.as_ref()),
        }),
      )?;
      Ok(false)
    }
    ExecOutput::CopyOut(start) => {
      send_copy_out_start(conn, start)?;
      Ok(false)
    }
  }
}

/// Sends one simple-query executor output.
pub async fn send_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, true).await
}

/// Sends one extended-query `Execute` output without repeating `RowDescription`.
pub async fn send_extended_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, false).await
}

/// Sends the `NoData` response used after describing a statement without rows.
#[inline]
pub fn send_no_data(conn: &mut Conn) -> Result<()> {
  send_be(conn, &BeMessage::NoData)
}
