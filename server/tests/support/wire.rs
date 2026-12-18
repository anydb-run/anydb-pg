//! Frame builders and assertions shared by the wire-level tests.

use core::str::from_utf8;
use std::{io, time::Duration};

use anydb_base::Oid;
use anydb_pg_proto::{
  BeMessage, BindMessage, CloseMessage, DescribeMessage, ErrorResponse, ExecuteMessage, FeMessage,
  ParseMessage, StatementOrPortal,
};
use hio::time::timeout;

use super::client::{Client, Frame};

/// Returns the transaction status byte of a `ReadyForQuery` body.
pub fn tx_status(frame: &Frame) -> u8 {
  assert_eq!(frame.tag(), b'Z');
  frame.body()[0]
}

/// Returns the command tag of a `CommandComplete` body.
pub fn command_tag(frame: &Frame) -> &str {
  assert_eq!(frame.tag(), b'C');
  from_utf8(&frame.body()[..frame.body().len() - 1]).expect("tag UTF-8")
}

/// Asserts one row value of a `DataRow`.
pub fn row_value(frame: &Frame) -> &str {
  assert_eq!(frame.tag(), b'D');
  let body = frame.body();
  let len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]);
  from_utf8(&body[6..6 + len as usize]).expect("value UTF-8")
}

/// Builds one extended-protocol message.
pub fn fe(message: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  message.encode(&mut raw).expect("encode");
  raw
}

/// Builds a prepared-statement `Parse` frame.
pub fn parse_frame(name: &str, sql: &str, oid_li: &[Oid]) -> Vec<u8> {
  fe(&FeMessage::Parse(
    ParseMessage {
      statement: name,
      query: sql,
      param_oid_li: oid_li.to_vec().into(),
    }
    .into(),
  ))
}

/// Builds a `Bind` frame.
pub fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
  fe(&FeMessage::Bind(
    BindMessage {
      portal,
      statement: stmt,
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  ))
}

/// Builds a `Describe` frame.
pub fn describe_frame(target: StatementOrPortal, name: &str) -> Vec<u8> {
  fe(&FeMessage::Describe(DescribeMessage { target, name }))
}

/// Builds an `Execute` frame.
pub fn execute_frame(portal: &str, max_row: u32) -> Vec<u8> {
  fe(&FeMessage::Execute(ExecuteMessage { portal, max_row }))
}

/// Builds a `Sync` frame.
pub fn sync_frame() -> Vec<u8> {
  fe(&FeMessage::Sync)
}

/// Builds a `Close` frame.
pub fn close_frame(target: StatementOrPortal, name: &str) -> Vec<u8> {
  fe(&FeMessage::Close(CloseMessage { target, name }))
}

/// Builds a `Flush` frame.
pub fn flush_frame() -> Vec<u8> {
  fe(&FeMessage::Flush)
}

/// Reads one frame and asserts its tag.
pub async fn expect_tag(client: &mut Client, tag: u8) -> Frame {
  let frame = client.frame().await.expect("frame");
  assert_eq!(frame.tag(), tag, "unexpected frame tag");
  frame
}

/// Reads one `ReadyForQuery` and returns its transaction status.
pub async fn expect_ready(client: &mut Client) -> u8 {
  let frame = expect_tag(client, b'Z').await;
  frame.body()[0]
}

/// Reads a `RowDescription` and returns its column count.
pub async fn expect_row_description(client: &mut Client) -> usize {
  let frame = expect_tag(client, b'T').await;
  let body = frame.body();
  i16::from_be_bytes([body[0], body[1]]) as usize
}

/// Reads a `CommandComplete` and returns its tag.
pub async fn expect_command(client: &mut Client) -> String {
  let frame = expect_tag(client, b'C').await;
  command_tag(&frame).to_owned()
}

/// Reads a `DataRow` and returns its first value.
pub async fn expect_value(client: &mut Client) -> String {
  let frame = expect_tag(client, b'D').await;
  row_value(&frame).to_owned()
}

/// Waits for one frame with a deadline.
pub async fn frame_timeout(client: &mut Client, dur: Duration) -> io::Result<Frame> {
  match timeout(dur, client.frame()).await {
    Ok(frame) => frame,
    Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "frame timeout")),
  }
}

/// Asserts that `frame` is an `ErrorResponse` with `sqlstate`.
pub fn assert_sqlstate(frame: &Frame, sqlstate: &str) {
  let BeMessage::ErrorResponse(response) = frame.be() else {
    panic!("expected an ErrorResponse, got tag {:#04x}", frame.tag());
  };
  assert_eq!(response.sqlstate.as_str(), sqlstate);
}

/// Extracts an `ErrorResponse` or panics.
pub fn error_response(frame: &Frame) -> ErrorResponse<'_> {
  match frame.be() {
    BeMessage::ErrorResponse(response) => *response,
    other => panic!("expected an ErrorResponse, got {other:?}"),
  }
}
