//! Simple-query batching, extended-query pipelines and diagnostic encoding.

use anydb_pg_proto::FeMessage;
use anydb_pg_server::Server;
use support::{
  BIG_ROW_CNT, PASSWORD, USER,
  auth::MockAuth,
  big_row,
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  wire::{
    error_response, expect_command, expect_ready, expect_row_description, expect_tag, expect_value,
    tx_status,
  },
};

use crate::support;

mod extended;
mod wire_meter;

#[hio::test]
async fn wide_row_set_streams_past_the_flush_threshold() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SELECT BIGROWS").await.expect("query");
    assert_eq!(expect_row_description(&mut client).await, 1);
    // Every row must arrive intact and in order across the intermediate
    // threshold flushes; a dropped pending block would shift or truncate here.
    for idx in 0..BIG_ROW_CNT {
      assert_eq!(expect_value(&mut client).await, big_row(idx));
    }
    assert_eq!(
      expect_command(&mut client).await,
      format!("SELECT {BIG_ROW_CNT}")
    );
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn multi_statement_stops_on_error_and_encodes_field_li() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    client
      .query("SELECT 1; SELECT error_fields; SELECT 1")
      .await
      .expect("query");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");

    let frame = expect_tag(&mut client, b'E').await;
    let error = error_response(&frame);
    assert_eq!(error.severity.as_str(), "ERROR");
    assert_eq!(error.sqlstate.as_str(), "42P01");
    assert_eq!(error.message, "relation \"missing\" does not exist");
    assert_eq!(error.detail, Some("the table was dropped"));
    assert_eq!(error.hint, Some("create the table first"));
    assert_eq!(error.position, Some(18));
    assert_eq!(error.schema, Some("public"));
    assert_eq!(error.table, Some("missing"));
    assert_eq!(error.column, Some("id"));
    assert_eq!(error.data_type, Some("int4"));
    assert_eq!(error.constraint, Some("missing_pkey"));

    let ready = expect_tag(&mut client, b'Z').await;
    assert_eq!(tx_status(&ready), b'I');

    // The batch stopped: the second `SELECT 1` was never executed.
    client.query("SELECT 1").await.expect("query");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn later_lexer_error_stops_the_batch_before_earlier_statements() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SELECT 1; SELECT 'unterminated")
      .await
      .expect("query");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "42601");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SELECT 1").await.expect("query");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn invalid_utf8_simple_query_reports_error_and_ready() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    // A simple-query frame whose payload is not valid UTF-8.
    let mut raw = vec![b'Q'];
    raw.extend_from_slice(&6_u32.to_be_bytes());
    raw.extend_from_slice(&[0xff, 0x00]);
    client.write(&raw).await.expect("invalid query frame");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "22P02");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // The failed simple query leaves the wire mode idle, so the next query is
    // served normally instead of being discarded until a Sync.
    client.query("SELECT 1").await.expect("select after error");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}
