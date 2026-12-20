//! Wire-level tests for chunk-streaming simple queries and mid-stream errors.

use crate::support;

use core::cell::Cell;
use std::{borrow::Cow, rc::Rc};

use anydb_base::{
  Oid, SqlType, TimeoutBudget, TimeoutCfg, Tso, cpu::CpuMeter,
};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_err::SQLSTATE_OUT_OF_MEMORY;
use anydb_pg_proto::{
  BindReq, CopyOutStep, DataRowFieldList, ExecOutput, FeMessage, FieldDescription, FormatCode,
  GucDelta, NotificationItem, PgResult, SimpleStreamChunk, SimpleStreamStart, SqlSessionSpi,
  StmtDescription, TransactionStatus, pg_error,
};
use anydb_pg_server::{Incoming, Server, SessionOpenSpi, WireCpuSpi};
use hio::sync::{AbortSource, AbortToken};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockRepl,
  wire::{error_response, expect_command, expect_ready, expect_row_description, expect_tag, expect_value},
};

struct StreamOpen {
  total_chunk: usize,
  fail_at_chunk: Option<usize>,
  aborted: Rc<Cell<bool>>,
}

impl SessionOpenSpi for StreamOpen {
  type Session = StreamSession;
  type Repl = MockRepl;

  async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
    Ok(StreamSession::new(
      self.total_chunk,
      self.fail_at_chunk,
      Rc::clone(&self.aborted),
    ))
  }

  async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

struct StreamSession {
  row_buf: Vec<Vec<u8>>,
  next_idx: usize,
  total_chunk: usize,
  fail_at_chunk: Option<usize>,
  aborted: Rc<Cell<bool>>,
}

impl StreamSession {
  fn new(total_chunk: usize, fail_at_chunk: Option<usize>, aborted: Rc<Cell<bool>>) -> Self {
    Self {
      row_buf: Vec::new(),
      next_idx: 0,
      total_chunk,
      fail_at_chunk,
      aborted,
    }
  }

  fn fill_chunk(&mut self, chunk_idx: usize) -> Vec<DataRowFieldList<'_>> {
    self.row_buf.clear();
    for i in 0..4 {
      let val = format!("chunk-{chunk_idx}-row-{i}");
      self.row_buf.push(val.into_bytes());
    }
    self
      .row_buf
      .iter()
      .map(|raw| Cow::Owned(vec![Some(raw.as_slice())]))
      .collect()
  }
}

impl SqlSessionSpi for StreamSession {
  fn txn_status(&self) -> TransactionStatus {
    TransactionStatus::Idle
  }

  fn can_dehydrate(&self) -> bool {
    true
  }

  fn is_terminated(&self) -> bool {
    false
  }

  fn admitted_at(&self) -> Tso {
    Tso::ZERO
  }

  async fn execute_simple<'s>(
    &'s mut self,
    _sql: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Ok(vec![ExecOutput::Command {
      cmd_tag: Cow::Borrowed("SELECT 0"),
    }])
  }

  async fn execute_simple_stream<'s>(
    &'s mut self,
    _sql: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<SimpleStreamStart<'s>> {
    self.next_idx = 1;
    let col_li = vec![FieldDescription::new("v", SqlType::Text, FormatCode::Text)];
    let first_row_li = self.fill_chunk(0);
    Ok(SimpleStreamStart::Streaming {
      col_li,
      first_row_li,
    })
  }

  async fn next_simple_chunk<'s>(
    &'s mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<SimpleStreamChunk<'s>> {
    let idx = self.next_idx;
    if self.fail_at_chunk == Some(idx) {
      return Err(pg_error(SQLSTATE_OUT_OF_MEMORY, "mid-stream failure"));
    }
    self.next_idx = idx.saturating_add(1);
    let total_chunk = self.total_chunk;
    if idx + 1 >= total_chunk {
      let row_li = self.fill_chunk(idx);
      let tag = format!("SELECT {}", total_chunk * 4);
      return Ok(SimpleStreamChunk::End {
        row_li,
        cmd_tag: Cow::Owned(tag),
      });
    }
    let row_li = self.fill_chunk(idx);
    Ok(SimpleStreamChunk::Rows(row_li))
  }

  async fn abort_simple_stream(&mut self) {
    self.aborted.set(true);
  }

  async fn begin_simple_batch(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn end_simple_batch(&mut self, _: bool) -> PgResult<()> {
    Ok(())
  }
  async fn sync(&mut self, _: bool) -> PgResult<()> {
    Ok(())
  }
  async fn parse(&mut self, _: &str, _: &str, _: &[Oid], _: TimeoutBudget, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn bind(&mut self, _: BindReq<'_>) -> PgResult<()> {
    Ok(())
  }
  async fn describe_stmt<'s>(&'s self, _: &str) -> PgResult<StmtDescription<'s>> {
    Err(pg_error("26000", "unknown statement"))
  }
  async fn describe_portal<'s>(&'s self, _: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    Err(pg_error("34000", "unknown portal"))
  }
  async fn execute_portal<'s>(&'s mut self, _: &str, _: u32, _: TimeoutBudget, _: &AbortToken) -> PgResult<ExecOutput<'s>> {
    Err(pg_error("34000", "unknown portal"))
  }
  async fn next_copy_out(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<CopyOutStep> {
    Ok(CopyOutStep::Done(String::from("COPY 0")))
  }
  async fn copy_in_data(&mut self, _: &[u8], _: TimeoutBudget, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn copy_in_finish(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<u64> {
    Ok(0)
  }
  async fn copy_in_abort(&mut self) -> PgResult<()> {
    Ok(())
  }
  async fn wait_notification(&mut self, abort: &AbortToken) {
    abort.aborted().await;
  }
  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    Vec::new()
  }
  fn has_listen(&self) -> bool {
    false
  }
  fn set_backend_pid(&mut self, _: u32) {}
  async fn close_stmt(&mut self, _: &str) -> PgResult<()> {
    Ok(())
  }
  async fn close_portal(&mut self, _: &str) -> PgResult<()> {
    Ok(())
  }
  async fn set_guc(&mut self, _: &str, _: &str) -> PgResult<()> {
    Ok(())
  }
  fn get_guc(&self, _: &str) -> Option<Cow<'_, str>> {
    None
  }
  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg::default()
  }
  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    Ok(())
  }
  async fn mark_failed(&mut self) -> PgResult<()> {
    Ok(())
  }
  fn guc_delta(&self) -> GucDelta {
    GucDelta::default()
  }
  async fn restore_guc_delta(&mut self, _: &GucDelta) -> PgResult<()> {
    Ok(())
  }
}

impl WireCpuSpi for StreamSession {
  async fn begin_wire_meter(&mut self) -> PgResult<CpuMeter> {
    Ok(CpuMeter::new(None))
  }
  fn finish_wire_meter(&mut self, _meter: CpuMeter) -> bool {
    false
  }
}

#[hio::test]
async fn simple_query_streams_multiple_chunks_end_to_end() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let aborted = Rc::new(Cell::new(false));
  let aborted_srv = Rc::clone(&aborted);
  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
      panic!("expected startup connection");
    };
    let mut open = StreamOpen {
      total_chunk: 3,
      fail_at_chunk: None,
      aborted: aborted_srv,
    };
    let abort = AbortSource::new();
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client.login(USER, PASSWORD, 0x0003_0000).await.expect("login");
    client.query("SELECT v FROM big").await.expect("query");
    assert_eq!(expect_row_description(&mut client).await, 1);
    for chunk in 0..3 {
      for row in 0..4 {
        assert_eq!(expect_value(&mut client).await, format!("chunk-{chunk}-row-{row}"));
      }
    }
    assert_eq!(expect_command(&mut client).await, "SELECT 12");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
  assert!(!aborted.get());
}

#[hio::test]
async fn simple_query_mid_stream_error_sends_error_after_data_rows() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let aborted = Rc::new(Cell::new(false));
  let aborted_srv = Rc::clone(&aborted);
  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
      panic!("expected startup connection");
    };
    let mut open = StreamOpen {
      total_chunk: 3,
      fail_at_chunk: Some(1),
      aborted: aborted_srv,
    };
    let abort = AbortSource::new();
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client.login(USER, PASSWORD, 0x0003_0000).await.expect("login");
    client.query("SELECT v FROM big").await.expect("query");
    assert_eq!(expect_row_description(&mut client).await, 1);
    for row in 0..4 {
      assert_eq!(expect_value(&mut client).await, format!("chunk-0-row-{row}"));
    }
    let frame = expect_tag(&mut client, b'E').await;
    let err = error_response(&frame);
    assert_eq!(err.sqlstate.as_str(), SQLSTATE_OUT_OF_MEMORY);
    assert_eq!(err.message, "mid-stream failure");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
  assert!(aborted.get());
}
