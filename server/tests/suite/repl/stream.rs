//! Replication streaming batching, fairness, and terminal error handling.

use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_base::{PgDiag, SQLSTATE_INTERNAL_ERROR, TimeoutBudget};
use anydb_pg_proto::{FeMessage, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi};
use anydb_pg_server::{Server, SessionOpenSpi};
use anydb_spi_tenant::SessionIdentity;
use hio_sync::{AbortToken, Notify};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  harness::{bind, cfg},
  hook::NoHook,
  session::MockSession,
  wire::{expect_command, expect_ready, expect_tag, frame_timeout},
};

use crate::support::{self, client::Client};

#[hio::test]
async fn start_replication_batches_multiple_ready_copy_data_frames() {
  struct BatchStream {
    step: usize,
    payload: Vec<u8>,
  }

  impl ReplStreamSpi for BatchStream {
    async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      let idx = self.step;
      self.step += 1;
      if idx == 0 {
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      if idx <= 20 {
        self.payload.clear();
        self.payload.extend_from_slice(&[b'w'; 60]);
        self.payload[..4].copy_from_slice(&u32::try_from(idx).expect("idx").to_be_bytes());
        return Ok(Some(ReplFrame::CopyData(&self.payload)));
      }
      Ok(None)
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }
  }

  struct BatchRepl;

  impl ReplHandlerSpi for BatchRepl {
    type Stream = BatchStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(BatchStream {
        step: 0,
        payload: Vec::with_capacity(64),
      }))
    }
  }

  struct BatchOpen;

  impl SessionOpenSpi for BatchOpen {
    type Session = MockSession;
    type Repl = BatchRepl;

    async fn open_session(
      &self,
      _auth: &SessionIdentity,
      _bypass_rls: bool,
    ) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(BatchRepl)
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Ok(anydb_pg_server::Incoming::Conn(conn)) = listener.accept().await else {
      panic!("expected connection");
    };
    let abort = hio_sync::AbortSource::new();
    let mut open = BatchOpen;
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("replication", "database"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("replication login");
    client
      .query("START_REPLICATION SLOT s LOGICAL 0/0")
      .await
      .expect("start replication");
    assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
    for idx in 1..=20_u32 {
      let frame = frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .expect("copy data frame");
      assert_eq!(frame.tag(), b'd');
      assert_eq!(frame.body().len(), 60);
      assert_eq!(&frame.body()[..4], &idx.to_be_bytes());
    }
    assert_eq!(expect_tag(&mut client, b'c').await.tag(), b'c');
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn inbound_standby_status_flood_never_starves_outbound_copy_data() {
  struct FloodStream {
    step: usize,
    payload: Vec<u8>,
    inbound_seen: Rc<Cell<usize>>,
    burst_ready: Rc<Cell<bool>>,
    burst_sent: Rc<Notify>,
    all_inbound: Rc<Notify>,
  }

  impl ReplStreamSpi for FloodStream {
    async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      let idx = self.step;
      if idx == 0 {
        self.step = 1;
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      if idx == 1 {
        while !self.burst_ready.get() {
          self.burst_sent.notified().await;
        }
      }
      if idx <= 24 {
        self.step = idx + 1;
        self.payload.clear();
        self.payload.extend_from_slice(&[b'f'; 32]);
        self.payload[..4].copy_from_slice(&u32::try_from(idx).expect("idx").to_be_bytes());
        return Ok(Some(ReplFrame::CopyData(&self.payload)));
      }
      while self.inbound_seen.get() < 64 {
        self.all_inbound.notified().await;
      }
      Ok(None)
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      let next = self.inbound_seen.get() + 1;
      self.inbound_seen.set(next);
      if next == 64 {
        self.all_inbound.notify_one();
      }
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }
  }

  struct FloodRepl {
    inbound_seen: Rc<Cell<usize>>,
    burst_ready: Rc<Cell<bool>>,
    burst_sent: Rc<Notify>,
    all_inbound: Rc<Notify>,
  }

  impl ReplHandlerSpi for FloodRepl {
    type Stream = FloodStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(FloodStream {
        step: 0,
        payload: Vec::with_capacity(64),
        inbound_seen: Rc::clone(&self.inbound_seen),
        burst_ready: Rc::clone(&self.burst_ready),
        burst_sent: Rc::clone(&self.burst_sent),
        all_inbound: Rc::clone(&self.all_inbound),
      }))
    }
  }

  struct FloodOpen {
    inbound_seen: Rc<Cell<usize>>,
    burst_ready: Rc<Cell<bool>>,
    burst_sent: Rc<Notify>,
    all_inbound: Rc<Notify>,
  }

  impl SessionOpenSpi for FloodOpen {
    type Session = MockSession;
    type Repl = FloodRepl;

    async fn open_session(
      &self,
      _auth: &SessionIdentity,
      _bypass_rls: bool,
    ) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(FloodRepl {
        inbound_seen: Rc::clone(&self.inbound_seen),
        burst_ready: Rc::clone(&self.burst_ready),
        burst_sent: Rc::clone(&self.burst_sent),
        all_inbound: Rc::clone(&self.all_inbound),
      })
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let inbound_seen = Rc::new(Cell::new(0usize));
  let burst_ready = Rc::new(Cell::new(false));
  let burst_sent = Rc::new(Notify::new());
  let all_inbound = Rc::new(Notify::new());
  let server_seen = Rc::clone(&inbound_seen);
  let server_ready = Rc::clone(&burst_ready);
  let server_burst = Rc::clone(&burst_sent);
  let server_all = Rc::clone(&all_inbound);
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Ok(anydb_pg_server::Incoming::Conn(conn)) = listener.accept().await else {
      panic!("expected connection");
    };
    let abort = hio_sync::AbortSource::new();
    let mut open = FloodOpen {
      inbound_seen: server_seen,
      burst_ready: server_ready,
      burst_sent: server_burst,
      all_inbound: server_all,
    };
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("replication", "database"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("replication login");
    client
      .query("START_REPLICATION SLOT s LOGICAL 0/0")
      .await
      .expect("start replication");
    assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
    // Burst 64 `CopyData` (`StandbyStatusUpdate`) frames before draining server replies.
    let mut status_frame = Vec::with_capacity(39);
    status_frame.push(b'd');
    status_frame.extend_from_slice(&38_i32.to_be_bytes());
    status_frame.push(b'r');
    status_frame.extend_from_slice(&[0_u8; 33]);
    let mut burst = Vec::with_capacity(status_frame.len() * 64);
    for _ in 0..64 {
      burst.extend_from_slice(&status_frame);
    }
    client.write(&burst).await.expect("status flood");
    burst_ready.set(true);
    burst_sent.notify_one();
    for idx in 1..=24_u32 {
      let frame = frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .expect("outbound copy data");
      assert_eq!(frame.tag(), b'd');
      assert_eq!(&frame.body()[..4], &idx.to_be_bytes());
    }
    assert_eq!(expect_tag(&mut client, b'c').await.tag(), b'c');
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert_eq!(inbound_seen.get(), 64);
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn continuous_outbound_copy_data_never_starves_inbound_copy_done() {
  struct InfiniteReadyStream {
    step: usize,
    payload: Vec<u8>,
    finished: Rc<Cell<bool>>,
  }

  impl ReplStreamSpi for InfiniteReadyStream {
    async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      let idx = self.step;
      self.step += 1;
      if idx == 0 {
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      self.payload.clear();
      self.payload.extend_from_slice(&[b'x'; 32]);
      self.payload[..4].copy_from_slice(&(idx as u32).to_be_bytes());
      Ok(Some(ReplFrame::CopyData(&self.payload)))
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      self.finished.set(true);
      Ok(())
    }
  }

  struct InfRepl(Rc<Cell<bool>>);

  impl ReplHandlerSpi for InfRepl {
    type Stream = InfiniteReadyStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(InfiniteReadyStream {
        step: 0,
        payload: Vec::with_capacity(64),
        finished: Rc::clone(&self.0),
      }))
    }
  }

  struct InfOpen(Rc<Cell<bool>>);

  impl SessionOpenSpi for InfOpen {
    type Session = MockSession;
    type Repl = InfRepl;

    async fn open_session(
      &self,
      _auth: &SessionIdentity,
      _bypass_rls: bool,
    ) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(InfRepl(Rc::clone(&self.0)))
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let finished = Rc::new(Cell::new(false));
  let server_finished = Rc::clone(&finished);
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Ok(anydb_pg_server::Incoming::Conn(conn)) = listener.accept().await else {
      panic!("expected connection");
    };
    let abort = hio_sync::AbortSource::new();
    let mut open = InfOpen(server_finished);
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("replication", "database"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("replication login");
    client
      .query("START_REPLICATION SLOT s LOGICAL 0/0")
      .await
      .expect("start replication");
    assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
    // Read at least 1 CopyData frame, then immediately send CopyDone while server is continuously ready.
    let first = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("first copy data");
    assert_eq!(first.tag(), b'd');
    client
      .write(&[b'c', 0, 0, 0, 4])
      .await
      .expect("client CopyDone");

    // Drain any in-flight CopyData frames queued in the same turn until server sends CopyDone + COPY 0.
    loop {
      let frame = frame_timeout(&mut client, Duration::from_secs(2))
        .await
        .expect("drain until CopyDone");
      match frame.tag() {
        b'd' => continue,
        b'c' => break,
        other => panic!("unexpected frame {other:#04x}"),
      }
    }
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');
    assert!(finished.get());
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn finish_copy_error_sends_error_response_instead_of_copy_zero() {
  struct FailFinishStream {
    step: usize,
  }

  impl ReplStreamSpi for FailFinishStream {
    async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      let idx = self.step;
      self.step += 1;
      match idx {
        0 => Ok(Some(ReplFrame::CopyBothStart)),
        _ => Ok(None),
      }
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      Err(Box::new(PgDiag::new(
        SQLSTATE_INTERNAL_ERROR,
        "slot finish fenced",
      )))
    }
  }

  struct FailFinishRepl;

  impl ReplHandlerSpi for FailFinishRepl {
    type Stream = FailFinishStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(FailFinishStream { step: 0 }))
    }
  }

  struct FailFinishOpen;

  impl SessionOpenSpi for FailFinishOpen {
    type Session = MockSession;
    type Repl = FailFinishRepl;

    async fn open_session(
      &self,
      _auth: &SessionIdentity,
      _bypass_rls: bool,
    ) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(FailFinishRepl)
    }
  }

  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let Ok(anydb_pg_server::Incoming::Conn(conn)) = listener.accept().await else {
      panic!("expected connection");
    };
    let abort = hio_sync::AbortSource::new();
    let mut open = FailFinishOpen;
    server
      .serve_conn(*conn, None, &abort.token(), &mut open)
      .await
      .expect("serve");
  };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("replication", "database"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("replication login");
    client
      .query("START_REPLICATION SLOT s LOGICAL 0/0")
      .await
      .expect("start replication");
    assert_eq!(expect_tag(&mut client, b'W').await.tag(), b'W');
    let err = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("error response");
    assert_eq!(
      err.tag(),
      b'E',
      "client must receive ErrorResponse, not CopyDone/COPY 0"
    );
    let body_text = String::from_utf8_lossy(err.body());
    assert!(body_text.contains("slot finish fenced"), "{body_text}");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server_task, client).await;
}
