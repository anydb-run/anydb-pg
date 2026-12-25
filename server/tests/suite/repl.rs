//! Per-frame mixed routing of `replication=database` connections.

use core::cell::Cell;
use std::{io::ErrorKind, rc::Rc, time::Duration};

use anydb_net::{CancelHub, Shutdown};
use anydb_pg_proto::FeMessage;
use anydb_pg_server::{CancelCfg, Server};
use hio_exec::sleep;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  repl::{AbortGateOpen, GatedOpen},
  wire::{expect_command, expect_ready, expect_tag, expect_value, frame_timeout},
};

use crate::support;

#[hio::test]
async fn mixed_sql_and_replication_command_share_one_connection() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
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

    client.query("IDENTIFY_SYSTEM").await.expect("identify");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "anydb");
    assert_eq!(expect_command(&mut client).await, "IDENTIFY_SYSTEM");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // The same connection still executes plain SQL.
    client.query("SELECT 1").await.expect("sql");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Each fragment is routed independently inside one `SimpleQuery`.
    client
      .query("SELECT 1; IDENTIFY_SYSTEM")
      .await
      .expect("mixed query");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "anydb");
    assert_eq!(expect_command(&mut client).await, "IDENTIFY_SYSTEM");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("IDENTIFY_SYSTEM; SELECT 1")
      .await
      .expect("mixed query reversed");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "anydb");
    assert_eq!(expect_command(&mut client).await, "IDENTIFY_SYSTEM");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn start_replication_emits_copy_both_frame() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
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
    let data = expect_tag(&mut client, b'd').await;
    assert_eq!(data.body(), b"wal");
    assert_eq!(expect_tag(&mut client, b'c').await.tag(), b'c');
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn replication_flushes_copy_both_and_accepts_chunked_status() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let gate = Rc::new(Cell::new(false));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server_gate = Rc::clone(&gate);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let open = GatedOpen {
      gate: server_gate,
      finish_cnt: Rc::new(Cell::new(0)),
    };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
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

    // The stream cannot advance until the status is processed, so this frame
    // only arrives if the server flushed `CopyBothResponse` before waiting.
    let start = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("flushed copy both");
    assert_eq!(start.tag(), b'W');

    // Send a standby-status frame in two chunks while the outbound stream is
    // still live; the read must complete without poisoning the channel.
    let mut partial = vec![b'd'];
    partial.extend_from_slice(&12u32.to_be_bytes());
    partial.extend_from_slice(&[1, 2, 3]);
    client.write(&partial).await.expect("partial status");
    sleep(Duration::from_millis(20)).await;
    client
      .write(&[4, 5, 6, 7, 8])
      .await
      .expect("rest of status");

    let data = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("copy data");
    assert_eq!(data.tag(), b'd');
    assert_eq!(data.body(), b"wal");
    let done = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("copy done");
    assert_eq!(done.tag(), b'c');
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A poisoned channel would fail the next read; the connection stays usable.
    client.query("SELECT 1").await.expect("select after stream");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
    sleep(Duration::from_millis(50)).await;
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn client_copy_done_finishes_the_stream() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let gate = Rc::new(Cell::new(false));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server_gate = Rc::clone(&gate);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let open = GatedOpen {
      gate: server_gate,
      finish_cnt: Rc::new(Cell::new(0)),
    };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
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
    let start = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("copy both");
    assert_eq!(start.tag(), b'W');

    // A frontend `CopyDone` ends the stream with the `COPY 0` tag, not with a
    // bare `CopyDone` and no command status.
    client.write(&[b'c', 0, 0, 0, 4]).await.expect("copy done");
    let done = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("backend copy done");
    assert_eq!(done.tag(), b'c');
    assert_eq!(expect_command(&mut client).await, "COPY 0");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.query("SELECT 1").await.expect("select after stream");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
    sleep(Duration::from_millis(50)).await;
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn cancel_during_a_partial_replication_frame_finishes_the_stream() {
  let (hub, port_li) = CancelHub::new(1).expect("valid core count");
  let cancel = CancelCfg {
    hub,
    port: port_li.into_iter().next(),
    core: 0,
  };
  let config = cfg(false);
  let listener = bind(&config, Some(&cancel)).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let gate = Rc::new(Cell::new(false));
  let finish_cnt = Rc::new(Cell::new(0usize));
  let server_gate = Rc::clone(&gate);
  let server_finish = Rc::clone(&finish_cnt);
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = GatedOpen {
      gate: server_gate,
      finish_cnt: server_finish,
    };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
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
    let start = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("copy both");
    assert_eq!(start.tag(), b'W');

    // Send only the tag and half of the length field of a standby status.
    client.write(&[b'd', 0, 0]).await.expect("partial status");
    sleep(Duration::from_millis(20)).await;
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    let ended = frame_timeout(&mut client, Duration::from_secs(2)).await;
    match ended {
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
      Ok(frame) => panic!("unexpected frame after cancel: {:#04x}", frame.tag()),
    }
    assert_eq!(finish_cnt.get(), 1, "finish must release the lease once");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn cancel_before_stream_loop_finishes_the_stream_once() {
  let (hub, port_li) = CancelHub::new(1).expect("valid core count");
  let cancel = CancelCfg {
    hub,
    port: port_li.into_iter().next(),
    core: 0,
  };
  let config = cfg(true);
  let listener = bind(&config, Some(&cancel)).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let started = Rc::new(Cell::new(false));
  let finish_cnt = Rc::new(Cell::new(0usize));
  let server_started = Rc::clone(&started);
  let server_finish = Rc::clone(&finish_cnt);
  let server = Server::new(config, MockAuth::new(), Some(cancel), NoHook).expect("server");
  let server_task = async move {
    let open = AbortGateOpen {
      started: server_started,
      finish_cnt: server_finish,
    };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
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
    while !started.get() {
      sleep(Duration::from_millis(1)).await;
    }
    Client::cancel(addr, info.pid, &info.secret)
      .await
      .expect("cancel request");
    let ended = frame_timeout(&mut client, Duration::from_secs(2)).await;
    match ended {
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
      Ok(frame) => panic!("unexpected frame after cancel: {:#04x}", frame.tag()),
    }
    assert_eq!(finish_cnt.get(), 1, "finish must release the lease once");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn terminate_closes_a_replication_stream() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let gate = Rc::new(Cell::new(false));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server_gate = Rc::clone(&gate);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    let open = GatedOpen {
      gate: server_gate,
      finish_cnt: Rc::new(Cell::new(0)),
    };
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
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
    let start = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("copy both");
    assert_eq!(start.tag(), b'W');

    // `Terminate` closes the connection without a `CopyDone`/`COPY 0` reply.
    client
      .write(&[b'X', 0, 0, 0, 4])
      .await
      .expect("terminate frame");
    let ended = frame_timeout(&mut client, Duration::from_secs(2)).await;
    match ended {
      Err(err) => assert_eq!(err.kind(), ErrorKind::UnexpectedEof),
      Ok(frame) => panic!("unexpected frame after terminate: {:#04x}", frame.tag()),
    }
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn start_replication_batches_multiple_ready_copy_data_frames() {
  use anydb_base::TimeoutBudget;
  use anydb_pg_proto::{PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi};
  use anydb_pg_server::SessionOpenSpi;
  use anydb_spi_tenant::SessionIdentity;
  use hio_sync::AbortToken;
  use support::session::MockSession;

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
