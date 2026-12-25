//! Inline-idle transmit scratch buffer reuse verification.

use core::{cell::RefCell, convert::Infallible, time::Duration};
use std::{io, net::Ipv4Addr, rc::Rc};

use anydb_net::{CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, Shutdown};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSessionSpi, IdleTls, InlineOutcome, NetErr,
  NetResult, ProtocolServerSpi, RawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use hio::{current_net_core, select, tcp::TcpStream, try_join};
use hio_buf::WriteRentExt;
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;
use hio_trait::AsyncReadRent;

/// Parked protocol state of the inline mock.
struct InlineIdle;

impl IdleSessionSpi for InlineIdle {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

/// Active connection of the inline mock.
struct InlineConn {
  /// Plain transport.
  io: TcpStream,
  /// Bytes carried over from a failed inline attempt.
  prefix: Vec<u8>,
}

/// Hook that ignores every lifecycle event.
struct NoopHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoopHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

/// Mock handler that records the inline transmit scratch buffer.
struct InlineHandler {
  /// Address of the scratch buffer at handler entry.
  ptr_li: Rc<RefCell<Vec<usize>>>,
  /// Capacity of the scratch buffer at handler entry.
  cap_li: Rc<RefCell<Vec<usize>>>,
}

impl ProtocolServerSpi for InlineHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = InlineConn;
  type Session = InlineIdle;
  type UserTls = Infallible;

  async fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, NetErr> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(InlineConn {
        io: io.into_inner(),
        prefix: Vec::new(),
      })),
      RawConn::Uds(_) => Err(NetErr::Protocol("inline mock accepts TCP only".into())),
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    let mut got = conn.prefix;
    while got.is_empty() {
      let (res, buf) = conn.io.read(vec![0_u8; 1]).await;
      if !matches!(res, Ok(1)) {
        return RunOutcome::Closed;
      }
      got.push(buf[0]);
    }
    if conn.io.write_all(got[..1].to_vec()).await.0.is_err() {
      return RunOutcome::Closed;
    }
    if !idle_park_delay.is_zero() {
      let _ = select(sleep(idle_park_delay), abort.aborted()).await;
    }
    if abort.is_aborted() {
      return RunOutcome::Closed;
    }
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: NetTcpStream::new(conn.io),
      tls: IdleTls::Plain,
      abort,
      session: InlineIdle,
      idle_timeout_ms: 0,
      deep_delay_ms: 0,
      tenant_id: None,
      deadline_ms: None,
    }))
  }

  async fn resume(
    &self,
    idle: SpiResumedConn<Self>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, NetErr> {
    Ok(InlineConn {
      io: idle.io.into_inner(),
      prefix: idle.rx_prefix,
    })
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    self.ptr_li.borrow_mut().push(tx_buf.as_ptr() as usize);
    self.cap_li.borrow_mut().push(tx_buf.capacity());
    if rx_buf.first() == Some(&b'I') {
      tx_buf.extend_from_slice(b"inline");
      InlineOutcome::Handled { consumed: 1 }
    } else {
      InlineOutcome::Unpark
    }
  }
}

#[hio::test]
async fn core_server_inline_reuses_the_transmit_scratch() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let ptr_li = Rc::new(RefCell::new(Vec::new()));
  let cap_li = Rc::new(RefCell::new(Vec::new()));
  let handler = InlineHandler {
    ptr_li: Rc::clone(&ptr_li),
    cap_li: Rc::clone(&cap_li),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client_task = async move {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    io.write_all(b"a".to_vec()).await.0?;
    let (res, echo) = io.read(vec![0_u8; 1]).await;
    res?;
    assert_eq!(&echo[..1], b"a");
    let mut parked = 0;
    while stat.idle() != 1 && parked < 400 {
      sleep(Duration::from_millis(5)).await;
      parked += 1;
    }
    assert_eq!(stat.idle(), 1, "the connection must park");
    for _ in 0..3 {
      io.write_all(b"I".to_vec()).await.0?;
      let (res, buf) = io.read(vec![0_u8; 6]).await;
      res?;
      assert_eq!(&buf[..6], b"inline");
    }
    let ptr_li = ptr_li.borrow();
    let cap_li = cap_li.borrow();
    assert!(
      ptr_li.len() >= 3,
      "every inline request reached the handler"
    );
    let last_ptr = ptr_li[ptr_li.len() - 1];
    let last_cap = cap_li[cap_li.len() - 1];
    assert_ne!(last_ptr, 0, "the scratch buffer owns an allocation");
    assert!(
      last_cap >= b"inline".len(),
      "the scratch capacity is reused"
    );
    assert!(
      ptr_li[1..].iter().all(|ptr| *ptr == last_ptr),
      "the transmit scratch buffer must be reused"
    );
    assert!(
      cap_li[1..].iter().all(|cap| *cap == last_cap),
      "the transmit scratch capacity must not change"
    );
    client_stop.trigger();
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(20), try_join(server_task, client_task))
    .await
    .map_err(|_| io::Error::other("inline server did not stop"))??;
  Ok(())
}
