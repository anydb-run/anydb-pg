//! `LISTEN` idle wait: a notification wake-up keeps the connection, while a
//! driver shutdown still reports `FATAL 57P01`.

use std::{rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_pg_proto::PgResult;
use anydb_pg_server::{Server, SessionOpenSpi};
use anydb_spi_tenant::SessionIdentity;
use hio_exec::sleep;
use hio_sync::Notify;
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockRepl,
  session::MockSession,
  wire::{assert_sqlstate, expect_command, expect_ready, expect_tag, expect_value, frame_timeout},
};

use crate::support;

/// Opens a session that listens on one channel and wakes on `notify`.
struct ListenOpen {
  /// Wake handle shared with the test.
  notify: Rc<Notify>,
}

impl SessionOpenSpi for ListenOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    let mut session = MockSession::new();
    session.notify = Some(Rc::clone(&self.notify));
    Ok(session)
  }

  async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

#[hio::test]
async fn listen_wakeup_delivers_notification_and_keeps_the_connection() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let notify = Rc::new(Notify::new());
  let open_notify = Rc::clone(&notify);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    server
      .run(
        listener,
        server_stop,
        ListenOpen {
          notify: open_notify,
        },
      )
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("LISTEN anydb_chan").await.expect("listen");
    assert_eq!(expect_command(&mut client).await, "OK");
    assert_eq!(expect_ready(&mut client).await, b'I');
    // Let the session enter the idle notification wait, then wake it without
    // aborting any token.
    sleep(Duration::from_millis(20)).await;
    notify.notify_one();
    let frame = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("notification frame");
    assert_eq!(frame.tag(), b'A');
    // The connection survives: the wake-up must not be reported as `57014`.
    client
      .query("SELECT 1")
      .await
      .expect("select after notification");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn shutdown_during_listen_wait_reports_fatal_57p01() {
  let mut config = cfg(false);
  config.shutdown_grace = Duration::ZERO;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let notify = Rc::new(Notify::new());
  let open_notify = Rc::clone(&notify);
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    server
      .run(
        listener,
        server_stop,
        ListenOpen {
          notify: open_notify,
        },
      )
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("LISTEN anydb_chan").await.expect("listen");
    assert_eq!(expect_command(&mut client).await, "OK");
    assert_eq!(expect_ready(&mut client).await, b'I');
    sleep(Duration::from_millis(20)).await;
    client_stop.trigger();
    let fatal = frame_timeout(&mut client, Duration::from_secs(2))
      .await
      .expect("fatal frame");
    assert_sqlstate(&fatal, "57P01");
  };
  hio::join(server_task, client).await;
}
