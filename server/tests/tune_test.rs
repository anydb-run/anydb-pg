//! Socket-tuning configuration reaches the kernel path.

use core::{net::Ipv4Addr, time::Duration};
use std::io;

use anydb_pg_net::NetCfg;
use anydb_pg_server::{Incoming, Listener};
use hio::{
  buf::{ReadRentExt, WriteRentExt},
  current_net_core,
  net::SockKeepAlive,
  tcp::connect,
};

/// One startup message naming a user.
fn startup_message() -> Vec<u8> {
  let mut body = Vec::with_capacity(24);
  body.extend_from_slice(&0x0003_0000_u32.to_be_bytes());
  body.extend_from_slice(b"user\0pg\0\0");
  let len = u32::try_from(body.len() + 4).expect("startup message fits");
  let mut out = Vec::with_capacity(len as usize);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&body);
  out
}

/// A fully tuned listener still accepts and frames a session.
#[hio::test]
async fn tuned_tcp_listener_accepts_a_session() -> io::Result<()> {
  let cfg = NetCfg {
    tcp_defer_accept: Some(1),
    keep_alive: Some(
      SockKeepAlive {
        enabled: true,
        idle_sec: 60,
        interval_sec: 10,
        probe_cnt: None,
      }
      .with_probe_cnt(Some(3)),
    ),
    tcp_user_timeout: Some(Duration::from_secs(60)),
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("startup must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    conn.write_frame(b'Z', b"ok").await?;
    conn.flush().await?;
    Ok::<(), anydb_pg_net::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    io.write_all(startup_message()).await.0?;
    // The tuned listener must answer the frame the session wrote.
    let (res, head) = io.read_exact(vec![0_u8; 5]).await;
    res?;
    assert_eq!(head[0], b'Z');
    Ok::<(), io::Error>(())
  };

  let (server_res, client_res) = hio::join(server, client).await;
  server_res.map_err(|err| io::Error::other(err.to_string()))?;
  client_res
}

/// A listener without optional tuning keeps the defaults.
#[hio::test]
async fn default_listener_still_binds() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  assert_ne!(listener.tcp_addr()?.port(), 0);
  Ok(())
}
