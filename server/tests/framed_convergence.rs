//! PostgreSQL framing over the shared framed channel: a header split across
//! two socket writes still decodes as one frame.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_pg_net::{NetCfg, StreamCfg, connect_tcp};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_buf::WriteRentExt;
use hio_exec::sleep;

const STARTUP_CODE: u32 = 0x0003_0000;

/// Encodes one startup message naming a user.
fn startup_message() -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0pg\0\0");
  let mut out = Vec::with_capacity(body.len() + 4);
  out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes());
  out.extend_from_slice(&body);
  out
}

#[hio::test]
async fn split_header_still_decodes_one_frame() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await.map_err(io::Error::other)? else {
      return Err(io::Error::other("startup must not be a cancel request"));
    };
    let mut conn = *conn;
    conn.read_startup().await.map_err(io::Error::other)?;
    let frame = conn
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing client frame"))?;
    assert_eq!(frame.tag, b'Q');
    assert_eq!(frame.body, b"select 1\0");
    conn
      .write_frame(b'R', b"ok")
      .await
      .map_err(io::Error::other)?;
    conn.flush().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    // The type byte and the length field arrive in separate writes, so the
    // shared channel must buffer a partial header before it can size the body.
    stream.io_mut().write_all(vec![b'Q']).await.0?;
    sleep(Duration::from_millis(5)).await;
    let len = u32::try_from(b"select 1\0".len() + 4).unwrap_or(0);
    let mut rest = Vec::with_capacity(4 + b"select 1\0".len());
    rest.extend_from_slice(&len.to_be_bytes());
    rest.extend_from_slice(b"select 1\0");
    stream.io_mut().write_all(rest).await.0?;
    let reply = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing reply"))?;
    assert_eq!(reply.tag, b'R');
    assert_eq!(reply.body, b"ok");
    Ok::<(), io::Error>(())
  };

  let (server, client) = hio::join(server, client).await;
  server?;
  client
}
