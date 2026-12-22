//! Backend messages encode straight into the pooled write block.

use std::{io, net::Ipv4Addr};

use anydb_pg_net::{NetCfg, StreamCfg, connect_tcp};
use anydb_pg_proto::{BeMessage, TransactionStatus};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_buf::WriteRentExt;
use hio_conn::TlsMode;

const STARTUP_CODE: u32 = 0x0003_0000;

/// Encodes one minimal startup message.
fn startup_message() -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0postgres\0\0");
  let mut out = Vec::with_capacity(body.len() + 4);
  out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes());
  out.extend_from_slice(&body);
  out
}

#[hio::test]
async fn backend_messages_share_one_pooled_write_block() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg {
      tls: None,
      tls_mode: TlsMode::Disabled,
      stream: StreamCfg::default(),
      ..NetCfg::default()
    },
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let mut conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    conn.read_startup().await.map_err(io::Error::other)?;
    let ready = BeMessage::ReadyForQuery {
      status: TransactionStatus::Idle,
    };
    let done = BeMessage::CommandComplete { tag: "SELECT 1" };
    conn.stream.push_message(&ready).map_err(io::Error::other)?;
    conn.stream.push_message(&done).map_err(io::Error::other)?;
    // `Z` is six bytes and `C` with the nine-byte tag is fourteen; both frames
    // sit in one pooled segment, so no scratch vector copied them.
    assert_eq!(conn.stream.pending_out(), 20);
    assert_eq!(conn.stream.write_segment_cnt(), 1);
    conn.flush().await.map_err(io::Error::other)?;
    Ok(())
  };

  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    let first = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing ReadyForQuery"))?;
    assert_eq!(first.tag, b'Z');
    assert_eq!(first.body, [b'I']);
    let second = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing CommandComplete"))?;
    assert_eq!(second.tag, b'C');
    assert_eq!(second.body, b"SELECT 1\0");
    Ok(())
  };

  let (server, client) = hio::join(server, client).await;
  server?;
  client
}
