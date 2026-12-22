//! Pre-authentication frame cap on a real listener session.

use core::net::Ipv4Addr;
use std::io;

use anydb_pg_net::{Error, NetCfg};
use anydb_pg_proto::MAX_UNAUTH_FRAME_LEN;
use anydb_pg_server::{Incoming, Listener};
use hio::{current_net_core, tcp::connect};
use hio_buf::WriteRentExt;

/// Encodes one startup message naming a user.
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

/// Encodes one tagged frame with a body of `body_len` bytes.
fn frame(tag: u8, body_len: usize) -> Vec<u8> {
  let len = u32::try_from(body_len + 4).expect("frame fits");
  let mut out = Vec::with_capacity(body_len + 5);
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.resize(body_len + 5, b'p');
  out
}

#[hio::test]
async fn password_frame_above_the_pre_auth_cap_is_rejected() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("startup must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    let err = conn
      .read_frame()
      .await
      .expect_err("an oversized password frame must be rejected");
    assert!(matches!(err, Error::FrameTooLarge(..)), "{err:?}");
    Ok::<(), Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    io.write_all(startup_message()).await.0?;
    // The server may reject and close after the header, so a late write error
    // is expected and does not change the assertion.
    let _ = io.write_all(frame(b'p', MAX_UNAUTH_FRAME_LEN)).await.0;
    Ok::<(), Error>(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn authentication_ok_lifts_the_pre_auth_cap() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("startup must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    // `AuthenticationOk` is tag `R` with the four-byte success code.
    conn.write_frame(b'R', &0_u32.to_be_bytes()).await?;
    conn.flush().await?;
    let frame = conn.read_frame().await?.expect("the session is still open");
    assert_eq!(frame.tag, b'Q');
    assert_eq!(frame.body.len(), MAX_UNAUTH_FRAME_LEN);
    Ok::<(), Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    io.write_all(startup_message()).await.0?;
    io.write_all(frame(b'Q', MAX_UNAUTH_FRAME_LEN)).await.0?;
    Ok::<(), Error>(())
  };

  let ((), ()) = hio::try_join(server, client).await?;
  Ok(())
}
