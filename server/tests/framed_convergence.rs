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

#[cfg(unix)]
#[hio::test]
async fn tls_and_uds_split_header_and_zero_idle_buffer() -> io::Result<()> {
  use std::{env, fs, process};

  use anydb_net::TlsAcceptorSlot;
  use anydb_pg_net::{Error as PgNetError, PgStream, connect_uds};
  use hio::tls::TlsConnector;
  use hio_cert::client::client_config_builder;
  use hio_conn::{IoStream, TlsMode, TlsSource};
  use rcgen::{CertifiedKey, generate_simple_self_signed};
  use rustls::{RootCertStore, pki_types::CertificateDer};

  let CertifiedKey { cert, signing_key } =
    generate_simple_self_signed([String::from("n05.local")]).map_err(io::Error::other)?;
  let cert_der = cert.der().to_vec();
  let key_der = signing_key.serialize_der();
  let slot = TlsAcceptorSlot::with_pool(
    TlsSource::der(cert_der.clone(), key_der),
    current_net_core().shared_pool(),
  )
  .map_err(io::Error::other)?;
  let tls_listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg {
      tls: Some(slot),
      tls_mode: TlsMode::Require,
      ..NetCfg::default()
    },
  )?;
  let addr = tls_listener.tcp_addr().map_err(io::Error::other)?;

  let mut roots = RootCertStore::empty();
  roots
    .add(CertificateDer::from(cert_der))
    .map_err(io::Error::other)?;
  let client_cfg = client_config_builder()
    .map_err(io::Error::other)?
    .with_root_certificates(roots)
    .with_no_client_auth();

  let tls_server = async move {
    let Incoming::Conn(conn) = tls_listener.accept().await.map_err(io::Error::other)? else {
      return Err(io::Error::other("expected tls conn"));
    };
    let mut conn = *conn;
    conn.read_startup().await.map_err(io::Error::other)?;
    let frame = conn
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing tls frame"))?;
    assert_eq!(frame.tag, b'Q');
    assert_eq!(frame.body, b"tls-split\0");
    assert_eq!(conn.stream.buffered_in(), 0);
    conn
      .write_frame(b'R', b"tls-ok")
      .await
      .map_err(io::Error::other)?;
    conn.flush().await.map_err(io::Error::other)?;
    assert_eq!(conn.stream.pending_out(), 0);
    let _idle = conn.into_idle().map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };

  let tls_client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    assert!(stream.request_ssl().await.map_err(io::Error::other)?);
    let IoStream::Tcp(tcp) = stream.into_inner() else {
      return Err(io::Error::other("expected tcp"));
    };
    let tls = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool())
      .connect("n05.local", tcp)
      .await
      .map_err(io::Error::other)?;
    let mut stream = PgStream::new(IoStream::Tls(tls), StreamCfg::default());
    stream.io_mut().write_all(startup_message()).await.0?;
    stream.io_mut().write_all(vec![b'Q', 0]).await.0?;
    sleep(Duration::from_millis(5)).await;
    let body = b"tls-split\0";
    let len = u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes();
    let mut rest = Vec::with_capacity(2 + body.len());
    rest.extend_from_slice(&len[1..]);
    rest.extend_from_slice(body);
    stream.io_mut().write_all(rest).await.0?;
    let reply = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing tls reply"))?;
    assert_eq!(reply.tag, b'R');
    assert_eq!(reply.body, b"tls-ok");
    Ok::<(), io::Error>(())
  };

  let (s_res, c_res) = hio::join(tls_server, tls_client).await;
  s_res?;
  c_res?;

  // UDS split header + idle timeout readiness cancellation without channel poison.
  let uds_path = env::temp_dir().join(format!(".anydb_pg_n05_conv_{}.sock", process::id()));
  let _ = fs::remove_file(&uds_path);
  let uds_listener = Listener::bind_uds(current_net_core(), &uds_path, NetCfg::default())?;
  let uds_server = async move {
    let Incoming::Conn(conn) = uds_listener.accept().await.map_err(io::Error::other)? else {
      return Err(io::Error::other("expected uds conn"));
    };
    let mut conn = *conn;
    conn.read_startup().await.map_err(io::Error::other)?;
    let frame = conn
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing uds frame"))?;
    assert_eq!(frame.tag, b'Q');
    assert_eq!(frame.body, b"uds-split\0");
    conn
      .write_frame(b'R', b"uds-ok")
      .await
      .map_err(io::Error::other)?;
    conn.flush().await.map_err(io::Error::other)?;
    conn
      .stream
      .set_idle_timeout(Some(Duration::from_millis(30)));
    match conn.read_frame().await {
      Err(PgNetError::IdleTimeout) => {
        assert!(!conn.stream.is_poisoned());
      }
      other => return Err(io::Error::other(format!("unexpected uds read: {other:?}"))),
    }
    Ok::<(), io::Error>(())
  };
  let uds_client_path = uds_path.clone();
  let uds_client = async move {
    let mut stream = connect_uds(&uds_client_path, StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    stream.io_mut().write_all(vec![b'Q']).await.0?;
    sleep(Duration::from_millis(5)).await;
    let body = b"uds-split\0";
    let len = u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes();
    let mut rest = Vec::with_capacity(4 + body.len());
    rest.extend_from_slice(&len);
    rest.extend_from_slice(body);
    stream.io_mut().write_all(rest).await.0?;
    let reply = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing uds reply"))?;
    assert_eq!(reply.tag, b'R');
    assert_eq!(reply.body, b"uds-ok");
    sleep(Duration::from_millis(60)).await;
    Ok::<(), io::Error>(())
  };

  let (s_res, c_res) = hio::join(uds_server, uds_client).await;
  let _ = fs::remove_file(&uds_path);
  s_res?;
  c_res
}
