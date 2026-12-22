//! Loopback integration tests for the per-core transport.
//!
//! The suite drives real kernel sockets: plain and split frames over TCP, a
//! Unix domain socket, a real `rcgen` certificate upgraded through
//! `SSLRequest`, certificate rotation on one core, Happy Eyeballs fallback, and
//! a graceful drain through the `hio_ctrl_c` latch.

use std::{
  env, fs, io,
  net::{Ipv4Addr, SocketAddr},
  process,
  time::Duration,
};

use anydb_net::{Shutdown, TlsAcceptorSlot};
use anydb_pg_net::{Conn, Error, NetCfg, PgStream, StreamCfg, connect_tcp, connect_uds};
use anydb_pg_server::{Incoming, Listener};
use hio::{PlatDriver, current_net_core, net::AsyncReadable, tcp::connect, tls::TlsConnector};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_cert::client::client_config_builder;
use hio_conn::{IoStream, ManagedFrameRead, TlsSource};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentVec};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

/// PostgreSQL `StartupMessage` protocol version.
const STARTUP_CODE: u32 = 0x0003_0000;
/// PostgreSQL `CancelRequest` code.
const CANCEL_CODE: u32 = 0x04D2_162E;
/// PostgreSQL `SSLRequest` code.
const SSL_CODE: u32 = 0x04D2_162F;
/// Wire length of a `CancelRequest`, which carries only pid and secret.
const CANCEL_PKT_LEN: u32 = 16;
/// User the startup messages name.
const USER: &str = "postgres";
/// Upper bound for one exchange.
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// One generated self-signed certificate pair.
struct Material {
  /// Certificate bytes both sides can load.
  cert_der: Vec<u8>,
  /// PKCS#8 private key bytes.
  key_der: Vec<u8>,
  /// Parsed trust anchor.
  cert: CertificateDer<'static>,
  /// DNS name the certificate covers.
  name: String,
}

impl Material {
  /// Generates a self-signed certificate for `name`.
  fn new(name: &str) -> Self {
    let CertifiedKey { cert, signing_key } =
      generate_simple_self_signed(vec![name.to_owned()]).expect("self-signed certificate");
    let cert_der = cert.der().to_vec();
    Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
      name: name.to_owned(),
    }
  }

  /// DER source understood by the acceptor slot.
  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

/// Encodes one startup message carrying only the `user` parameter.
fn startup_message() -> Vec<u8> {
  let mut body = Vec::with_capacity(32);
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0");
  body.extend_from_slice(USER.as_bytes());
  body.push(0);
  body.push(0);
  let len = u32::try_from(body.len() + 4).expect("startup message fits");
  let mut out = Vec::with_capacity(len as usize);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&body);
  out
}

/// Encodes one typed frame.
fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(body.len() + 4).expect("frame fits");
  let mut out = Vec::with_capacity(len as usize + 1);
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(body);
  out
}

/// Writes the whole buffer to the peer.
async fn send<S: AsyncWriteRent>(io: &mut S, bytes: Vec<u8>) -> io::Result<()> {
  io.write_all(bytes).await.0?;
  Ok(())
}

/// Reads exactly `len` bytes from the peer.
async fn recv<S: AsyncReadRent>(io: &mut S, len: usize) -> io::Result<Vec<u8>> {
  let (res, buf) = io.read_exact(vec![0u8; len]).await;
  res?;
  Ok(buf)
}

/// Reads one typed frame from the peer.
async fn recv_frame<S: AsyncReadRent>(io: &mut S) -> io::Result<(u8, Vec<u8>)> {
  let head = recv(io, 5).await?;
  let tag = head[0];
  let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
  let body = recv(io, len - 4).await?;
  Ok((tag, body))
}

/// Client trust anchor over every supplied certificate.
fn client_cfg(material_li: &[&Material]) -> ClientConfig {
  let mut root = RootCertStore::empty();
  for material in material_li {
    root.add(material.cert.clone()).expect("trust anchor");
  }
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

/// Echoes one startup packet and one frame of a negotiated connection.
async fn echo_one(mut conn: Conn) -> anydb_pg_net::Result<()> {
  let startup = conn.read_startup().await?;
  assert_eq!(startup.code, STARTUP_CODE);
  assert_eq!(startup.body, b"user\0postgres\0\0".as_slice());
  let body = conn.read_frame().await?.expect("frame").body.to_vec();
  conn.write_frame(b'Z', &body).await?;
  conn.flush().await
}

/// Writes a startup packet through a framed client channel.
async fn startup<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead>(
  stream: &mut PgStream<S>,
) -> io::Result<()> {
  send(stream.io_mut(), startup_message()).await
}

/// Sends one query frame and checks the echo.
async fn query<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead + AsyncReadable>(
  stream: &mut PgStream<S>,
  body: &[u8],
) -> io::Result<()> {
  stream.push_frame(b'Q', body)?;
  stream.flush().await?;
  let frame = stream.read_frame().await?.expect("echo frame");
  assert_eq!(frame.tag, b'Z');
  assert_eq!(frame.body, body);
  Ok(())
}

/// Dials TLS over Happy Eyeballs and returns the framed client channel.
async fn tls_dial(
  addr: SocketAddr,
  material: &Material,
  cfg: ClientConfig,
) -> anydb_pg_net::Result<PgStream<IoStream<PlatDriver>>> {
  let host = addr.ip().to_string();
  let mut stream = connect_tcp(&host, addr.port(), StreamCfg::default()).await?;
  assert!(stream.request_ssl().await?);
  let IoStream::Tcp(tcp) = stream.into_inner() else {
    return Err(Error::NotTcp);
  };
  let tls = TlsConnector::new(cfg.into(), current_net_core().shared_pool())
    .connect(&material.name, tcp)
    .await?;
  let pool = current_net_core().shared_pool();
  Ok(PgStream::with_pool(
    IoStream::Tls(tls),
    StreamCfg::default(),
    pool,
  ))
}

#[hio::test]
async fn plain_startup_sticky_and_split_frames() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;

    // Two frames arrived in one write: the channel must split them.
    for expected in [b"SELECT 1\0".as_slice(), b"".as_slice()] {
      let body = {
        let frame = conn.read_frame().await?.expect("frame");
        assert_eq!(frame.tag, b'Q');
        frame.body.to_vec()
      };
      assert_eq!(body, expected);
      conn.write_frame(b'Z', &body).await?;
    }
    // The next frame was split across two writes: the channel must join it.
    let partial = {
      let frame = conn.read_frame().await?.expect("frame");
      assert_eq!(frame.tag, b'P');
      frame.body.to_vec()
    };
    assert_eq!(partial, b"partial".as_slice());
    conn.write_frame(b'Z', &partial).await?;
    conn.flush().await?;
    // Every buffered byte belonged to a frame and was consumed. The first
    // bytes of the split frame may already sit in the read-ahead block while
    // the earlier frames are drained, so only the drained end state is exact.
    assert_eq!(conn.stream.buffered_in(), 0);
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    send(&mut io, startup_message()).await?;

    let mut batch = frame(b'Q', b"SELECT 1\0");
    batch.extend_from_slice(&frame(b'Q', b""));
    send(&mut io, batch).await?;

    let split = frame(b'P', b"partial");
    send(&mut io, split[..3].to_vec()).await?;
    sleep(Duration::from_millis(20)).await;
    send(&mut io, split[3..].to_vec()).await?;

    for (tag, body) in [
      (b'Z', b"SELECT 1\0".to_vec()),
      (b'Z', Vec::new()),
      (b'Z', b"partial".to_vec()),
    ] {
      let got = recv_frame(&mut io).await?;
      assert_eq!(got.0, tag);
      assert_eq!(got.1, body);
    }
    Ok(())
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn happy_eyeballs_dials_localhost() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::UNSPECIFIED, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    echo_one(*conn).await?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut stream = connect_tcp("localhost", addr.port(), StreamCfg::default()).await?;
    startup(&mut stream).await?;
    query(&mut stream, b"hello\0").await
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[cfg(unix)]
#[hio::test]
async fn uds_startup_and_frame() -> io::Result<()> {
  let path = env::temp_dir().join(format!(".anydb_pg_net_{}.sock", process::id()));
  let _ = fs::remove_file(&path);
  let listener = Listener::bind_uds(current_net_core(), &path, NetCfg::default())?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    echo_one(*conn).await?;
    Ok::<(), io::Error>(())
  };

  let client_path = path.clone();
  let client = async move {
    let mut stream = connect_uds(&client_path, StreamCfg::default()).await?;
    startup(&mut stream).await?;
    query(&mut stream, b"uds\0").await
  };

  hio::try_join(server, client).await?;
  let _ = fs::remove_file(&path);
  Ok(())
}

#[cfg(unix)]
#[hio::test]
async fn uds_declines_ssl_request_then_serves_plaintext() -> io::Result<()> {
  let path = env::temp_dir().join(format!(".anydb_pg_net_ssl_{}.sock", process::id()));
  let _ = fs::remove_file(&path);
  let listener = Listener::bind_uds(current_net_core(), &path, NetCfg::default())?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    echo_one(*conn).await?;
    Ok::<(), io::Error>(())
  };

  let client_path = path.clone();
  let client = async move {
    let mut stream = connect_uds(&client_path, StreamCfg::default()).await?;
    let mut req = Vec::with_capacity(8);
    req.extend_from_slice(&8u32.to_be_bytes());
    req.extend_from_slice(&SSL_CODE.to_be_bytes());
    send(stream.io_mut(), req).await?;
    assert_eq!(recv(stream.io_mut(), 1).await?, vec![b'N']);
    send(stream.io_mut(), startup_message()).await?;
    send(stream.io_mut(), frame(b'Q', b"uds tls\0")).await?;
    let (tag, body) = recv_frame(stream.io_mut()).await?;
    assert_eq!(tag, b'Z');
    assert_eq!(body, b"uds tls\0");
    Ok::<(), io::Error>(())
  };

  hio::try_join(server, client).await?;
  let _ = fs::remove_file(&path);
  Ok(())
}

#[hio::test]
async fn ssl_upgrade_with_rcgen_certificate() -> io::Result<()> {
  let material = Material::new("first.local");
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())?;
  let cfg = NetCfg {
    tls: Some(slot),
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let root = client_cfg(&[&material]);

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    let conn = *conn;
    assert!(conn.stream.io().is_tls());
    echo_one(conn).await?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut stream = tls_dial(addr, &material, root).await?;
    startup(&mut stream).await?;
    query(&mut stream, b"tls\0").await
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn certificate_rotation_swaps_acceptor() -> io::Result<()> {
  let first = Material::new("first.local");
  let second = Material::new("second.local");
  let slot = TlsAcceptorSlot::with_pool(first.source(), current_net_core().shared_pool())?;
  let cfg = NetCfg {
    tls: Some(slot.clone()),
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let root = client_cfg(&[&first, &second]);

  let server = hio::spawn_local(async move {
    listener
      .serve(server_stop, async |conn| echo_one(conn).await)
      .await
  });

  // The certificate installed at bind time is accepted under its own name.
  let mut stream = tls_dial(addr, &first, root.clone()).await?;
  startup(&mut stream).await?;
  query(&mut stream, b"one\0").await?;

  // Rotate in place, then connect under the new name.
  slot.install(second.source())?;
  let mut stream = tls_dial(addr, &second, root.clone()).await?;
  startup(&mut stream).await?;
  query(&mut stream, b"two\0").await?;

  // The old name no longer verifies against the rotated certificate.
  assert!(matches!(
    tls_dial(addr, &first, root).await,
    Err(Error::Tls(_))
  ));

  stop.trigger();
  server.await.expect("join")?;
  Ok(())
}

#[hio::test]
async fn ctrl_c_shutdown_drains_inflight() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let stop = Shutdown::new();
  assert!(
    stop.arm().is_ok(),
    "the shutdown latch arms inside an hio runtime"
  );
  let server_stop = stop.clone();
  let client_stop = stop.clone();

  let server = hio::spawn_local(async move {
    listener
      .serve(server_stop, async |mut conn| {
        conn.read_startup().await?;
        let body = conn.read_frame().await?.expect("frame").body.to_vec();
        // Keep the session in flight while the test requests shutdown.
        sleep(Duration::from_millis(100)).await;
        conn.write_frame(b'C', &body).await?;
        conn.flush().await
      })
      .await
  });

  let mut io = connect(addr).await?;
  send(&mut io, startup_message()).await?;
  send(&mut io, frame(b'Q', b"drain\0")).await?;
  sleep(Duration::from_millis(20)).await;
  client_stop.trigger();

  // The handler still finishes and answers after shutdown was requested.
  let (tag, body) = recv_frame(&mut io).await?;
  assert_eq!(tag, b'C');
  assert_eq!(body, b"drain\0");

  server.await.expect("join")?;

  // The listener is gone once `serve` returned, so a new peer is refused.
  let refused = timeout(EXCHANGE_TIMEOUT, connect(addr)).await;
  assert!(!matches!(refused, Ok(Ok(_))));
  Ok(())
}

#[hio::test]
async fn large_frame_round_trip_and_small_frame_follows() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  // Larger than every pool class, so the receive buffer falls back to the heap.
  let payload = vec![0x5A; 300 * 1024];

  let server_payload = payload.clone();
  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    conn.mark_authenticated();
    let body = conn.read_frame().await?.expect("large frame").body.to_vec();
    assert_eq!(body, server_payload);
    conn.write_frame(b'Z', &body).await?;
    conn.flush().await?;
    // The buffer released after the large frame must serve the next one.
    let body = conn.read_frame().await?.expect("small frame").body.to_vec();
    conn.write_frame(b'Z', &body).await?;
    conn.flush().await?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut stream = connect_tcp("127.0.0.1", addr.port(), StreamCfg::default()).await?;
    startup(&mut stream).await?;
    query(&mut stream, &payload).await?;
    query(&mut stream, b"small\0").await
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn malformed_frame_length_is_rejected() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let Incoming::Conn(conn) = listener.accept().await? else {
      panic!("a startup connection must not be a cancel request");
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    assert!(matches!(
      conn.read_frame().await,
      Err(Error::FrameLength(3, 4))
    ));
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    send(&mut io, startup_message()).await?;
    let mut bad = Vec::with_capacity(5);
    bad.push(b'Q');
    bad.extend_from_slice(&3u32.to_be_bytes());
    send(&mut io, bad).await?;
    Ok(())
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn startup_above_limit_is_rejected() -> io::Result<()> {
  let cfg = NetCfg::default();
  let max = cfg.stream.max_frame;
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;

  let startup_limit = max.min(anydb_pg_proto::MAX_STARTUP_PACKET_LEN);
  let server = async move {
    // An oversized unauthenticated startup packet is rejected during
    // classification, before a `Conn` or its buffer is allocated.
    match listener.accept().await {
      Err(Error::FrameTooLarge(total, limit)) => {
        assert_eq!(total, u32::MAX as usize);
        assert_eq!(limit, startup_limit);
        Ok::<(), io::Error>(())
      }
      _ => Err(io::Error::other("oversized startup must be rejected")),
    }
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let mut head = Vec::with_capacity(8);
    head.extend_from_slice(&u32::MAX.to_be_bytes());
    head.extend_from_slice(&STARTUP_CODE.to_be_bytes());
    send(&mut io, head).await?;
    Ok(())
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn truncated_cancel_request_is_rejected() -> io::Result<()> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    assert!(matches!(
      listener.accept().await,
      Err(Error::StartupTooShort(8))
    ));
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let mut head = Vec::with_capacity(8);
    head.extend_from_slice(&8u32.to_be_bytes());
    head.extend_from_slice(&CANCEL_CODE.to_be_bytes());
    send(&mut io, head).await?;
    Ok(())
  };

  hio::try_join(server, client).await?;
  Ok(())
}

#[hio::test]
async fn cancel_request_is_classified() -> io::Result<()> {
  const PID: u32 = 7;
  const SECRET: [u8; 4] = 0xDEAD_BEEF_u32.to_be_bytes();
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    match listener.accept().await? {
      Incoming::Cancel(req) => {
        assert_eq!(req.pid, PID);
        assert_eq!(req.secret_slice(), SECRET.as_slice());
        Ok::<(), io::Error>(())
      }
      Incoming::Conn(_) => panic!("a cancel packet must not open a session"),
    }
  };

  let client = async move {
    let mut io = connect(addr).await?;
    let mut pkt = Vec::with_capacity(CANCEL_PKT_LEN as usize);
    pkt.extend_from_slice(&CANCEL_PKT_LEN.to_be_bytes());
    pkt.extend_from_slice(&CANCEL_CODE.to_be_bytes());
    pkt.extend_from_slice(&PID.to_be_bytes());
    pkt.extend_from_slice(&SECRET);
    send(&mut io, pkt).await?;
    Ok(())
  };

  hio::try_join(server, client).await?;
  Ok(())
}
