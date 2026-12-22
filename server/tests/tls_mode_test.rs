//! `TlsMode` negotiation: zero-certificate plaintext, mixed, and TLS-only.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_net::TlsAcceptorSlot;
use anydb_pg_net::{Error, NetCfg, PgStream, StreamCfg, connect_tcp};
use anydb_pg_server::{Incoming, Listener};
use hio::{current_net_core, tcp::connect, tls::TlsConnector};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_conn::{IoStream, TlsMode, TlsSource};
use hio_exec::timeout;
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

const STARTUP_CODE: u32 = 0x0003_0000;
const USER: &str = "postgres";

struct Material {
  cert_der: Vec<u8>,
  key_der: Vec<u8>,
  cert: CertificateDer<'static>,
  name: String,
}

impl Material {
  fn new(name: &str) -> io::Result<Self> {
    let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec![name.to_owned()])
      .map_err(|_| io::Error::other("certificate generation"))?;
    let cert_der = cert.der().to_vec();
    Ok(Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
      name: name.to_owned(),
    })
  }

  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

fn client_cfg(material: &Material) -> ClientConfig {
  let mut root = RootCertStore::empty();
  let _ = root.add(material.cert.clone());
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

fn startup_message() -> Vec<u8> {
  let mut body = Vec::with_capacity(32);
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0");
  body.extend_from_slice(USER.as_bytes());
  body.push(0);
  body.push(0);
  let mut out = Vec::with_capacity(body.len() + 4);
  out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes());
  out.extend_from_slice(&body);
  out
}

#[hio::test]
async fn disabled_mode_starts_without_certificates_and_declines_ssl() -> io::Result<()> {
  let cfg = NetCfg {
    tls: None,
    tls_mode: TlsMode::Disabled,
    ..NetCfg::default()
  };
  assert_eq!(cfg.effective_tls_mode(), TlsMode::Disabled);
  // An `Allow` configuration without material also starts with zero certs.
  assert_eq!(NetCfg::default().effective_tls_mode(), TlsMode::Disabled);

  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    let body = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing frame"))?
      .body
      .to_vec();
    conn.write_frame(b'Z', &body).await?;
    conn.flush().await?;
    Ok(())
  };
  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    if stream.request_ssl().await.map_err(io::Error::other)? {
      return Err(io::Error::other("SSLRequest must be declined"));
    }
    stream.io_mut().write_all(startup_message()).await.0?;
    stream
      .push_frame(b'Q', b"hello\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    let frame = stream.read_frame().await.map_err(io::Error::other)?;
    let frame = frame.ok_or_else(|| io::Error::other("missing echo"))?;
    if frame.tag != b'Z' || frame.body != b"hello\0" {
      return Err(io::Error::other("unexpected echo"));
    }
    Ok(())
  };
  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("plaintext exchange timed out"))??;
  Ok(())
}

#[hio::test]
async fn require_mode_rejects_a_plaintext_startup_with_28000() -> io::Result<()> {
  let material = Material::new("require.local")?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  let cfg = NetCfg {
    tls: Some(slot),
    tls_mode: TlsMode::Require,
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    match listener.accept().await {
      Err(err @ Error::TlsRequired) => {
        assert_eq!(err.sqlstate(), Some("28000"));
        Ok(())
      }
      _ => Err(io::Error::other("plaintext startup must be rejected")),
    }
  };
  let client = async move {
    let tcp = connect(addr).await?;
    let mut stream = PgStream::with_pool(
      IoStream::Tcp(tcp),
      StreamCfg::default(),
      current_net_core().shared_pool(),
    );
    stream.io_mut().write_all(startup_message()).await.0?;
    Ok(())
  };
  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("plaintext rejection timed out"))??;
  Ok(())
}

#[hio::test]
async fn require_mode_without_certificates_declines_ssl_then_rejects_startup() -> io::Result<()> {
  let cfg = NetCfg {
    tls: None,
    tls_mode: TlsMode::Require,
    ..NetCfg::default()
  };
  assert_eq!(cfg.effective_tls_mode(), TlsMode::Require);
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    match listener.accept().await {
      Err(Error::TlsRequired) => Ok(()),
      _ => Err(io::Error::other("plaintext startup must be rejected")),
    }
  };
  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    if stream.request_ssl().await.map_err(io::Error::other)? {
      return Err(io::Error::other(
        "no certificate means SSLRequest is declined",
      ));
    }
    stream.io_mut().write_all(startup_message()).await.0?;
    Ok(())
  };
  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("require-without-cert timed out"))??;
  Ok(())
}

#[hio::test]
async fn allow_mode_serves_plaintext_and_tls_on_one_listener() -> io::Result<()> {
  let material = Material::new("allow.local")?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  let cfg = NetCfg {
    tls: Some(slot),
    tls_mode: TlsMode::Allow,
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let root = client_cfg(&material);
  let name = material.name.clone();

  let server = async move {
    let mut tls_flag_li = Vec::new();
    for _ in 0..2 {
      let conn = match listener.accept().await {
        Ok(Incoming::Conn(conn)) => conn,
        _ => return Err(io::Error::other("expected a session")),
      };
      let mut conn = *conn;
      tls_flag_li.push(conn.stream.io().is_tls());
      conn.read_startup().await?;
      let body = conn
        .read_frame()
        .await?
        .ok_or_else(|| io::Error::other("missing frame"))?
        .body
        .to_vec();
      conn.write_frame(b'Z', &body).await?;
      conn.flush().await?;
    }
    tls_flag_li.sort_unstable();
    if tls_flag_li != [false, true] {
      return Err(io::Error::other("one plain and one TLS session expected"));
    }
    Ok(())
  };

  let plain_addr = addr;
  let plain = async move {
    let mut stream = connect_tcp(
      &plain_addr.ip().to_string(),
      plain_addr.port(),
      StreamCfg::default(),
    )
    .await
    .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    stream
      .push_frame(b'Q', b"plain\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    let frame = stream.read_frame().await.map_err(io::Error::other)?;
    if frame.is_none_or(|frame| frame.body != b"plain\0") {
      return Err(io::Error::other("plain echo"));
    }
    Ok(())
  };

  let tls_addr = addr;
  let tls = async move {
    let mut stream = connect_tcp(
      &tls_addr.ip().to_string(),
      tls_addr.port(),
      StreamCfg::default(),
    )
    .await
    .map_err(io::Error::other)?;
    if !stream.request_ssl().await.map_err(io::Error::other)? {
      return Err(io::Error::other("TLS must be accepted"));
    }
    let IoStream::Tcp(tcp) = stream.into_inner() else {
      return Err(io::Error::other("plain transport"));
    };
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(&name, tcp)
      .await
      .map_err(io::Error::other)?;
    let mut stream = PgStream::with_pool(
      IoStream::Tls(tls),
      StreamCfg::default(),
      current_net_core().shared_pool(),
    );
    stream.io_mut().write_all(startup_message()).await.0?;
    stream
      .push_frame(b'Q', b"tls\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    let frame = stream.read_frame().await.map_err(io::Error::other)?;
    if frame.is_none_or(|frame| frame.body != b"tls\0") {
      return Err(io::Error::other("tls echo"));
    }
    Ok(())
  };

  timeout(Duration::from_secs(20), async {
    let (..) = hio::try_join(server, async { hio::try_join(plain, tls).await }).await?;
    Ok::<(), io::Error>(())
  })
  .await
  .map_err(|_| io::Error::other("mixed negotiation timed out"))??;
  Ok(())
}

#[hio::test]
async fn require_mode_still_accepts_a_plaintext_cancel_request() -> io::Result<()> {
  const CANCEL_CODE: u32 = 0x04D2_162E;
  let material = Material::new("cancel.local")?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  let cfg = NetCfg {
    tls: Some(slot),
    tls_mode: TlsMode::Require,
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    match listener.accept().await {
      Ok(Incoming::Cancel(req)) => {
        if req.pid != 77 || req.secret_slice() != [9, 8, 7, 6] {
          return Err(io::Error::other("unexpected cancel payload"));
        }
        Ok(())
      }
      _ => Err(io::Error::other("cancel request must not require TLS")),
    }
  };
  let client = async move {
    let mut packet = Vec::with_capacity(16);
    packet.extend_from_slice(&16_u32.to_be_bytes());
    packet.extend_from_slice(&CANCEL_CODE.to_be_bytes());
    packet.extend_from_slice(&77_u32.to_be_bytes());
    packet.extend_from_slice(&[9, 8, 7, 6]);
    let mut stream = connect(addr).await?;
    stream.write_all(packet).await.0?;
    Ok(())
  };
  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("cancel under require timed out"))??;
  Ok(())
}

#[hio::test]
async fn idle_tls_stream_with_buffered_records_is_not_dehydrated() -> io::Result<()> {
  let material = Material::new("idle.local")?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  let cfg = NetCfg {
    tls: Some(slot),
    tls_mode: TlsMode::Allow,
    stream: StreamCfg {
      read_chunk: 7,
      ..StreamCfg::default()
    },
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let root = client_cfg(&material);
  let name = material.name.clone();

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    let first = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing first frame"))?
      .body
      .to_vec();
    if first != b"a\0" {
      return Err(io::Error::other("unexpected first frame"));
    }
    match conn.into_idle() {
      Err(Error::IdleWouldBlock) => Ok(()),
      _ => Err(io::Error::other(
        "a TLS stream with buffered records must not dehydrate",
      )),
    }
  };

  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    if !stream.request_ssl().await.map_err(io::Error::other)? {
      return Err(io::Error::other("TLS must be accepted"));
    }
    let IoStream::Tcp(tcp) = stream.into_inner() else {
      return Err(io::Error::other("plain transport"));
    };
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(&name, tcp)
      .await
      .map_err(io::Error::other)?;
    let mut stream = PgStream::with_pool(
      IoStream::Tls(tls),
      StreamCfg::default(),
      current_net_core().shared_pool(),
    );
    stream.io_mut().write_all(startup_message()).await.0?;
    stream.push_frame(b'Q', b"a\0").map_err(io::Error::other)?;
    stream
      .push_frame(b'Q', &[b'x'; 24])
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    Ok(())
  };

  timeout(Duration::from_secs(20), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("buffered TLS idle test timed out"))??;
  Ok(())
}
