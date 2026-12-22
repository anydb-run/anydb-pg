//! Direct TLS negotiation: the first byte is a ClientHello, not an
//! `SSLRequest` packet.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_net::TlsAcceptorSlot;
use anydb_pg_net::{NetCfg, PgStream, StreamCfg};
use anydb_pg_server::{Incoming, Listener};
use hio::{current_net_core, tcp::connect, tls::TlsConnector};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_conn::{IoStream, TlsSource};
use hio_exec::timeout;
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

/// PostgreSQL `StartupMessage` protocol version.
const STARTUP_CODE: u32 = 0x0003_0000;
/// User the startup message names.
const USER: &str = "postgres";

/// Generated certificate material.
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

/// Encodes one startup message carrying only the `user` parameter.
fn startup_message() -> io::Result<Vec<u8>> {
  let mut body = Vec::with_capacity(32);
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0");
  body.extend_from_slice(USER.as_bytes());
  body.push(0);
  body.push(0);
  let len = u32::try_from(body.len() + 4).map_err(|_| io::Error::other("startup length"))?;
  let mut out = Vec::with_capacity(len as usize);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Client trust anchor over one certificate.
fn client_cfg(material: &Material) -> ClientConfig {
  let mut root = RootCertStore::empty();
  let _ = root.add(material.cert.clone());
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

#[hio::test]
async fn direct_tls_client_hello_upgrades_without_ssl_request() -> io::Result<()> {
  let material = Material::new("direct.local")?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  let cfg = NetCfg {
    tls: Some(slot),
    ..NetCfg::default()
  };
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
  let addr = listener.tcp_addr()?;
  let root = client_cfg(&material);
  let name = material.name.clone();
  let startup = startup_message()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    if !conn.stream.io().is_tls() {
      return Err(io::Error::other("direct TLS was not negotiated"));
    }
    if conn.sni_host() != Some("direct.local") {
      return Err(io::Error::other("missing direct TLS SNI host"));
    }
    let mut conn = *conn;
    conn.read_startup().await?;
    conn.wait_readable().await?;
    let body = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing frame"))?
      .body
      .to_vec();
    if conn.take_sni().as_deref() != Some("direct.local") {
      return Err(io::Error::other("take_sni missed SNI host"));
    }
    if conn.sni_host().is_some() {
      return Err(io::Error::other("take_sni did not consume SNI host"));
    }
    conn.write_frame(b'Z', &body).await?;
    conn.flush().await?;
    Ok(())
  };

  let client = async move {
    let tcp = connect(addr).await?;
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(&name, tcp)
      .await
      .map_err(io::Error::other)?;
    let pool = current_net_core().shared_pool();
    let mut stream = PgStream::with_pool(IoStream::Tls(tls), StreamCfg::default(), pool);
    stream.io_mut().write_all(startup).await.0?;
    stream.push_frame(b'Q', b"direct\0")?;
    stream.flush().await?;
    let frame = stream
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing echo"))?;
    if frame.tag != b'Z' || frame.body != b"direct\0" {
      return Err(io::Error::other("unexpected echo"));
    }
    Ok(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("direct TLS exchange timed out"))??;
  Ok(())
}
