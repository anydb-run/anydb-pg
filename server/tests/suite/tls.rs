//! TLS negotiation modes, direct TLS and SNI-based org routing.

use std::{net::Ipv4Addr, time::Duration};

use anydb_net::{Shutdown, TlsAcceptorSlot};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::FeMessage;
use anydb_pg_server::{Listener, Server, ServerCfg};
use hio::{current_net_core, tcp::TcpStream};
use hio_cert::client::client_config_builder;
use hio_conn::{TlsMode, TlsSource};
use hio_exec::sleep;
use hio_tls::TlsConnector;
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{cfg, serve_one},
  hook::NoHook,
  repl::MockOpen,
};

use crate::support;

/// Host name covered by the generated certificate.
const HOST: &str = "acme.example.com";

/// One generated certificate pair.
struct Material {
  /// Certificate bytes.
  cert_der: Vec<u8>,
  /// PKCS#8 private key bytes.
  key_der: Vec<u8>,
  /// Parsed trust anchor.
  cert: CertificateDer<'static>,
}

impl Material {
  /// Generates a self-signed certificate for [`HOST`].
  fn new() -> Self {
    let CertifiedKey { cert, signing_key } =
      generate_simple_self_signed(vec![HOST.to_owned()]).expect("self-signed certificate");
    let cert_der = cert.der().to_vec();
    Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
    }
  }

  /// DER source understood by the acceptor slot.
  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

/// Client trust anchor over the generated certificate.
///
/// The connector takes the rustls configuration by `Into`, so the test keeps
/// the configuration value and never names the shared `Arc` itself.
fn client_cfg(material: &Material) -> ClientConfig {
  let mut root = RootCertStore::empty();
  root.add(material.cert.clone()).expect("trust anchor");
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

/// Binds a loopback listener with the supplied TLS material.
fn bind_tls(config: &ServerCfg, material: &Material) -> Listener {
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .expect("acceptor");
  let net = NetCfg {
    tls: Some(slot),
    ..NetCfg::default()
  };
  Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    config.listener_cfg(net),
  )
  .expect("bind")
}

#[hio::test]
async fn allow_mode_upgrades_ssl_request_and_routes_by_sni() {
  let material = Material::new();
  let config = ServerCfg {
    default_org: None,
    idle_park: false,
    ..cfg(false)
  };
  let listener = bind_tls(&config, &material);
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, Some(HOST)).await };
  let root = client_cfg(&material);
  let client = async move {
    let mut raw = Client::dial(addr).await.expect("dial");
    assert!(raw.request_ssl().await.expect("ssl request"));
    let tcp = raw.into_inner();
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(HOST, tcp)
      .await
      .expect("tls handshake");
    let mut client = Client::new(tls);
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn direct_tls_client_hello_is_accepted() {
  let material = Material::new();
  let config = ServerCfg {
    default_org: None,
    idle_park: false,
    ..cfg(false)
  };
  let listener = bind_tls(&config, &material);
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, Some(HOST)).await };
  let root = client_cfg(&material);
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("connect");
    // PostgreSQL 17 direct TLS: no `SSLRequest` byte first.
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(HOST, tcp)
      .await
      .expect("direct tls handshake");
    let mut client = Client::new(tls);
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn disabled_mode_declines_ssl_and_stays_plaintext() {
  let config = ServerCfg {
    tls_mode: TlsMode::Disabled,
    idle_park: false,
    ..cfg(false)
  };
  let listener = support::harness::bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    assert!(!client.request_ssl().await.expect("ssl request"));
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn listener_loop_routes_tls_sni_over_options_org() {
  let material = Material::new();
  let config = ServerCfg {
    default_org: None,
    idle_park: false,
    ..cfg(false)
  };
  let listener = bind_tls(&config, &material);
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  // Full `Server::run` loop, not the single-connection helper: this exercises
  // the `handle_incoming` path that must forward the SNI captured by `pg/net`.
  let server_task = async move {
    let open = MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let root = client_cfg(&material);
  let client_stop = stop.clone();
  let client = async move {
    let mut raw = Client::dial(addr).await.expect("dial");
    assert!(raw.request_ssl().await.expect("ssl request"));
    let tcp = raw.into_inner();
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(HOST, tcp)
      .await
      .expect("tls handshake");
    let mut client = Client::new(tls);
    // The option names a non-existent org; only SNI makes the login pass.
    let info = client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("options", "-c org=wrong"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("sni wins over options");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn userspace_tls_idle_wake_preserves_the_frame_stream() {
  let material = Material::new();
  let mut config = ServerCfg {
    default_org: None,
    idle_park: true,
    idle_sweep: Duration::from_millis(10),
    idle_park_delay: Duration::ZERO,
    ..cfg(false)
  };
  config.deep_idle = Duration::from_secs(30);
  let listener = bind_tls(&config, &material);
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };
  let root = client_cfg(&material);
  let client_stop = stop.clone();
  let client = async move {
    let mut raw = Client::dial(addr).await.expect("dial");
    assert!(raw.request_ssl().await.expect("ssl request"));
    let tcp = raw.into_inner();
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(HOST, tcp)
      .await
      .expect("tls handshake");
    let mut client = Client::new(tls);
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(client.frame().await.expect("set tag").tag(), b'C');
    assert_eq!(client.frame().await.expect("set ready").tag(), b'Z');

    // Park a userspace-TLS socket, then wake it: ciphertext must never reach
    // the plaintext frame buffer.
    sleep(Duration::from_millis(40)).await;
    client.query("SELECT 1").await.expect("select after park");
    assert_eq!(client.frame().await.expect("row desc").tag(), b'T');
    let row = client.frame().await.expect("row");
    assert_eq!(row.tag(), b'D');
    assert!(row.body().ends_with(b"1"));
    assert_eq!(client.frame().await.expect("select tag").tag(), b'C');
    assert_eq!(client.frame().await.expect("select ready").tag(), b'Z');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
