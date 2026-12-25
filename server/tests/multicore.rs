//! Two-core integration tests.
//!
//! One test binds the same TCP address on both cores with `bind_reused` and
//! serves plaintext, TLS and a local socket at the same time. The other routes
//! a `CancelRequest` from one core to the session registered on the other.

use std::{
  env, fs, io,
  net::{Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  sync::OnceLock,
  time::Duration,
};

use anydb_net::{
  CancelHub, CancelPort, CancelRegistry, CancelReq, Shutdown, TlsAcceptorSlot, serve_cancel,
};
use anydb_pg_net::{Conn, Error, NetCfg, PgStream, StreamCfg, connect_tcp, connect_uds};
use anydb_pg_server::Listener;
#[cfg(target_os = "macos")]
use hio::rt::run_each_unpinned_with;
use hio::{PlatDriver, current_net_core, net::AsyncReadable, tls::TlsConnector};
#[cfg(not(target_os = "macos"))]
use hio::{run_each, topo::Placement};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::{IoStream, ManagedFrameRead, TlsSource};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRentVec};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

/// Cores the symmetric tests configure.
const CORE_CNT: usize = 2;
/// PostgreSQL `StartupMessage` protocol version.
const STARTUP_CODE: u32 = 0x0003_0000;
/// User the startup messages name.
const USER: &str = "postgres";
/// Upper bound for one cross-core exchange.
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Addresses and certificate material shared by the symmetric cores.
struct Shared {
  /// Reused TCP address.
  tcp: SocketAddr,
  /// Local socket path owned by core zero.
  uds: PathBuf,
  /// Certificate source every core loads into its own acceptor.
  source: TlsSource,
  /// Trust anchor the clients verify.
  cert_der: Vec<u8>,
  /// DNS name the certificate covers.
  name: String,
}

/// Shared state of the listener test.
static SHARED: OnceLock<Shared> = OnceLock::new();
/// Non-blocking rendezvous between the two listener cores.
static SYNC: OnceLock<Gate> = OnceLock::new();
/// Cancel router of the cancel test.
static HUB: OnceLock<CancelHub> = OnceLock::new();
/// Per-core cancel receivers, each holding its port in a one-slot inbox.
static PORT_LI: OnceLock<Vec<MAsyncRx<mpmc::Ring<CancelPort>>>> = OnceLock::new();
/// Non-blocking rendezvous of the cancel test.
static CANCEL_SYNC: OnceLock<Gate> = OnceLock::new();

/// Two-core asynchronous rendezvous built from per-core channel pairs.
///
/// A blocking `Barrier` parks the whole OS thread, which also stops the per-core
/// event loop: a `SO_REUSEPORT` connection hashed to that core would then never
/// be accepted. Each core instead sends to the peer's inbox and awaits its own,
/// so the event loop keeps driving accepts while a core waits.
struct Gate {
  /// One sender per destination core.
  tx_li: Vec<MAsyncTx<mpmc::Seg<u8>>>,
  /// One receiver per owning core.
  rx_li: Vec<MAsyncRx<mpmc::Seg<u8>>>,
}

impl Gate {
  /// Builds one inbox per core.
  fn new(core_cnt: usize) -> Self {
    let mut tx_li = Vec::with_capacity(core_cnt);
    let mut rx_li = Vec::with_capacity(core_cnt);
    for _ in 0..core_cnt {
      let (tx, rx) = mpmc::unbounded_async::<u8>();
      tx_li.push(tx);
      rx_li.push(rx);
    }
    Self { tx_li, rx_li }
  }

  /// Wakes the peer and waits until the peer wakes this core.
  async fn wait(&self, core: usize) {
    let peer = (core + 1) % self.tx_li.len();
    self.tx_li[peer].send(0).await.expect("gate send");
    self.rx_li[core].recv().await.expect("gate recv");
  }
}

/// One generated self-signed certificate pair.
struct Material {
  /// Certificate bytes both sides can load.
  cert_der: Vec<u8>,
  /// PKCS#8 private key bytes.
  key_der: Vec<u8>,
  /// DNS name the certificate covers.
  name: String,
}

impl Material {
  /// Generates a self-signed certificate for `name`.
  fn new(name: &str) -> Self {
    let CertifiedKey { cert, signing_key } =
      generate_simple_self_signed(vec![name.to_owned()]).expect("self-signed certificate");
    Self {
      cert_der: cert.der().to_vec(),
      key_der: signing_key.serialize_der(),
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

/// Writes the whole buffer to the peer.
async fn send<S: AsyncWriteRentVec>(io: &mut S, bytes: Vec<u8>) -> io::Result<()> {
  io.write_all(bytes).await.0?;
  Ok(())
}

/// Client trust anchor over one certificate.
fn client_cfg(cert_der: &[u8]) -> ClientConfig {
  let mut root = RootCertStore::empty();
  root
    .add(CertificateDer::from(cert_der.to_vec()))
    .expect("trust anchor");
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

/// Echoes one startup packet and one frame of a negotiated connection.
async fn echo_one(mut conn: Conn) -> anydb_pg_net::Result<()> {
  let startup = conn.read_startup().await?;
  assert_eq!(startup.code, STARTUP_CODE);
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
  name: &str,
  cert_der: &[u8],
) -> anydb_pg_net::Result<PgStream<IoStream<PlatDriver>>> {
  let host = addr.ip().to_string();
  let mut stream = connect_tcp(&host, addr.port(), StreamCfg::default()).await?;
  assert!(stream.request_ssl().await?);
  let IoStream::Tcp(tcp) = stream.into_inner() else {
    return Err(Error::NotTcp);
  };
  let tls = TlsConnector::new(
    client_cfg(cert_der).into(),
    current_net_core().shared_pool(),
  )
  .connect(name, tcp)
  .await?;
  let pool = current_net_core().shared_pool();
  Ok(PgStream::with_pool(
    IoStream::Tls(tls),
    StreamCfg::default(),
    pool,
  ))
}

/// Waits until both cores reached the same phase of the listener test.
async fn rendezvous(core: usize) {
  while SYNC.get().is_none() {
    sleep(Duration::from_millis(2)).await;
  }
  SYNC.get().expect("gate").wait(core).await;
}

/// Runs one core of the symmetric listener test.
async fn serve_core(core: usize) -> io::Result<Vec<hio::JoinHandle<anydb_pg_net::Result<()>>>> {
  let tcp = if core == 0 {
    let material = Material::new("shared.local");
    let net = current_net_core();
    let slot = TlsAcceptorSlot::with_pool(material.source(), net.shared_pool())?;
    let cfg = NetCfg {
      tls: Some(slot),
      ..NetCfg::default()
    };
    let tcp = Listener::bind_tcp(net.clone(), (Ipv4Addr::LOCALHOST, 0), cfg)?;
    let path = env::temp_dir().join(format!(".anydb_pg_net_mc_{}.sock", process::id()));
    let _ = fs::remove_file(&path);
    let uds = Listener::bind_uds(net, &path, NetCfg::default())?;
    let _ = SHARED.set(Shared {
      tcp: tcp.tcp_addr()?,
      uds: path,
      source: material.source(),
      cert_der: material.cert_der,
      name: material.name,
    });
    let _ = SYNC.set(Gate::new(CORE_CNT));
    Some((tcp, Some(uds)))
  } else {
    while SHARED.get().is_none() {
      sleep(Duration::from_millis(2)).await;
    }
    let shared = SHARED.get().expect("shared configuration");
    let net = current_net_core();
    let slot = TlsAcceptorSlot::with_pool(shared.source.clone(), net.shared_pool())?;
    let cfg = NetCfg {
      tls: Some(slot),
      ..NetCfg::default()
    };
    Some((Listener::bind_tcp(net, shared.tcp, cfg)?, None))
  };

  let (tcp, uds) = tcp.expect("listener on every core");
  let stop = Shutdown::new();
  stop.arm().expect("arm shutdown signals");
  assert!(
    !stop.hit(),
    "arming shutdown signals must not trigger shutdown immediately"
  );
  let mut task_li = Vec::with_capacity(2);

  let tcp_stop = stop.clone();
  let tcp_task =
    hio::spawn_local(async move { tcp.serve(tcp_stop, async |conn| echo_one(conn).await).await });
  task_li.push(tcp_task);
  if let Some(uds) = uds {
    let uds_stop = stop.clone();
    task_li.push(hio::spawn_local(async move {
      uds.serve(uds_stop, async |conn| echo_one(conn).await).await
    }));
  }

  // Phase one: both listeners are bound and their accept loops are running.
  rendezvous(core).await;

  let shared = SHARED.get().expect("shared configuration");
  let mut plain = connect_tcp("127.0.0.1", shared.tcp.port(), StreamCfg::default()).await?;
  startup(&mut plain).await?;
  query(&mut plain, b"plain").await?;

  let mut tls = tls_dial(shared.tcp, &shared.name, &shared.cert_der).await?;
  startup(&mut tls).await?;
  query(&mut tls, b"tls").await?;

  if core == 0 {
    let mut local = connect_uds(&shared.uds, StreamCfg::default()).await?;
    startup(&mut local).await?;
    query(&mut local, b"uds").await?;
    drop(local);
  }
  drop(plain);
  drop(tls);

  // Phase two: every core finished its clients before the drain starts.
  rendezvous(core).await;
  let _ = fs::remove_file(&shared.uds);
  stop.trigger();
  Ok(task_li)
}

/// Runs `reuse_bind_serves_plain_tls_uds` unpinned on macOS (no hard CPU pinning)
/// and pinned on hosts that support hard CPU pinning.
#[test]
fn reuse_bind_serves_plain_tls_uds() -> io::Result<()> {
  let body = |ctx: hio::CoreCtx| async move {
    let task_li = serve_core(ctx.core_idx).await?;
    for task in task_li {
      task.await.expect("join")?;
    }
    Ok::<_, io::Error>(())
  };
  #[cfg(target_os = "macos")]
  let out = run_each_unpinned_with(CORE_CNT, |_, _, b| b, body)?;
  #[cfg(not(target_os = "macos"))]
  let out = run_each(CORE_CNT, Placement::Auto, body)?;
  for res in out {
    res?;
  }
  Ok(())
}

/// Waits until both cores created their cancel inbox.
async fn cancel_ready() {
  while PORT_LI.get().is_none() || CANCEL_SYNC.get().is_none() {
    sleep(Duration::from_millis(2)).await;
  }
}

#[test]
fn cancel_request_routes_across_cores() -> io::Result<()> {
  let body = |ctx: hio::CoreCtx| async move {
    let core = ctx.core_idx;
    if core == 0 {
      let (hub, port_li) = CancelHub::new(CORE_CNT).expect("valid core count");
      let _ = HUB.set(hub);
      let _ = PORT_LI.set(
        port_li
          .into_iter()
          .map(|port| {
            let (tx, rx) = mpmc::bounded_async::<CancelPort>(1);
            let _ = tx.try_send(port);
            rx
          })
          .collect(),
      );
      let _ = CANCEL_SYNC.set(Gate::new(CORE_CNT));
    }
    cancel_ready().await;

    let hub = HUB.get().expect("hub").clone();
    let port = PORT_LI.get().expect("ports")[core]
      .try_recv()
      .expect("core cancel port");
    let reg = CancelRegistry::new().expect("OS CSPRNG");
    let pid = hub.pid_for(core, 0).expect("core inside the hub");
    let secret = [0x5A_u8; 16];
    let token = reg.register(pid, &secret);
    assert_eq!(hub.owner_of(pid), core);

    let stop = Shutdown::new();
    let task_stop = stop.clone();
    let task_reg = reg.clone();
    let service = hio::spawn_local(async move {
      serve_cancel(port, task_reg, task_stop).await;
    });

    // Both registrations are in place before any request is routed.
    CANCEL_SYNC.get().expect("gate").wait(core).await;

    let other = (core + 1) % CORE_CNT;
    let req = CancelReq::new(hub.pid_for(other, 0).expect("core inside the hub"), &secret)
      .expect("cancel request");
    assert!(hub.route(&req));

    let aborted = timeout(EXCHANGE_TIMEOUT, async {
      while !token.is_aborted() {
        sleep(Duration::from_millis(2)).await;
      }
    })
    .await;
    assert!(
      aborted.is_ok(),
      "cancel request never reached the owning core"
    );

    stop.trigger();
    service.await.expect("join");
    Ok::<_, io::Error>(())
  };
  #[cfg(target_os = "macos")]
  let out = run_each_unpinned_with(CORE_CNT, |_, _, b| b, body)?;
  #[cfg(not(target_os = "macos"))]
  let out = run_each(CORE_CNT, Placement::Auto, body)?;
  for res in out {
    res?;
  }
  Ok(())
}

#[hio::test]
async fn pid_routing_survives_sequence_wrap() -> io::Result<()> {
  // A non-power-of-two count exposes the residue break of a wrapping product.
  let (hub, _port_li) = CancelHub::new(3).expect("valid core count");
  for seq in [0, 1, 42, u32::MAX / 2, u32::MAX - 1, u32::MAX] {
    for core in 0..3 {
      let pid = hub.pid_for(core, seq).expect("core inside the hub");
      assert_ne!(pid, 0, "pid must be nonzero");
      assert_eq!(hub.owner_of(pid), core, "pid {pid} left core {core}");
    }
  }
  Ok(())
}
