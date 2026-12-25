//! Per-core PostgreSQL listener front end over [`anydb_net::CoreServer`].
//!
//! The generic driver owns acceptance, idle dehydration, inline serving, the
//! one-hertz sweep and graceful shutdown. This module implements
//! [`anydb_spi_net::ProtocolServerSpi`] for the PostgreSQL wire protocol and a [`CoreHook`]
//! that releases admission slots and delivers the shutdown diagnostic.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  marker::PhantomData,
  net::IpAddr,
  time::Duration,
};
use std::{borrow::Cow, io::Error as IoError, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, PgDiag, TimeoutKind};
use anydb_net::{
  CancelRegistry, CancelReq, CoreServer, PID_NODE_MASK, ResumedConn as NetResumedConn,
  SessionIdentityTable, Shutdown, is_local_pid, is_valid_session_pid, pid_node_id,
};
use anydb_pg_err::{
  SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_CANNOT_CONNECT_NOW,
  SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_CATALOG_NAME,
  SQLSTATE_TOO_MANY_CONNECTIONS,
};
use anydb_pg_net::{Conn, Error as AnydbPgNetError, IdleState, StreamCfg};
use anydb_pg_proto::{
  AuthLookup, BeMessage, CLIENT_ENCODING, DATE_STYLE, INTEGER_DATETIMES, PgResult, ReplHandlerSpi,
  SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS, Severity,
  SqlSessionSpi, TIME_ZONE, TransactionStatus,
};
use anydb_spi_tenant::{ConnLease, EngineAuthSpi, SessionIdentity};
use hio::{Either, current_net_core, rt::tuning::SchedGroup, select, try_spawn_local_in};
use hio_conn::{CoreCfg, CoreStat, IoStream};
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, AbortToken};
use ihash::HashMap;

use crate::{
  ADMIN_SHUTDOWN_MSG, auth,
  cancel::{self, CancelCfg, CancelMatch, CancelRateLimiter, PidAlloc, register_active},
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  encode,
  error::{Error, Result},
  guc,
  hot::HotTenantTracker,
  idle::PgIdleSession,
  idle_pool::IdlePoolGroup,
  listener::Listener,
  query::PrepTable,
  session::{
    ActiveSession,
    seed::{ActiveCancel, RunEnd, SessionSeed, pinned},
  },
  startup::{ServerCfg, StartupReq},
};

mod handler;
mod login;

pub use handler::PgHandler;
use handler::PgHook;

/// Creates the engine-side handles of one authenticated session.
pub trait SessionOpenSpi {
  /// Executor handle of one session.
  type Session: SqlSessionSpi;
  /// Replication handler of one replication connection.
  type Repl: ReplHandlerSpi;

  /// Opens the executor session.
  fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> impl Future<Output = PgResult<Self::Session>>;

  /// Opens the replication handler.
  fn open_repl(&self, auth: &SessionIdentity) -> impl Future<Output = PgResult<Self::Repl>>;
}

impl<O> SessionOpenSpi for &mut O
where
  O: SessionOpenSpi,
{
  type Session = O::Session;
  type Repl = O::Repl;

  async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    (**self).open_session(auth, bypass_rls).await
  }

  async fn open_repl(&self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    (**self).open_repl(auth).await
  }
}

/// `ParameterStatus` values in the PostgreSQL 19 startup order.
const PARAM_BURST: [(&str, &str); 11] = [
  ("server_version", SERVER_VERSION),
  ("server_version_num", SERVER_VERSION_NUM),
  ("server_encoding", SERVER_ENCODING),
  ("client_encoding", CLIENT_ENCODING),
  ("DateStyle", DATE_STYLE),
  ("TimeZone", TIME_ZONE),
  ("integer_datetimes", INTEGER_DATETIMES),
  ("standard_conforming_strings", STANDARD_CONFORMING_STRINGS),
  ("default_transaction_read_only", "off"),
  ("in_hot_standby", "off"),
  ("IntervalStyle", guc::INTERVAL_STYLE),
];

/// SCRAM iteration count reported in `ParameterStatus`.
const SCRAM_ITERATION_CNT: &str = "4096";

/// Startup parameters forwarded to the executor as session GUCs.
const STARTUP_GUC_LI: &[&str] = &[
  "application_name",
  "client_encoding",
  "DateStyle",
  "TimeZone",
  "search_path",
  "standard_conforming_strings",
  "extra_float_digits",
  "session_replication_role",
  "statement_timeout",
  "lock_timeout",
  "idle_in_transaction_session_timeout",
  "default_transaction_read_only",
  "IntervalStyle",
];

/// `ReadyForQuery('I')` frame emitted by an in-place `Sync`.
const READY_IDLE: [u8; 6] = *b"Z\0\0\0\x05I";
/// Smallest valid frame length field, which covers only itself.
const MIN_FRAME_LEN: usize = 4;
/// Bounded time allowed to write a rejection diagnostic to a slow peer.
const REJECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded backoff after a cluster listener fails and marks itself invalid.
///
/// The listener rebuilds itself on its next poll, so the driver only waits out
/// a failed rebuild instead of re-polling a dead stream in a tight loop.
const LISTENER_BACKOFF: Duration = Duration::from_millis(500);
/// A poll completing within this window counts as an instant quiet completion.
///
/// A healthy CDC feed parks inside its poll until the next change arrives, so
/// even a burst of signals takes longer than this per poll cycle.
const LISTENER_FAST_POLL: Duration = Duration::from_millis(10);
/// Instant completions tolerated before the loop inserts a bounded backoff.
const LISTENER_SPIN_LIMIT: u32 = 4;
/// Backoff that replaces a pure `yield_now` spin on a quietly returning feed.
const LISTENER_SPIN_BACKOFF: Duration = Duration::from_millis(20);

/// Phantom marker binding the session and replication types.
type PairMark<S, R> = PhantomData<fn() -> (S, R)>;

/// One server core.
pub struct Server<S, R, A, H> {
  /// Listener and session policy.
  cfg: ServerCfg,
  /// Compute node id stamped into wire backend pids.
  node_id: u32,
  /// Login metadata resolver shared by every handshake of this core.
  auth: A,
  /// Cancel router and inbox.
  cancel: Option<CancelCfg>,
  /// Per-core table sharing equal authenticated identities across connections.
  identities: SessionIdentityTable,
  /// Active cancel registry.
  registry: CancelRegistry,
  /// Shared parked-slot tables of this worker core's listeners.
  idle_group: IdlePoolGroup,
  /// Per-source limit on cross-node cancel forwarding.
  cancel_rate: Rc<RefCell<CancelRateLimiter>>,
  /// Frame-channel tuning of the listener, reused when a parked transport is
  /// rehydrated by the shutdown or idle-timeout sweep.
  stream: Cell<StreamCfg>,
  /// Backend process id allocator.
  pid: RefCell<PidAlloc>,
  /// Reserved lease of every live connection, keyed by backend pid.
  guard_map: Rc<RefCell<HashMap<u32, ConnLease>>>,
  /// Driver connection identifier to backend process id.
  id_pid: Rc<RefCell<HashMap<u64, u32>>>,
  /// Live connection counters published to the daemon.
  stat: CoreStat,
  /// Constant-memory HeavyKeeper hot-tenant telemetry of this core.
  hot: HotTenantTracker,
  /// Set when the core enters graceful shutdown.
  shutting_down: Rc<Cell<bool>>,
  /// Node-level cluster listener builder.
  cluster: H,
  /// Session and replication types.
  marker: PairMark<S, R>,
}

impl<S, R, A, H> Server<S, R, A, H>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
{
  /// Creates a server on the calling core with the mandatory cluster hook.
  ///
  /// # Errors
  ///
  /// Returns a state failure when the node id is outside `1..=PID_NODE_MASK`,
  /// when the listener core exceeds the pid core field, or when the
  /// operating-system CSPRNG cannot produce the per-process cancel key.
  pub fn new(cfg: ServerCfg, auth: A, cancel: Option<CancelCfg>, cluster: H) -> Result<Self> {
    if !(1..=PID_NODE_MASK).contains(&cfg.node_id) {
      return Err(Error::State(
        "server node id is outside the wire node field",
      ));
    }
    let core = cancel.as_ref().map_or(0, |cancel| cancel.core);
    let node_id = cfg.node_id;
    let registry =
      CancelRegistry::new().map_err(|_| Error::State("operating-system CSPRNG unavailable"))?;
    let pid = PidAlloc::new(core, node_id)?;
    Ok(Self {
      cfg,
      node_id,
      auth,
      cancel,
      identities: SessionIdentityTable::new(),
      registry,
      idle_group: IdlePoolGroup::default(),
      cancel_rate: Rc::new(RefCell::new(CancelRateLimiter::default())),
      stream: Cell::new(StreamCfg::default()),
      pid: RefCell::new(pid),
      guard_map: Rc::new(RefCell::new(HashMap::default())),
      id_pid: Rc::new(RefCell::new(HashMap::default())),
      stat: CoreStat::new(),
      hot: HotTenantTracker::default(),
      shutting_down: Rc::new(Cell::new(false)),
      cluster,
      marker: PhantomData,
    })
  }

  /// Shares one cancel registry across sibling listeners of the same core.
  ///
  /// Plain TCP, TLS TCP and the Unix socket of one worker core run on one
  /// engine. Sharing the registry lets a cancel row consumed by any of their
  /// listeners wake a session registered by another, and keeps their wire pid
  /// spaces disjoint.
  #[must_use]
  pub fn with_cancel_registry(mut self, registry: CancelRegistry) -> Self {
    self.registry = registry;
    self
  }

  /// Cancel registry shared with the sibling listeners of this core.
  #[doc(hidden)]
  #[must_use]
  pub fn cancel_registry(&self) -> CancelRegistry {
    self.registry.clone()
  }

  /// Shares the parked-slot group across sibling listeners of one worker core.
  #[must_use]
  pub fn with_idle_group(mut self, idle_group: IdlePoolGroup) -> Self {
    self.idle_group = idle_group;
    self
  }

  /// Shared parked-slot group of this server's worker core.
  #[must_use]
  pub fn idle_group(&self) -> IdlePoolGroup {
    self.idle_group.clone()
  }

  /// Builds the node-level notification listener, or `None` when unwired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure of the application hook.
  pub async fn build_notify_listener(&mut self) -> Result<Option<H::Notify>> {
    self.cluster.notify_listener().await
  }

  /// Builds the cross-node cancel-signal listener, or `None` when unwired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure of the application hook.
  pub async fn build_cancel_listener(&mut self) -> Result<Option<H::Cancel>> {
    self.cluster.cancel_listener().await
  }

  /// Compute node id stamped into every wire backend pid.
  #[inline]
  pub const fn node_id(&self) -> u32 {
    self.node_id
  }

  /// Number of connections currently parked in the idle set.
  #[inline]
  pub fn idle_len(&self) -> usize {
    usize::try_from(self.stat.idle()).unwrap_or(usize::MAX)
  }

  /// Number of authenticated identities currently interned by this core.
  #[doc(hidden)]
  #[inline]
  pub fn interned_identity_cnt(&self) -> usize {
    self.identities.len()
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> CoreStat {
    self.stat.clone()
  }

  /// Clones the per-core HeavyKeeper hot-tenant tracker handle.
  #[inline]
  #[must_use]
  pub fn hot_tracker(&self) -> HotTenantTracker {
    self.hot.clone()
  }

  /// Tracked hot tenants of this core sorted descending by estimated query count.
  #[must_use]
  pub fn hot_tenants(&self) -> Vec<(String, u32)> {
    self.hot.top_tenants()
  }

  /// Current HeavyKeeper query frequency estimate for `tenant_id` on this core.
  #[inline]
  #[must_use]
  pub fn hot_tenant_estimate(&self, tenant_id: u64) -> u32 {
    self.hot.estimate_tenant(tenant_id)
  }

  /// Halves all per-core HeavyKeeper hot-tenant counters using portable SIMD decay.
  #[inline]
  pub fn decay_hot_tenants(&self) {
    self.hot.decay();
  }

  /// Fixed memory footprint of the per-core HeavyKeeper bucket and heap storage.
  #[inline]
  #[must_use]
  pub fn hot_tracker_memory_bytes(&self) -> usize {
    self.hot.memory_bytes()
  }

  /// Serves accepted connections until shutdown.
  pub async fn run<O>(mut self, listener: Listener, stop: Shutdown, open: O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R> + 'static,
  {
    let notify_listener = self.build_notify_listener().await?;
    let cancel_listener = self.build_cancel_listener().await?;
    let (net_listener, net_cfg) = listener.into_raw();
    let cancel_port = self.cancel.as_mut().and_then(|cancel| cancel.port.take());
    let stat = self.stat.clone();
    let core_cfg = CoreCfg {
      idle_park_delay: self.cfg.idle_park_delay,
      deep_idle: self.cfg.deep_idle,
      idle_sweep: self.cfg.idle_sweep,
      idle_batch: self.cfg.idle_batch,
      shutdown_grace: self.cfg.shutdown_grace,
    };
    let listener_stop = stop.clone();
    self.stream.set(net_cfg.stream);
    let server = Rc::new(self);
    let handler = PgHandler {
      server: Rc::clone(&server),
      open,
      net: net_cfg,
    };
    let hook = PgHook {
      server: Rc::clone(&server),
    };
    let mut core =
      CoreServer::build(net_listener, handler, hook, core_cfg, stop).map_err(from_net_err)?;
    if let Some(port) = cancel_port {
      core = core.with_cancel(port);
    }
    core = core.with_stat(stat);
    server
      .idle_group
      .attach(core.idle_slot_handle(), core.idle_sweep_waker());
    spawn_notify_listener(notify_listener, listener_stop.clone());
    spawn_cancel_listener(cancel_listener, Rc::clone(&server), listener_stop);
    core.run().await.map_err(from_net_err)
  }

  /// Negotiates and runs one accepted connection.
  pub async fn serve_conn<O>(
    &mut self,
    conn: Conn,
    sni_host: Option<&str>,
    abort: &AbortToken,
    open: &mut O,
  ) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let Some(seed) = self.login_session(conn, sni_host, abort, open).await? else {
      return Ok(());
    };
    let pid = seed.pid;
    match ActiveSession::new(seed).run().await {
      Ok(end) => {
        self.finish_session(end).await;
        Ok(())
      }
      Err(err) => {
        // A session that fails outside its own cleanup path must still release
        // its connection quota and cancel entry.
        self.release_pid(pid).await;
        Err(err)
      }
    }
  }

  /// Sends `FATAL 57P01` to one parked connection and closes it.
  pub(super) async fn terminate_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    stream: StreamCfg,
  ) {
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    self.drain_idle(resumed, &diag, stream).await;
  }

  /// Sends `FATAL 57P05` to one parked connection whose idle deadline elapsed.
  ///
  /// The executor session is never reopened: the parked connection is only
  /// rehydrated to carry the fatal diagnostic and is then closed.
  pub(super) async fn timeout_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    stream: StreamCfg,
  ) {
    let kind = TimeoutKind::IdleSession;
    let diag = PgDiag::new(kind.sqlstate(), kind.message());
    self.drain_idle(resumed, &diag, stream).await;
  }

  /// Rehydrates one parked transport, sends `diag` and closes it.
  async fn drain_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    diag: &PgDiag,
    stream: StreamCfg,
  ) {
    let NetResumedConn {
      id,
      io,
      tls,
      rx_prefix,
      session,
      ..
    } = resumed;
    let pid = session.pid;
    self.id_pid.borrow_mut().remove(&id);
    self.release_pid(pid).await;
    let mut conn = Conn::from_idle_prefixed(
      session.peer,
      IdleState {
        io,
        tls,
        cfg: stream,
        pool: current_net_core().shared_pool(),
      },
      &rx_prefix,
    );
    let _ = encode::send_diag(&mut conn, diag, Severity::Fatal);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
  }

  /// Dispatches one cancel request against this core's tables.
  ///
  /// An idle match verifies the parked secret only: a plain cancel never
  /// closes a parked session and aborts nothing, so no idle sweep is
  /// requested here. Parked termination travels through the trusted cluster
  /// path, which aborts the parked source and wakes the sweep itself.
  pub(super) fn dispatch_cancel(&self, req: &CancelReq) -> CancelMatch {
    let matched = cancel::dispatch(req, &self.registry, &self.idle_group);
    if matched == CancelMatch::Miss {
      log::debug!(
        "anydb_pg_server: rejected cancel request for pid {}",
        req.pid
      );
    }
    matched
  }

  /// Routes one protocol-level cancel frame that arrived on this core.
  ///
  /// A request already owned by this core is never forwarded through the hub,
  /// which would only loop back into the same mailbox. A pid stamped with
  /// another compute node must not be routed into this node's hub either.
  pub(super) fn route_cancel(&self, req: &CancelReq) -> bool {
    if self.dispatch_cancel(req) != CancelMatch::Miss {
      return true;
    }
    let Some(cancel) = &self.cancel else {
      return false;
    };
    if !is_local_pid(self.node_id, req.pid) {
      return false;
    }
    cancel.hub.owner_of(req.pid) != cancel.core && cancel.hub.route(req)
  }

  /// Compute node addressed by one wire pid, when it is not this node.
  ///
  /// The wire pid allocator stamps the node into the high bit field, so the
  /// decoder recovers it with a single shift and mask.
  pub(super) fn remote_cancel_node(&self, req: &CancelReq) -> Option<u32> {
    // A negative value (bit 31 set), a zero node field or the reserved
    // broadcast sequence can never name a remote session, so it is rejected
    // before it reaches the durable signal table.
    if !is_valid_session_pid(req.pid) {
      return None;
    }
    let target = pid_node_id(req.pid);
    (target != self.node_id).then_some(target)
  }

  /// Whether one source address may forward another cross-node cancel.
  ///
  /// A Unix-socket peer is local and trusted; a TCP flood is counted per source
  /// and shed once its window is exhausted.
  pub(super) fn cancel_rate_allow(&self, source: Option<IpAddr>) -> bool {
    source.is_none_or(|ip| self.cancel_rate.borrow_mut().allow(ip, Instant::now()))
  }

  /// Persists one authenticated wire cancel request for another compute node.
  pub(super) async fn forward_cancel(&self, target_node_id: u32, req: &CancelReq) -> Result<()> {
    self
      .cluster
      .forward_cancel(target_node_id, req.pid, req.secret_slice())
      .await
  }

  /// Releases one admission lease acquired during login.
  async fn release_guard(&self, lease: ConnLease) {
    if let Err(err) = pinned(|| self.auth.release_conn_lease(lease)).await {
      log::debug!("anydb_pg_server: connection lease release failed: {err:?}");
    }
  }

  /// Releases one connection slot and its active cancel registration.
  pub(super) async fn release_pid(&self, pid: u32) {
    let guard = self.guard_map.borrow_mut().remove(&pid);
    self.registry.remove(pid);
    if let Some(guard) = guard {
      self.release_guard(guard).await;
    }
  }

  /// Parks or releases one finished session.
  async fn finish_session(&mut self, end: RunEnd) {
    match end {
      RunEnd::Closed { pid } => self.release_pid(pid).await,
      RunEnd::Idle(park) => {
        // A direct `serve_conn` caller owns no idle pool, so the drained
        // transport is dropped and the connection closes.
        self.release_pid(park.session.pid).await;
      }
    }
  }
}

/// One listener task driven by the shared stop, backoff and yield loop.
trait ListenerTask {
  /// Polls the listener once and dispatches any queued signal.
  fn poll_once(&mut self) -> impl Future<Output = Result<()>>;

  /// Diagnostic label used when the poll fails.
  fn label(&self) -> &'static str;
}

/// Node-level notification listener task.
struct NotifyTask<N>(N);

impl<N: NotifyListenerSpi> ListenerTask for NotifyTask<N> {
  async fn poll_once(&mut self) -> Result<()> {
    self.0.poll().await
  }

  fn label(&self) -> &'static str {
    "notify"
  }
}

/// Cross-node cancel listener task with its dispatch side.
struct CancelTask<C, S, R, A, H> {
  listener: C,
  server: Rc<Server<S, R, A, H>>,
}

impl<C, S, R, A, H> ListenerTask for CancelTask<C, S, R, A, H>
where
  C: CancelListenerSpi,
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
{
  async fn poll_once(&mut self) -> Result<()> {
    let result = self.listener.poll().await;
    // Every signal decoded before a failing delete must still reach the
    // tables instead of waiting for the retry after the backoff.
    drain_cancel_batch(&mut self.listener, &self.server);
    result
  }

  fn label(&self) -> &'static str {
    "cancel"
  }
}

/// Drives one listener task until shutdown.
///
/// Both node-level listeners share this loop: the listener itself waits for the
/// next change, a failed poll backs off for a bounded interval, and a quiet
/// listener yields so it never spins the worker core.
async fn drive_listener<L: ListenerTask>(mut task: L, stop: Shutdown) {
  // Consecutive instant completions mean the feed reports a quiet or ended
  // stream instead of parking on the next change; the loop then swaps the
  // cooperative yield for a bounded backoff instead of burning the core.
  let mut spin_cnt = 0_u32;
  loop {
    // The poll futures are large; box them so the task state machine stays
    // within a default worker stack frame.
    let started = Instant::now();
    let poll = Box::pin(task.poll_once());
    match select(poll, stop.wait()).await {
      Either::Left(Ok(())) => {
        if started.elapsed() < LISTENER_FAST_POLL {
          spin_cnt = spin_cnt.saturating_add(1);
        } else {
          spin_cnt = 0;
        }
        if spin_cnt >= LISTENER_SPIN_LIMIT {
          spin_cnt = 0;
          if let Either::Left(()) = select(stop.wait(), sleep(LISTENER_SPIN_BACKOFF)).await {
            break;
          }
          continue;
        }
      }
      Either::Left(Err(err)) => {
        log::debug!(
          "anydb_pg_server: {} listener poll failed: {err:?}",
          task.label()
        );
        if let Either::Left(()) = select(stop.wait(), sleep(LISTENER_BACKOFF)).await {
          break;
        }
      }
      Either::Right(()) => break,
    }
    if stop.hit() {
      break;
    }
    hio::yield_now().await;
  }
}

/// Background scheduling group aligned with `anydb_net` (`id = 1`, share `250`).
///
/// Foreground OLTP sessions stay on `SchedGroup::DEFAULT` (`0`, share `1_000`);
/// groups `3..=7` stay reserved for per-organization WFQ shares.
const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(1) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Drives one optional node-level notification listener until shutdown.
fn spawn_notify_listener<N>(listener: Option<N>, stop: Shutdown)
where
  N: NotifyListenerSpi + 'static,
{
  let Some(listener) = listener else {
    return;
  };
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, drive_listener(NotifyTask(listener), stop))
  {
    log::debug!("anydb_pg_server: failed to spawn notify listener: {err}");
  }
}

/// Drives one optional cross-node cancel listener and forwards its pids.
fn spawn_cancel_listener<S, R, A, H, C>(
  listener: Option<C>,
  server: Rc<Server<S, R, A, H>>,
  stop: Shutdown,
) where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  C: CancelListenerSpi + 'static,
{
  let Some(listener) = listener else {
    return;
  };
  if let Err(err) = try_spawn_local_in(
    BACKGROUND_GROUP,
    drive_listener(CancelTask { listener, server }, stop),
  ) {
    log::debug!("anydb_pg_server: failed to spawn cancel listener: {err}");
  }
}

/// Dispatches every cancel signal queued by the latest listener poll.
fn drain_cancel_batch<S, R, A, H, C>(listener: &mut C, server: &Server<S, R, A, H>)
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  C: CancelListenerSpi,
{
  // A wire-secret signal carries no registry entry of its own; the server
  // verifies it against the active and idle cancel tables.
  for wire in listener.take_wire_cancel_li() {
    let len = usize::from(wire.secret.len);
    let Some(secret) = wire.secret.bytes.get(..len) else {
      continue;
    };
    let Some(req) = CancelReq::new(wire.pid, secret) else {
      continue;
    };
    server.dispatch_cancel(&req);
  }
  for pid in listener.take_pid_li() {
    // The engine already delivered the signal to the parked entry with its
    // reason, so a plain cancel never closes a connection here; only an active
    // wire registration still needs its abort broadcast.
    server.registry.abort(pid);
  }
}

/// Converts a network-layer failure into the shared engine error.
fn from_net_err(err: anydb_net::Error) -> Error {
  Error::Net(Box::new(AnydbPgNetError::Io(IoError::other(
    err.to_string(),
  ))))
}

/// Converts a transport failure into the shared engine error.
fn net_to_base(err: anydb_pg_net::Error) -> BaseError {
  BaseError::Io(IoError::other(err.to_string()))
}

/// Converts a PostgreSQL server failure into the shared engine error without
/// flattening every category into an opaque string.
fn to_base(err: Error) -> BaseError {
  match err {
    Error::Net(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Proto(_) => BaseError::Protocol("wire protocol failure"),
    Error::Scram(_) => BaseError::Auth,
    Error::Buf(_) => BaseError::Codec("buffer"),
    Error::Io(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Startup(_) => BaseError::Protocol("startup failed"),
    Error::Login(_) => BaseError::Auth,
    Error::State(_) => BaseError::Internal("session state"),
    Error::CorruptRow(_) => BaseError::Codec("corrupt row"),
    Error::PayloadTooLong { .. } | Error::SavepointDepth => {
      BaseError::LimitExceeded("notification limit")
    }
    Error::InvalidChannel { .. } | Error::EmbeddedNul { .. } => {
      BaseError::InvalidParameter("notification field")
    }
    Error::MissingSavepoint => BaseError::Protocol("notification savepoint"),
    Error::Mesh(_) | Error::Wake => BaseError::Internal("worker wake"),
    Error::Store(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Cdc(err) => BaseError::Io(IoError::other(err.to_string())),
  }
}
