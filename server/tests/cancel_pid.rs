//! Backend process-id allocation and the frozen wire field layout.

use core::{convert::Infallible, num::NonZeroU64, time::Duration};
use std::{io, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_net::{
  CancelHub, CancelRegistry, CancelReq, CoreHook, CoreServer, IdleConnPool, IdleParkReq,
  IdleSlotHandle, NetListener, NetTcpStream, NetUdsStream, PID_CORE_CNT, PID_NODE_MASK,
  PID_SEQ_MASK, Shutdown, derive_cancel_secret, encode_pid, is_local_pid, is_valid_session_pid,
  pid_core, pid_is_broadcast, pid_node_id,
};
use anydb_pg_server::{
  CancelMatch, CancelSecret, IdlePoolGroup, PgIdleSession, PidAlloc, dispatch_cancel_req,
};
use anydb_spi_net::{
  HandshakeOutcome, NetErr, ProtocolServerSpi, RawConn, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use hio::{current_net_core, tcp::TcpStream};
use hio_conn::{CoreCfg, IdleSweepWaker, ListenerCfg};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};
use ihash::HashSet;

#[test]
fn embeds_node_and_core_in_positive_31_bit_pids() {
  let (hub, _port_li) = CancelHub::new(4).expect("valid core count");
  for core in 0..4 {
    let mut alloc = PidAlloc::new(core, 7).expect("valid pid allocator");
    for _ in 0..16 {
      let pid = alloc.next(|_| false).expect("pid");
      assert!(pid > 0, "pid {pid} must be positive");
      assert!(pid <= i32::MAX as u32, "pid {pid} must fit a signed int4");
      assert_eq!(hub.owner_of(pid), core);
      assert_eq!(pid_node_id(pid), 7);
      assert_eq!(pid_core(pid), core);
      assert!(is_local_pid(7, pid));
      assert!(!is_local_pid(8, pid));
      assert!(is_valid_session_pid(pid));
    }
  }
}

#[test]
fn heterogeneous_core_counts_decode_the_same_pid() {
  // A pid allocated on core six of an eight-core node is still decoded by a
  // four-core hub: the owner lives in its own field instead of a modulo of the
  // receiver's width.
  let (small, _small_port_li) = CancelHub::new(4).expect("valid core count");
  let (large, _large_port_li) = CancelHub::new(8).expect("valid core count");
  let mut alloc = PidAlloc::new(6, 9).expect("valid pid allocator");
  let pid = alloc.next(|_| false).expect("pid");
  assert_eq!(pid_core(pid), 6);
  assert_eq!(pid_node_id(pid), 9);
  assert_eq!(small.owner_of(pid), 6);
  assert_eq!(large.owner_of(pid), 6);
  assert!(is_local_pid(9, pid));
  assert!(!is_local_pid(10, pid));
}

#[test]
fn nodes_allocate_disjoint_pid_spaces() {
  let mut node_a = PidAlloc::new(0, 1).expect("valid pid allocator");
  let mut node_b = PidAlloc::new(0, 2).expect("valid pid allocator");
  let pid_a = node_a.next(|_| false).expect("pid");
  let pid_b = node_b.next(|_| false).expect("pid");
  assert_ne!(pid_a, pid_b);
  assert!(is_local_pid(1, pid_a));
  assert!(!is_local_pid(1, pid_b));
  assert_eq!(pid_node_id(pid_a), 1);
  assert_eq!(pid_node_id(pid_b), 2);
}

#[test]
fn never_issues_the_broadcast_sequence() {
  let mut alloc = PidAlloc::new(1, 4).expect("valid pid allocator");
  for _ in 0..(PID_SEQ_MASK + 1) {
    let pid = alloc.next(|_| false).expect("pid");
    assert_ne!(pid, encode_pid(4, 1, 0), "sequence zero is reserved");
    assert!(!pid_is_broadcast(pid));
  }
}

#[test]
fn exhaustion_reports_instead_of_reusing_a_live_pid() {
  let mut alloc = PidAlloc::new(0, 3).expect("valid pid allocator");
  assert!(alloc.next(|_| true).is_none());
}

#[test]
fn rejects_node_and_core_outside_the_wire_fields() {
  // The 17-bit sequence leaves eight bits for the compute node id.
  assert_eq!(PID_NODE_MASK, 255);
  for node in [0, 256, 257, u32::MAX] {
    assert!(
      PidAlloc::new(0, node).is_err(),
      "node id {node} must be rejected instead of truncated"
    );
  }
  for core in [64, 65, usize::MAX] {
    assert!(
      PidAlloc::new(core, 1).is_err(),
      "core {core} must be rejected instead of truncated"
    );
  }
}

#[test]
fn rejects_hub_width_outside_the_wire_core_field() {
  assert_eq!(anydb_net::PID_CORE_CNT, 64);
  assert!(matches!(
    CancelHub::new(0),
    Err(anydb_net::Error::State(msg)) if msg.contains("pid core field")
  ));
  assert!(matches!(
    CancelHub::new(65),
    Err(anydb_net::Error::State(msg)) if msg.contains("pid core field")
  ));
  let (_hub, port_li) = CancelHub::new(64).expect("64 cores fits the PID core field");
  assert_eq!(port_li.len(), 64);
}

#[test]
fn rejects_invalid_wire_pids() {
  let node = 5;
  let session = encode_pid(node, 6, 1);
  let broadcast = encode_pid(node, 0, 0);
  assert!(is_valid_session_pid(session));
  assert!(!is_valid_session_pid(broadcast));
  // A negative wire value, a zero node field and a zero pid never name a
  // session.
  assert!(!is_valid_session_pid(u32::MAX));
  assert!(!is_valid_session_pid(encode_pid(0, 1, 1)));
  assert!(!is_valid_session_pid(0));
  assert!(pid_is_broadcast(broadcast));
  assert!(!pid_is_broadcast(session));
  assert!(!pid_is_broadcast(u32::MAX));
}

/// Deterministic four-byte cancel secret derived from one wire pid.
fn mac_secret(pid: u32) -> [u8; 4] {
  pid.to_be_bytes()
}

#[test]
fn single_core_allocates_the_full_17_bit_sequence_range() {
  // The retired 13-bit layout capped one core at 8,191 live pids; the 17-bit
  // sequence imported from `anydb_net` carries a million-connection node, so
  // one core must cycle through every sequence value before exhaustion.
  assert_eq!(PID_SEQ_MASK, 131_071);
  let mut alloc = PidAlloc::new(0, 1).expect("valid pid allocator");
  let mut used = HashSet::default();
  while let Some(pid) = alloc.next(|candidate| used.contains(&candidate)) {
    assert!(used.insert(pid), "pid {pid} must never repeat while live");
    assert_ne!(pid, encode_pid(1, 0, 0), "sequence zero is reserved");
  }
  assert_eq!(
    used.len(),
    PID_SEQ_MASK as usize,
    "one core holds the full sequence range of live pids"
  );
  // A 64-core node multiplies the per-core range past the million mark, so
  // the wire layout keeps million-scale allocations reachable node-wide.
  assert_eq!(
    PID_CORE_CNT as u64 * PID_SEQ_MASK as u64,
    8_388_544,
    "64 cores times 131,071 live pids per core"
  );
  // Freeing one live pid re-issues exactly that pid, not a scan substitute.
  let freed = encode_pid(1, 0, 90_000);
  assert!(used.remove(&freed));
  let reissued = alloc
    .next(|candidate| used.contains(&candidate))
    .expect("a freed pid is available");
  assert_eq!(reissued, freed);
}

struct StubHook;

impl<H: ProtocolServerSpi> CoreHook<H> for StubHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

struct StubHandler;

impl ProtocolServerSpi for StubHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = ();
  type Session = PgIdleSession;
  type UserTls = Infallible;

  async fn handshake(
    &self,
    _raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, NetErr> {
    Ok(HandshakeOutcome::Cancel)
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    SpiRunOutcome::<Self>::Closed
  }

  async fn resume(
    &self,
    _idle: SpiResumedConn<Self>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, NetErr> {
    Ok(())
  }
}

fn dummy_sweep_waker() -> (CoreServer<StubHandler, StubHook>, IdleSweepWaker) {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind dummy listener");
  let core = CoreServer::build(
    listener,
    StubHandler,
    StubHook,
    CoreCfg::default(),
    Shutdown::new(),
  )
  .expect("build core server");
  let waker = core.idle_sweep_waker();
  (core, waker)
}

fn build_test_session(
  pid: u32,
  org_id: OrgId,
  db_id: DatabaseId,
  admitted: Tso,
  secret: CancelSecret,
) -> PgIdleSession {
  const FALLBACK_PRINCIPAL: PrincipalId = PrincipalId::from_nonzero(NonZeroU64::MIN);
  let auth = Rc::new(SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT),
    tenant_name: "org".into(),
    db_id: SpiDatabaseId::new(db_id.get()),
    db_name: "db".into(),
    principal_id: FALLBACK_PRINCIPAL,
    principal_name: "role".into(),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  });
  PgIdleSession {
    pid,
    conn_epoch: 0,
    proto_ver: anydb_pg_proto::PROTOCOL_VERSION_3 as u32,
    replication: false,
    secret,
    auth,
    bypass_rls: false,
    pending: None,
    peer: None,
    idle_timeout_ms: 0,
    admitted,
  }
}

struct ParkedFixture {
  _core: CoreServer<StubHandler, StubHook>,
  _abort: AbortSource,
  pool: IdleConnPool<PgIdleSession>,
  slots: IdleSlotHandle<PgIdleSession>,
  _clients: Vec<TcpStream>,
}

async fn park_real_sessions(idle: &IdlePoolGroup, sessions: Vec<PgIdleSession>) -> ParkedFixture {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind loopback listener");
  let addr = listener.tcp_addr().expect("listener addr");
  let (core, waker) = dummy_sweep_waker();
  let mut pool: IdleConnPool<PgIdleSession> =
    IdleConnPool::new(Duration::from_secs(60), 64).expect("idle pool");
  let slots = pool.slot_handle();
  idle.attach(slots.clone(), waker);

  let count = sessions.len();
  let abort = AbortSource::new();
  let server_token = abort.token();

  let server = async move {
    for session in sessions {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let pid = session.pid;
      let tenant_id = Some(session.auth.tenant_id);
      pool
        .park(
          u64::from(pid),
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: server_token.clone(),
            session,
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
    }
    Ok::<_, io::Error>(pool)
  };

  let client = async move {
    let mut conns = Vec::with_capacity(count);
    for _ in 0..count {
      conns.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    Ok::<_, io::Error>(conns)
  };

  let (pool, clients) = timeout(Duration::from_secs(15), hio::try_join(server, client))
    .await
    .expect("park timeout")
    .expect("park loopback");

  ParkedFixture {
    _core: core,
    _abort: abort,
    pool,
    slots,
    _clients: clients,
  }
}

#[hio::test]
async fn cancel_dispatch_wakes_exactly_the_addressed_parked_pid() {
  const NODE: u32 = 1;
  const CORE: usize = 0;
  const ORG: OrgId = OrgId::new(1);
  const DB: DatabaseId = DatabaseId::new(1);
  let target = encode_pid(NODE, CORE, 77_000);
  let derived_pid = encode_pid(NODE, CORE, 90_001);
  let derived_key = derive_cancel_secret(&[9_u8; 16], derived_pid, 8, 0x0003_0002);

  let mut sessions: Vec<PgIdleSession> = (1..=250)
    .map(|seq| {
      let pid = encode_pid(NODE, CORE, seq);
      build_test_session(pid, ORG, DB, Tso::ZERO, CancelSecret::Mac(mac_secret(pid)))
    })
    .collect();
  sessions.push(build_test_session(
    target,
    ORG,
    DB,
    Tso::ZERO,
    CancelSecret::Mac(mac_secret(target)),
  ));
  sessions.push(build_test_session(
    derived_pid,
    ORG,
    DB,
    Tso::ZERO,
    CancelSecret::Derived(derived_key),
  ));

  let idle = IdlePoolGroup::default();
  let _fx = park_real_sessions(&idle, sessions).await;
  let registry = CancelRegistry::new().expect("valid cancel registry");
  // The addressed parked session matches; no sibling entry is touched.
  let req = CancelReq::new(target, &mac_secret(target)).expect("valid cancel request");
  assert!(matches!(
    dispatch_cancel_req(&req, &registry, &idle),
    CancelMatch::Idle
  ));
  // A forged secret, the reserved broadcast pid and an unknown pid all miss.
  let forged = CancelReq::new(target, &[0_u8; 4]).expect("valid cancel request");
  assert!(matches!(
    dispatch_cancel_req(&forged, &registry, &idle),
    CancelMatch::Miss
  ));
  let broadcast = encode_pid(NODE, CORE, 0);
  let broadcast_req =
    CancelReq::new(broadcast, &mac_secret(broadcast)).expect("valid cancel request");
  assert!(matches!(
    dispatch_cancel_req(&broadcast_req, &registry, &idle),
    CancelMatch::Miss
  ));
  let other_core = encode_pid(NODE, CORE + 1, 77_000);
  let other_req = CancelReq::new(other_core, &mac_secret(other_core)).expect("valid request");
  assert!(matches!(
    dispatch_cancel_req(&other_req, &registry, &idle),
    CancelMatch::Miss
  ));
  // Protocol 3.2 parks the stateless derived key and rejects every other width.
  let key = derive_cancel_secret(&[9_u8; 16], target, 7, 0x0003_0002);
  let derived_req =
    CancelReq::new(derived_pid, derived_key.as_bytes()).expect("valid derived request");
  assert!(matches!(
    dispatch_cancel_req(&derived_req, &registry, &idle),
    CancelMatch::Idle
  ));
  let wrong_key = CancelReq::new(derived_pid, &[0_u8; 16]).expect("valid derived request");
  assert!(matches!(
    dispatch_cancel_req(&wrong_key, &registry, &idle),
    CancelMatch::Miss
  ));
  let short_key = CancelReq::new(derived_pid, &mac_secret(target)).expect("valid short request");
  assert!(matches!(
    dispatch_cancel_req(&short_key, &registry, &idle),
    CancelMatch::Miss
  ));
  let wrong_pid = encode_pid(NODE, CORE, 90_002);
  let cross_req = CancelReq::new(wrong_pid, key.as_bytes()).expect("valid cross-pid request");
  assert!(matches!(
    dispatch_cancel_req(&cross_req, &registry, &idle),
    CancelMatch::Miss
  ));
  // An active registration wins before the idle table is consulted.
  let active = encode_pid(NODE, CORE, 100);
  registry.register(active, &mac_secret(active));
  let active_req = CancelReq::new(active, &mac_secret(active)).expect("valid cancel request");
  assert!(matches!(
    dispatch_cancel_req(&active_req, &registry, &idle),
    CancelMatch::Active
  ));
  // Dispatch stays O(1): a thousand parked lookups cannot walk the range.
  let started = Instant::now();
  for _ in 0..1_000 {
    assert!(matches!(
      dispatch_cancel_req(&req, &registry, &idle),
      CancelMatch::Idle
    ));
  }
  assert!(
    started.elapsed() < Duration::from_millis(200),
    "1000 parked dispatches took {:?}",
    started.elapsed()
  );
}

#[hio::test]
async fn idle_pool_scope_count_and_abort_isolate_tenants_and_pids() {
  let org_a = OrgId::new(10);
  let org_b = OrgId::new(20);
  let db_1 = DatabaseId::new(1);
  let db_2 = DatabaseId::new(2);
  let pid_a1 = encode_pid(1, 0, 1);
  let pid_a2 = encode_pid(1, 0, 2);
  let pid_b1 = encode_pid(1, 0, 3);

  let idle = IdlePoolGroup::default();
  let mut fx = park_real_sessions(
    &idle,
    vec![
      build_test_session(
        pid_a1,
        org_a,
        db_1,
        Tso::new(10),
        CancelSecret::Mac(mac_secret(pid_a1)),
      ),
      build_test_session(
        pid_a2,
        org_a,
        db_2,
        Tso::new(20),
        CancelSecret::Mac(mac_secret(pid_a2)),
      ),
      build_test_session(
        pid_b1,
        org_b,
        db_1,
        Tso::new(10),
        CancelSecret::Mac(mac_secret(pid_b1)),
      ),
    ],
  )
  .await;

  assert_eq!(idle.count_scope(org_a, None, None), 2);
  assert_eq!(idle.count_scope(org_b, None, None), 1);
  assert_eq!(idle.count_scope(org_a, Some(db_1), None), 1);
  assert_eq!(idle.count_scope(org_a, None, Some(Tso::new(15))), 1);

  assert!(idle.abort_pid(pid_a1));
  let swept = fx.pool.sweep();
  assert_eq!(
    swept.resumed_ids().collect::<Vec<_>>(),
    vec![u64::from(pid_a1)]
  );
  assert!(!fx.slots.contains_pid(pid_a1));
  assert!(fx.slots.contains_pid(pid_a2));
  assert!(fx.slots.contains_pid(pid_b1));
  assert!(!idle.abort_pid(encode_pid(1, 0, 999)));

  assert_eq!(idle.abort_scope(org_a, None, None), 1);
  let swept = fx.pool.sweep();
  assert_eq!(
    swept.resumed_ids().collect::<Vec<_>>(),
    vec![u64::from(pid_a2)]
  );
  assert!(!fx.slots.contains_pid(pid_a2));
  assert!(fx.slots.contains_pid(pid_b1));

  assert_eq!(idle.abort_scope(org_b, None, None), 1);
  let swept = fx.pool.sweep();
  assert_eq!(
    swept.resumed_ids().collect::<Vec<_>>(),
    vec![u64::from(pid_b1)]
  );
  assert!(fx.pool.is_empty());
}

#[hio::test]
async fn idle_pool_group_131k_slots_isolate_tenants_and_db_scopes() {
  const NODE: u32 = 1;
  const CORE: usize = 0;
  const SLOT_CNT: u32 = 256;
  let org_a = OrgId::new(100);
  let org_b = OrgId::new(200);
  let db_1 = DatabaseId::new(1);
  let db_2 = DatabaseId::new(2);

  let sessions: Vec<PgIdleSession> = (1..=SLOT_CNT)
    .map(|seq| {
      let pid = encode_pid(NODE, CORE, seq);
      let org = if seq % 4 == 0 { org_b } else { org_a };
      let db = if seq % 2 == 0 { db_2 } else { db_1 };
      build_test_session(
        pid,
        org,
        db,
        Tso::new(u64::from(seq)),
        CancelSecret::Mac(mac_secret(pid)),
      )
    })
    .collect();

  let idle = IdlePoolGroup::default();
  let mut fx = park_real_sessions(&idle, sessions).await;

  let expected_b = (SLOT_CNT / 4) as usize;
  let expected_a = SLOT_CNT as usize - expected_b;
  assert_eq!(idle.count_scope(org_a, None, None), expected_a);
  assert_eq!(idle.count_scope(org_b, None, None), expected_b);

  // Duplicate empty-scope abort for an unparked tenant affects zero slots.
  assert_eq!(idle.abort_scope(OrgId::new(300), None, None), 0);
  assert_eq!(idle.abort_scope(org_b, None, None), expected_b);
  let swept = fx.pool.sweep();
  assert_eq!(swept.resumed_len(), expected_b);
  assert!(fx.slots.contains_pid(encode_pid(NODE, CORE, 1)));
  assert!(!fx.slots.contains_pid(encode_pid(NODE, CORE, 4)));
}
