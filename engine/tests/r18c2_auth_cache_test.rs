//! Tests for r18c2: zero-IO warm PG logins, frozen-account invalidation,
//! single-TSO concurrent snapshot loads, and `SingleFlight` coalescing.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_admin_core::{AdminIdentity, FrozenAdminSpi};
use anydb_base::{
  AdaptiveWindow, EngineKind, KeyspaceId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::RoleMember;
use anydb_pg_engine::{EngineCtx, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, spawn_local, sync::Notify, time::timeout};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  tso_cnt: Rc<Cell<u64>>,
  get_cnt: Rc<Cell<u64>>,
  scan_cnt: Rc<Cell<u64>>,
  gate_active: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
}

impl CountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      tso_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      scan_cnt: Rc::new(Cell::new(0)),
      gate_active: Rc::new(Cell::new(false)),
      entered: Rc::new(Notify::new()),
      resume: Rc::new(Notify::new()),
    }
  }

  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_cnt.set(0);
    self.scan_cnt.set(0);
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }
  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }
  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }
  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }
  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }
  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }
  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }
  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }
  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }
  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }
  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }
  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get() + 1);
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    if self.gate_active.replace(false) {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.scan(req).await
  }
  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan_reverse(req).await
  }
  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self.inner.get_store_safe_ts(store_id, start, end, budget, now).await
  }
  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }
  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }
  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }
  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

type TestSetup = (Rc<EngineCtx<CountingClient>>, CountingClient);

fn setup() -> Result<TestSetup, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let client = CountingClient::new(MockTiKvClient::new(cluster, keyspace));
  let engine = Rc::new(EngineCtx::from_backend(client.clone(), &cfg)?);
  Ok((engine, client))
}

fn platform_identity(org_id: anydb_base::OrgId) -> AdminIdentity {
  AdminIdentity {
    org_id,
    org_name: String::from("anydb"),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

#[test]
fn warm_pg_login_performs_zero_kv_reads_and_zero_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, client) = setup()?;
    let (org, db, _role) = engine
      .seed("warm_org", "warm_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("warm_org"))?;
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "alice",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    // First login warms auth, frozen, org snapshot, DB, and role default caches.
    let lookup = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    // Subsequent warm logins must issue 0 TiKV reads and 0 PD TSOs.
    client.reset();
    for _ in 0..8 {
      let warm = auth
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await?;
      engine
        .validate_session_access(&warm.identity, false, TimeoutBudget::empty())
        .await
        .map_err(|d| d.message.to_string())?;
    }
    assert_eq!(client.tso_cnt.get(), 0, "warm login must consume 0 PD TSOs");
    assert_eq!(client.get_cnt.get(), 0, "warm login must consume 0 TiKV Gets");
    assert_eq!(client.scan_cnt.get(), 0, "warm login must consume 0 TiKV Scans");
    Ok(())
  }))
}

#[test]
fn frozen_account_invalidation_rejects_and_restores_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, client) = setup()?;
    let (org, db, role) = engine
      .seed("frz_org", "frz_db", "bob", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("frz_org"))?;
    let plane = engine.admin_plane();
    let plat = platform_identity(org.org_id);
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "bob",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let token = abort.token();

    let lookup = auth.resolve_auth(&req, TimeoutBudget::empty(), &token).await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;

    assert!(
      plane
        .freeze_account(&plat, role.name.as_str(), org.org_id, TimeoutBudget::empty())
        .await?
    );
    assert!(auth.resolve_auth(&req, TimeoutBudget::empty(), &token).await.is_err());
    assert!(
      engine
        .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
        .await
        .is_err()
    );

    assert!(
      plane
        .unfreeze_account(&plat, role.name.as_str(), org.org_id, TimeoutBudget::empty())
        .await?
    );
    client.reset();
    let restored = auth.resolve_auth(&req, TimeoutBudget::empty(), &token).await?;
    engine
      .validate_session_access(&restored.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;
    Ok(())
  }))
}

#[test]
fn single_flight_coalesces_concurrent_cold_org_snapshot_loads_to_one_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, client) = setup()?;
    let (org, db, alice) = engine
      .seed("sf_org", "sf_db", "alice", TimeoutCeiling::default())
      .await?;
    let team = engine
      .create_role(
        org.org_id,
        db.db_id,
        "team",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    engine
      .grant_role_member(
        &RoleMember {
          org_id: org.org_id,
          engine: EngineKind::Pg,
          role_id: team.role_id,
          member_id: alice.role_id,
          admin_option: false,
          inherit_option: true,
          set_option: true,
        },
        TimeoutBudget::empty(),
      )
      .await?;

    // Verify on-demand role closure loads transitive roles at a single PD TSO.
    engine.invalidate_org_cache(org.org_id);
    client.reset();
    let closure = engine
      .load_role_closure(org.org_id, alice.role_id, TimeoutBudget::empty())
      .await?;
    assert!(closure.contains(&alice.role_id));
    assert!(closure.contains(&team.role_id));
    assert_eq!(client.tso_cnt.get(), 1, "load_role_closure uses a single PD TSO");

    // Now test concurrent `validate_session_access` coalescing through `org_snapshot`.
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("sf_org"))?;
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: "alice",
      database_name: db.name.as_str(),
      org_hint: Some(org.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_org: Some(org.name.as_str()),
    };
    let abort = AbortSource::new();
    let lookup = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
      .await?;
    engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await
      .map_err(|d| d.message.to_string())?;
    // Evict `_sys` org snapshot via `alter_role`.
    engine.alter_role(&alice).await?;
    client.reset();
    client.gate_active.set(true);

    let mut auth_handles = Vec::new();
    for _ in 0..4 {
      let eng = Rc::clone(&engine);
      let id = lookup.identity.clone();
      auth_handles.push(spawn_local(async move {
        eng.validate_session_access(&id, false, TimeoutBudget::empty())
          .await
      }));
    }
    timeout(Duration::from_millis(200), client.entered.notified()).await?;
    client.resume.notify_one();
    for h in auth_handles {
      assert!(h.await?.is_ok());
    }
    assert_eq!(
      client.tso_cnt.get(),
      1,
      "concurrent cold org_snapshot loads must coalesce onto a single PD TSO"
    );
    Ok(())
  }))
}
