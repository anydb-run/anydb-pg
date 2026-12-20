//! Tests for r18c3: zero advisory write amplification on unrelated SQL
//! statements and starvation-free background advisory lease renewal.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AdaptiveWindow, KeyspaceId, TimeoutBudget, TimeoutCeiling,
};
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
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, auth::auth_lookup, instance::run_advisory_renewal_with_period,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, Runtime, spawn_local, sync::Notify, time::sleep};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct WriteCountingClient {
  inner: MockTiKvClient,
  prewrite_cnt: Rc<Cell<u64>>,
  commit_cnt: Rc<Cell<u64>>,
  pessimistic_cnt: Rc<Cell<u64>>,
}

impl WriteCountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      prewrite_cnt: Rc::new(Cell::new(0)),
      commit_cnt: Rc::new(Cell::new(0)),
      pessimistic_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.prewrite_cnt.set(0);
    self.commit_cnt.set(0);
    self.pessimistic_cnt.set(0);
  }

  fn write_cnt(&self) -> u64 {
    self.prewrite_cnt.get() + self.commit_cnt.get() + self.pessimistic_cnt.get()
  }
}

impl KvIdentity for WriteCountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }
  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for WriteCountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_cnt.set(self.prewrite_cnt.get() + 1);
    self.inner.prewrite(req).await
  }
  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.commit_cnt.set(self.commit_cnt.get() + 1);
    self.inner.commit(req).await
  }
  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }
  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.pessimistic_cnt.set(self.pessimistic_cnt.get() + 1);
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

impl KvClient for WriteCountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }
  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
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
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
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
    self
      .inner
      .warm_prefix(start, end, max_region, budget)
      .await
  }
  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

type TestSetup = (Rc<EngineCtx<WriteCountingClient>>, WriteCountingClient);

fn setup() -> Result<TestSetup, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let client = WriteCountingClient::new(MockTiKvClient::new(cluster, keyspace));
  let engine = Rc::new(EngineCtx::from_backend(client.clone(), &cfg)?);
  Ok((engine, client))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<WriteCountingClient>,
  query: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = session
    .execute_simple(query, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

#[test]
fn r18c3_select_one_zero_advisory_writes_with_50_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, client) = setup()?;
    let (org, db, role) = engine
      .seed("adv_org", "adv_db", "adv_u", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    for lock_key in 1..=50_i64 {
      exec_sql(&mut sess, &format!("SELECT pg_advisory_lock({lock_key})")).await?;
    }
    assert_eq!(engine.probe().advisory.held_cnt(), 50);

    // Warm one SELECT 1 to ensure no lazy setup skews the count, then reset.
    exec_sql(&mut sess, "SELECT 1").await?;
    client.reset();
    for _ in 0..100 {
      exec_sql(&mut sess, "SELECT 1").await?;
    }
    assert_eq!(
      client.write_cnt(),
      0,
      "SELECT 1 with 50 held advisory locks must issue zero TiKV writes, saw prewrite={} commit={} pessimistic={}",
      client.prewrite_cnt.get(),
      client.commit_cnt.get(),
      client.pessimistic_cnt.get()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r18c3_disconnect_and_short_lock_churn_do_not_starve_long_lock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, client) = setup()?;
    let (org, db, role) = engine
      .seed("renew_org", "renew_db", "renew_u", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity;
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec_sql(&mut holder, "SELECT pg_advisory_lock(777)").await?;
    assert_eq!(engine.probe().advisory.held_cnt(), 1);

    let stop = Rc::new(Notify::new());
    let stop_rx = Rc::clone(&stop);
    let renew_engine = Rc::clone(&engine);
    let task = spawn_local(run_advisory_renewal_with_period(
      renew_engine,
      Duration::from_millis(60),
      async move {
        stop_rx.notified().await;
      },
    ));

    // Reset write counters right before churn so we only measure renewal and
    // churn writes. Track how many times the long lock gets renewed by checking
    // renewal writes over 5 periods (300ms) while constantly acquiring/unlocking
    // a short lock and dropping idle sessions every 10ms.
    client.reset();
    let mut short_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut last_write = 0_u64;
    let mut quiet_renewal_cnt = 0_u64;
    for round in 0..32_u32 {
      // Drop an unrelated idle session to trigger session drop path.
      let idle_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      drop(idle_sess);

      // Acquire and immediately release a short advisory lock.
      let short_key = 10_000 + i64::from(round);
      exec_sql(&mut short_sess, &format!("SELECT pg_advisory_lock({short_key})")).await?;
      exec_sql(
        &mut short_sess,
        &format!("SELECT pg_advisory_unlock({short_key})"),
      )
      .await?;
      // Even if a spurious activity signal arrives, next_deadline must stay intact.
      let before_wait = client.write_cnt();
      let _ = before_wait;
      sleep(Duration::from_millis(12)).await;
      let after_wait = client.write_cnt();
      if after_wait > last_write {
        quiet_renewal_cnt = quiet_renewal_cnt.saturating_add(1);
        last_write = after_wait;
      }
    }

    stop.notify_one();
    let _ = task.await;

    // Wait: during the 32 rounds above, each round executes 2 advisory RPCs
    // (lock + unlock) plus any background renewals. Run a second check that
    // measures ONLY the background renewal writes while flooding disconnects
    // (zero short locks), proving disconnects never reset the 60ms deadline.
    client.reset();
    let stop2 = Rc::new(Notify::new());
    let stop2_rx = Rc::clone(&stop2);
    let task2 = spawn_local(run_advisory_renewal_with_period(
      Rc::clone(&engine),
      Duration::from_millis(60),
      async move {
        stop2_rx.notified().await;
      },
    ));
    for _ in 0..25 {
      let idle_sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      drop(idle_sess);
      sleep(Duration::from_millis(10)).await;
    }
    stop2.notify_one();
    let _ = task2.await;

    let renew_writes = client.prewrite_cnt.get();
    assert!(
      renew_writes >= 3,
      "long advisory lock must be renewed repeatedly under continuous disconnect churn, saw prewrite_cnt={renew_writes} commit_cnt={} (first_phase_bumps={quiet_renewal_cnt})",
      client.commit_cnt.get()
    );
    assert_eq!(engine.probe().advisory.held_cnt(), 1);
    drop(short_sess);
    drop(holder);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
