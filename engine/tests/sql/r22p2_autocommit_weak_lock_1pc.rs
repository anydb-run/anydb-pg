//! Integration tests for `r22p2`: autocommit weak table locks (`ACCESS SHARE`,
//! `ROW SHARE`, `ROW EXCLUSIVE`) skip durable holder writes and cross-region
//! guard assertions under a live node lease, preserving single-key 1PC.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{parse_table_lock_guard_key, parse_table_lock_holder_key};
use anydb_cdc::InvalidationKey;
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, RuntimeInvalidation, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

const SHARE_MODE: u8 = 4;
const EXCLUSIVE_MODE: u8 = 6;
const ACCESS_EXCLUSIVE_MODE: u8 = 7;

#[derive(Default)]
struct LockIoLog {
  prewrite_cnt: Cell<usize>,
  commit_cnt: Cell<usize>,
  lock_prewrite_cnt: Cell<usize>,
  lock_get_cnt: Cell<usize>,
  lock_scan_cnt: Cell<usize>,
  last_one_pc_ts: Cell<u64>,
}

impl LockIoLog {
  fn reset(&self) {
    self.prewrite_cnt.set(0);
    self.commit_cnt.set(0);
    self.lock_prewrite_cnt.set(0);
    self.lock_get_cnt.set(0);
    self.lock_scan_cnt.set(0);
    self.last_one_pc_ts.set(0);
  }
}

fn is_table_lock_key(key: &[u8]) -> bool {
  parse_table_lock_guard_key(key).is_some() || parse_table_lock_holder_key(key).is_some()
}

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  log: Rc<LockIoLog>,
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
    self.log.prewrite_cnt.set(self.log.prewrite_cnt.get() + 1);
    if req
      .mutation_li
      .iter()
      .any(|entry| is_table_lock_key(&entry.key))
    {
      self
        .log
        .lock_prewrite_cnt
        .set(self.log.lock_prewrite_cnt.get() + 1);
    }
    let resp = self.inner.prewrite(req).await?;
    self.log.last_one_pc_ts.set(resp.one_pc_commit_ts);
    Ok(resp)
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.log.commit_cnt.set(self.log.commit_cnt.get() + 1);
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
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if req.key_li.iter().any(|key| is_table_lock_key(key)) {
      self.log.lock_get_cnt.set(self.log.lock_get_cnt.get() + 1);
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if is_table_lock_key(&req.begin) || req.begin.len() >= 2 && req.begin[0] == b'a' {
      self.log.lock_scan_cnt.set(self.log.lock_scan_cnt.get() + 1);
    }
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
    self.inner.warm_prefix(start, end, max_region, budget).await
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

async fn run_ok(session: &mut EmbedSqlSession<CountingClient>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|e| format!("{sql}: {} ({})", e.message, e.sqlstate))?;
  Ok(())
}

async fn run_sqlstate(
  session: &mut EmbedSqlSession<CountingClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let err = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .err()
    .ok_or_else(|| format!("{sql}: expected error"))?;
  Ok(err.sqlstate.to_string())
}

#[test]
fn warm_autocommit_dml_skips_table_lock_writes_and_keeps_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let base = MockTiKvClient::new(cluster, keyspace);
    let log = Rc::new(LockIoLog::default());
    let mut engine = EngineCtx::from_backend(
      CountingClient {
        inner: base.clone(),
        log: Rc::clone(&log),
      },
      &cfg,
    )?;
    engine.install_copr_client(Rc::new(CoprClient::new(CountingClient {
      inner: base,
      log: Rc::clone(&log),
    })));
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("r22p2_org", "r22p2_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let auth = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut locker = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_ok(
      &mut session,
      "CREATE TABLE weak_1pc (id int4 PRIMARY KEY, v text)",
    )
    .await?;
    run_ok(&mut session, "INSERT INTO weak_1pc VALUES (1, 'init')").await?;
    run_ok(&mut session, "SET lock_timeout = '50ms'").await?;

    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "weak_1pc")
      .map(|entry| entry.meta.table_id.get())
      .ok_or("missing table weak_1pc")?;

    // Publish a live node lease and warm the CDC table-lock snapshot to empty.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(10),
    ));

    // Warm autocommit INSERT, UPDATE, DELETE emit zero table-lock writes,
    // zero table-lock reads, and commit in a single 1PC prewrite.
    for sql in [
      "INSERT INTO weak_1pc VALUES (2, 'alpha')",
      "UPDATE weak_1pc SET v = 'beta' WHERE id = 2",
      "DELETE FROM weak_1pc WHERE id = 2",
    ] {
      log.reset();
      run_ok(&mut session, sql).await?;
      assert_eq!(log.lock_prewrite_cnt.get(), 0, "{sql}: no table-lock write");
      assert_eq!(log.lock_get_cnt.get(), 0, "{sql}: no table-lock get");
      assert_eq!(log.lock_scan_cnt.get(), 0, "{sql}: no table-lock scan");
      assert_eq!(log.prewrite_cnt.get(), 1, "{sql}: single 1PC prewrite");
      assert_eq!(log.commit_cnt.get(), 0, "{sql}: no 2PC commit RPC");
      assert!(log.last_one_pc_ts.get() > 0, "{sql}: must commit via 1PC");
    }

    // Warm autocommit SELECT ... FOR UPDATE (ROW SHARE) also skips durable
    // table-lock holder writes and guard assertions.
    log.reset();
    run_ok(
      &mut session,
      "SELECT v FROM weak_1pc WHERE id = 1 FOR UPDATE",
    )
    .await?;
    assert_eq!(log.lock_prewrite_cnt.get(), 0);
    assert_eq!(log.lock_get_cnt.get(), 0);
    assert_eq!(log.lock_scan_cnt.get(), 0);

    // Concurrent strong locks strictly block autocommit DML.
    for (lock_sql, mask, dml_sql) in [
      (
        "LOCK TABLE weak_1pc IN ACCESS EXCLUSIVE MODE",
        1_u16 << ACCESS_EXCLUSIVE_MODE,
        "UPDATE weak_1pc SET v = 'blocked_ae' WHERE id = 1",
      ),
      (
        "LOCK TABLE weak_1pc IN EXCLUSIVE MODE",
        1_u16 << EXCLUSIVE_MODE,
        "INSERT INTO weak_1pc VALUES (3, 'blocked_ex')",
      ),
      (
        "LOCK TABLE weak_1pc IN SHARE MODE",
        1_u16 << SHARE_MODE,
        "DELETE FROM weak_1pc WHERE id = 1",
      ),
    ] {
      run_ok(&mut locker, "BEGIN").await?;
      run_ok(&mut locker, lock_sql).await?;
      engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::TableLock {
          org_id,
          db_id,
          table_id,
          guard_mask: Some(mask),
        },
        Tso::new(20),
      ));
      let code = run_sqlstate(&mut session, dml_sql).await?;
      assert_eq!(code, "55P03", "{lock_sql} must block {dml_sql}");
      run_ok(&mut locker, "ROLLBACK").await?;
      engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::TableLock {
          org_id,
          db_id,
          table_id,
          guard_mask: Some(0),
        },
        Tso::new(30),
      ));
    }

    // `guard_mask: None` forces fallback to durable TiKV locking.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: None,
      },
      Tso::new(40),
    ));
    log.reset();
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'fallback_none' WHERE id = 1",
    )
    .await?;
    assert!(
      log.lock_prewrite_cnt.get() > 0,
      "guard_mask: None must fall back to durable table-lock path"
    );

    // Expired lease forces fallback to durable TiKV locking even if re-warmed.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(50),
    ));
    engine.probe().kv.expire_table_lock_snapshot();
    log.reset();
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'fallback_exp' WHERE id = 1",
    )
    .await?;
    assert!(
      log.lock_prewrite_cnt.get() > 0,
      "expired lease must fall back to durable table-lock path"
    );

    // Explicit BEGIN transaction keeps durable locking and blocks SHARE mode.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: Some(0),
      },
      Tso::new(60),
    ));
    run_ok(&mut session, "BEGIN").await?;
    run_ok(
      &mut session,
      "UPDATE weak_1pc SET v = 'explicit_tx' WHERE id = 1",
    )
    .await?;
    run_ok(&mut locker, "BEGIN").await?;
    let code = run_sqlstate(&mut locker, "LOCK TABLE weak_1pc IN SHARE MODE NOWAIT").await?;
    assert_eq!(
      code, "55P03",
      "explicit UPDATE must hold durable ROW EXCLUSIVE"
    );
    run_ok(&mut locker, "ROLLBACK").await?;
    run_ok(&mut session, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
