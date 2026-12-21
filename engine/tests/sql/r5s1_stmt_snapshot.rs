//! One `READ COMMITTED` statement must give local reads and pushed DAG reads
//! the same snapshot. A recording backend observes both timestamps.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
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
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct RecordLog {
  max_tso: Cell<u64>,
  last_copr_ts: Cell<u64>,
  copr_cnt: Cell<usize>,
  last_read_ts: Cell<u64>,
  read_cnt: Cell<usize>,
}

#[derive(Clone)]
struct RecordingClient {
  inner: MockTiKvClient,
  log: Rc<RecordLog>,
}

impl KvIdentity for RecordingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordingClient {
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

impl KvClient for RecordingClient {
  async fn tso(&self) -> KvResult<u64> {
    let ts = self.inner.tso().await?;
    self.log.max_tso.set(self.log.max_tso.get().max(ts));
    Ok(ts)
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if !matches!(
      req.request_source.as_deref(),
      Some("internal_catalog" | "internal_stats")
    ) {
      self.log.last_read_ts.set(req.ts);
      self
        .log
        .read_cnt
        .set(self.log.read_cnt.get().saturating_add(1));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !matches!(
      req.request_source.as_str(),
      "internal_catalog" | "internal_stats"
    ) {
      self.log.last_read_ts.set(req.ts);
      self
        .log
        .read_cnt
        .set(self.log.read_cnt.get().saturating_add(1));
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !matches!(
      req.request_source.as_str(),
      "internal_catalog" | "internal_stats"
    ) {
      self.log.last_read_ts.set(req.ts);
      self
        .log
        .read_cnt
        .set(self.log.read_cnt.get().saturating_add(1));
    }
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: anydb_kv::ScanLockReq) -> KvResult<anydb_kv::ScanLockResp> {
    self.inner.scan_lock(req).await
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
    self.log.last_copr_ts.set(req.start_ts);
    self
      .log
      .copr_cnt
      .set(self.log.copr_cnt.get().saturating_add(1));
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

struct Fixture {
  log: Rc<RecordLog>,
  session_a: EmbedSqlSession<RecordingClient>,
  session_b: EmbedSqlSession<RecordingClient>,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let base = MockTiKvClient::new(cluster, keyspace);
    let log = Rc::new(RecordLog::default());
    let mut engine = EngineCtx::from_backend(
      RecordingClient {
        inner: base.clone(),
        log: Rc::clone(&log),
      },
      &cfg,
    )?;
    engine.install_copr_client(Rc::new(CoprClient::new(RecordingClient {
      inner: base,
      log: Rc::clone(&log),
    })));
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let session_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org.clone(), database.clone(), role.clone()).identity,
    );
    let session_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org, database, role).identity,
    );
    Ok(Self {
      log,
      session_a,
      session_b,
    })
  }
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn exec_ok(
  session: &mut EmbedSqlSession<RecordingClient>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

#[test]
fn read_committed_pushdown_uses_the_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE snap (id int8 PRIMARY KEY, grp int4, name text)",
      "CREATE INDEX snap_grp ON snap (grp)",
      "INSERT INTO snap VALUES (1, 1, 'a')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL READ COMMITTED").await?;
    exec_ok(&mut f.session_a, "SELECT id FROM snap WHERE id > 0").await?;

    exec_ok(&mut f.session_b, "INSERT INTO snap VALUES (2, 1, 'b')").await?;
    let tso_after_commit = f.log.max_tso.get();

    let copr_before = f.log.copr_cnt.get();
    let read_before = f.log.read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap WHERE id > 0").await?;
    let copr_ts = f.log.last_copr_ts.get();
    assert!(
      f.log.copr_cnt.get() > copr_before,
      "the second statement did not reach the coprocessor"
    );
    assert!(
      copr_ts > tso_after_commit,
      "pushdown reused transaction start {copr_ts} instead of a newer statement snapshot \
       (latest tso before the statement was {tso_after_commit})"
    );
    if f.log.read_cnt.get() > read_before {
      assert_eq!(
        f.log.last_read_ts.get(),
        copr_ts,
        "local read and pushdown used different statement snapshots"
      );
    }

    // An index DAG returns handles and the table backfill reads the rows
    // locally, so both halves of one statement must still share the snapshot.
    let copr_index_before = f.log.copr_cnt.get();
    let read_index_before = f.log.read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id, name FROM snap WHERE grp = 1").await?;
    assert!(
      f.log.copr_cnt.get() > copr_index_before,
      "the index statement did not reach the coprocessor"
    );
    assert!(
      f.log.last_copr_ts.get() > tso_after_commit,
      "index pushdown reused the transaction start snapshot"
    );
    if f.log.read_cnt.get() > read_index_before {
      assert_eq!(
        f.log.last_read_ts.get(),
        f.log.last_copr_ts.get(),
        "index pushdown and its table backfill used different snapshots"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn repeatable_read_pushdown_keeps_the_transaction_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE snap_rr (id int8 PRIMARY KEY, grp int4, name text)",
      "CREATE INDEX snap_rr_grp ON snap_rr (grp)",
      "INSERT INTO snap_rr VALUES (1, 1, 'a')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let first_read_before = f.log.read_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap_rr WHERE id = 1").await?;
    assert!(f.log.read_cnt.get() > first_read_before);
    let txn_snapshot = f.log.last_read_ts.get();

    exec_ok(&mut f.session_b, "INSERT INTO snap_rr VALUES (2, 1, 'b')").await?;
    let copr_before = f.log.copr_cnt.get();
    exec_ok(&mut f.session_a, "SELECT id FROM snap_rr WHERE id > 0").await?;
    assert!(f.log.copr_cnt.get() > copr_before);
    assert_eq!(
      f.log.last_copr_ts.get(),
      txn_snapshot,
      "repeatable read pushdown must keep the transaction snapshot"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
