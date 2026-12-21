//! Integration tests for `r22p5`: zero-TSO autocommit `LIMIT` point select
//! and single-region multi-key `BatchPointGet` with lock fallback to real TSO.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  LockedKey, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

#[derive(Default)]
struct ReadProbe {
  tso_cnt: Cell<usize>,
  get_log_li: RefCell<Vec<(usize, u64)>>,
  last_get_key_li: RefCell<Vec<Vec<u8>>>,
  lock_next_max_batch: Cell<bool>,
}

impl ReadProbe {
  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_log_li.borrow_mut().clear();
    self.lock_next_max_batch.set(false);
  }
}

#[derive(Clone)]
struct ProbeClient {
  inner: MockTiKvClient,
  probe: Rc<ReadProbe>,
}

impl KvIdentity for ProbeClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ProbeClient {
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

impl KvClient for ProbeClient {
  async fn tso(&self) -> KvResult<u64> {
    self.probe.tso_cnt.set(self.probe.tso_cnt.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .probe
      .get_log_li
      .borrow_mut()
      .push((req.key_li.len(), req.ts));
    *self.probe.last_get_key_li.borrow_mut() = req.key_li.clone();
    if req.key_li.len() > 1 && req.ts == u64::MAX && self.probe.lock_next_max_batch.replace(false) {
      let key = req.key_li[0].clone();
      return Err(KvError::KeyLocked(Box::new(LockedKey {
        primary: key.clone(),
        key,
        lock_ts: 1,
        ttl: 1_000,
        lock_type: 0,
        min_commit_ts: 0,
        use_async_commit: false,
        secondary_li: Vec::new(),
        txn_size: 1,
        for_update_ts: 0,
        shared_lock_li: Vec::new(),
      })));
    }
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

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_rows(
  session: &mut EmbedSqlSession<ProbeClient>,
  sql: &str,
) -> TestResult<Vec<Vec<String>>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut row_li = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      row_li.push(
        row
          .iter()
          .map(|cell| {
            cell
              .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
              .unwrap_or_else(|| "NULL".to_owned())
          })
          .collect(),
      );
    }
  }
  Ok(row_li)
}

#[test]
fn limit_point_select_and_batch_point_get_zero_tso_with_lock_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let probe = Rc::new(ReadProbe::default());
    let backend = ProbeClient {
      inner: MockTiKvClient::new(cluster.clone(), keyspace.clone()),
      probe: Rc::clone(&probe),
    };
    let engine = Rc::new(EngineCtx::from_backend(backend, cfg.as_inner())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = auth_lookup(org, database, role).identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);

    for stmt in [
      "CREATE TABLE items (id BIGINT PRIMARY KEY, note TEXT NOT NULL)",
      "INSERT INTO items VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    ] {
      let _ = run_rows(&mut session, stmt).await?;
    }

    // Publish a live node lease and warm catalog/table-lock/stats caches once.
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let _ = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 1").await?;
    let _ = run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;

    // 1. `WHERE pk = lit LIMIT 1` emits 0 TSOs and reads at `u64::MAX`.
    probe.reset();
    let r1 = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 1").await?;
    assert_eq!(r1, vec![vec![String::from("one")]]);
    assert_eq!(
      probe.tso_cnt.get(),
      0,
      "LIMIT 1 point select must emit 0 TSOs"
    );
    assert_eq!(*probe.get_log_li.borrow(), vec![(1, u64::MAX)]);

    // 2. `WHERE pk = lit LIMIT 1 OFFSET 0` and `LIMIT 0` also stay on zero-TSO path.
    probe.reset();
    let r2 = run_rows(
      &mut session,
      "SELECT note FROM items WHERE id = 2 LIMIT 1 OFFSET 0",
    )
    .await?;
    assert_eq!(r2, vec![vec![String::from("two")]]);
    assert_eq!(probe.tso_cnt.get(), 0);
    probe.reset();
    let r0 = run_rows(&mut session, "SELECT note FROM items WHERE id = 1 LIMIT 0").await?;
    assert!(r0.is_empty());
    assert_eq!(probe.tso_cnt.get(), 0);

    // 3. Single-region unlocked `IN (...)` emits 0 TSOs and reads at `u64::MAX`.
    probe.reset();
    let mut b_rows = run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;
    b_rows.sort();
    assert_eq!(
      b_rows,
      vec![vec![String::from("one")], vec![String::from("two")]]
    );
    assert_eq!(
      probe.tso_cnt.get(),
      0,
      "unlocked single-region IN must emit 0 TSOs"
    );
    assert_eq!(*probe.get_log_li.borrow(), vec![(2, u64::MAX)]);

    // 4. `IN (...)` encountering a lock on `u64::MAX` falls back to one real TSO read.
    probe.reset();
    probe.lock_next_max_batch.set(true);
    let mut fb_rows = run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;
    fb_rows.sort();
    assert_eq!(
      fb_rows,
      vec![vec![String::from("one")], vec![String::from("two")]]
    );
    assert_eq!(
      probe.tso_cnt.get(),
      1,
      "locked batch read must fall back to 1 TSO"
    );
    {
      let log = probe.get_log_li.borrow();
      assert_eq!(log.len(), 2);
      assert_eq!(log[0], (2, u64::MAX));
      assert_eq!(log[1].0, 2);
      assert_ne!(log[1].1, u64::MAX);
    }

    // 5. After splitting the table region between row keys 1 and 2, `IN (1, 2)` skips `u64::MAX`.
    let mut row_key_li: Vec<Vec<u8>> = probe
      .last_get_key_li
      .borrow()
      .iter()
      .map(|key| keyspace.pack_key(key))
      .collect();
    row_key_li.sort();
    assert_eq!(row_key_li.len(), 2);
    assert!(
      cluster.split_region(&row_key_li[1]).is_some(),
      "expected region split between row keys to succeed"
    );
    probe.reset();
    let mut multi_rows =
      run_rows(&mut session, "SELECT note FROM items WHERE id IN (1, 2)").await?;
    multi_rows.sort();
    assert_eq!(
      multi_rows,
      vec![vec![String::from("one")], vec![String::from("two")]]
    );
    let multi_log = probe.get_log_li.borrow();
    assert!(
      probe.tso_cnt.get() >= 1,
      "multi-region IN must fetch a real TSO instead of reading at u64::MAX"
    );
    assert!(multi_log.iter().all(|&(_, ts)| ts != u64::MAX));

    Ok(())
  }))
}
