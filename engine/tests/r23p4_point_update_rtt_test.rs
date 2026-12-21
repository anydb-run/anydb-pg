//! Regression tests for concurrent first-RTT autocommit point updates,
//! conflict fallbacks, hot-lease fence suppression, and pipeline atomicity.

use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyLi, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, LockedKey, ReadMode, Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_pg_engine::{AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{AnyDbConfig, CdcFeedSpi, CdcOpen, Result as RuntimeResult, RuntimeCdcFeed};
use anydb_runtime_mock::MockCdcFeed;
use hio::{
  MockRuntime,
  sync::{AbortSource, AbortToken},
  time::sleep,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn first_cell_text(out: ExecOutput<'_>) -> Option<String> {
  match out {
    ExecOutput::RowSet(batch) => batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map(|raw| String::from_utf8_lossy(raw).into_owned()),
    _ => None,
  }
}

fn cmd_tag(out: ExecOutput<'_>) -> Option<String> {
  match out {
    ExecOutput::Command { cmd_tag } => Some(cmd_tag.into_owned()),
    _ => None,
  }
}

#[derive(Default)]
struct TraceState {
  tso_cnt: u32,
  get_li: Vec<(u64, ReadMode, usize)>,
  prewrite_li: Vec<(bool, usize)>,
  commit_cnt: u32,
  pessimistic_cnt: u32,
  measure_overlap: bool,
  round1_inflight: u32,
  max_round1_inflight: u32,
  lock_max_ts_once: bool,
  prewrite_write_conflict_once: bool,
}

impl TraceState {
  fn reset_counters(&mut self, measure_overlap: bool) {
    self.tso_cnt = 0;
    self.get_li.clear();
    self.prewrite_li.clear();
    self.commit_cnt = 0;
    self.pessimistic_cnt = 0;
    self.measure_overlap = measure_overlap;
    self.round1_inflight = 0;
    self.max_round1_inflight = 0;
  }
}

#[derive(Clone)]
struct TraceClient {
  inner: MockTiKvClient,
  state: Rc<RefCell<TraceState>>,
}

impl TraceClient {
  fn new(inner: MockTiKvClient) -> (Self, Rc<RefCell<TraceState>>) {
    let state = Rc::new(RefCell::new(TraceState::default()));
    (
      Self {
        inner,
        state: Rc::clone(&state),
      },
      state,
    )
  }

  fn dummy_lock(key: Vec<u8>) -> LockedKey {
    LockedKey {
      key: key.clone(),
      lock_ts: 1,
      primary: key,
      ttl: 1_000,
      lock_type: 0,
      min_commit_ts: 0,
      use_async_commit: false,
      secondary_li: Vec::new(),
      txn_size: 1,
      for_update_ts: 0,
      shared_lock_li: Vec::new(),
    }
  }
}

impl KvIdentity for TraceClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for TraceClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let inject = {
      let mut state = self.state.borrow_mut();
      state
        .prewrite_li
        .push((req.try_one_pc, req.mutation_li.len()));
      if state.prewrite_write_conflict_once {
        state.prewrite_write_conflict_once = false;
        Some(KvError::WriteConflict {
          conflict_ts: req.start_ts.saturating_add(1),
        })
      } else {
        None
      }
    };
    if let Some(err) = inject {
      return Err(err);
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.state.borrow_mut().commit_cnt += 1;
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.state.borrow_mut().pessimistic_cnt += 1;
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for TraceClient {
  async fn tso(&self) -> KvResult<u64> {
    let measure = {
      let mut state = self.state.borrow_mut();
      state.tso_cnt += 1;
      if state.measure_overlap {
        state.round1_inflight += 1;
        state.max_round1_inflight = state.max_round1_inflight.max(state.round1_inflight);
      }
      state.measure_overlap
    };
    if measure {
      sleep(Duration::from_millis(5)).await;
    }
    let res = self.inner.tso().await;
    if measure {
      self.state.borrow_mut().round1_inflight -= 1;
    }
    res
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    let (measure, lock_key) = {
      let mut state = self.state.borrow_mut();
      state.get_li.push((req.ts, req.mode, req.key_li.len()));
      let measure = state.measure_overlap && req.ts == u64::MAX;
      if measure {
        state.round1_inflight += 1;
        state.max_round1_inflight = state.max_round1_inflight.max(state.round1_inflight);
      }
      let lock_key = if req.ts == u64::MAX && state.lock_max_ts_once {
        state.lock_max_ts_once = false;
        req.key_li.first().cloned()
      } else {
        None
      };
      (measure, lock_key)
    };
    if measure {
      sleep(Duration::from_millis(5)).await;
    }
    let res = match lock_key {
      Some(key) => Err(KvError::KeyLocked(Box::new(Self::dummy_lock(key)))),
      None => self.inner.get(req).await,
    };
    if measure {
      self.state.borrow_mut().round1_inflight -= 1;
    }
    res
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key(req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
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
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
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

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    None
  }
}

struct TraceCdcFeed(MockCdcFeed);

impl CdcFeedSpi for TraceCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.0.next().await
  }

  fn abort(&mut self) {
    self.0.abort();
  }
}

impl CdcOpen<TraceClient> for TraceCdcFeed {
  fn open(
    client: &TraceClient,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self(MockCdcFeed::new(
      client.inner.cluster().clone(),
      keyspace.clone(),
      cfg,
    ))))
  }
}

async fn setup() -> Result<
  (
    AnyDbInstance<TraceClient, TraceCdcFeed, MockCluster>,
    EmbedSqlSession<TraceClient>,
    EmbedSqlSession<TraceClient>,
    Rc<RefCell<TraceState>>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let (client, trace) = TraceClient::new(MockTiKvClient::new(cluster.clone(), keyspace));
  let engine = EngineCtx::from_backend(client, &cfg)?;
  let instance =
    AnyDbInstance::from_engine(cfg, engine, &PluginSet::new(), Tso::ZERO, Rc::new(cluster)).await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let peer = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT, n INT); \
         INSERT INTO kv VALUES ('k1', 'v1', 1), ('k2', 'v2', 10)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, session, peer, trace))
}

async fn run_ext<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  portal: &str,
  stmt: &str,
  param_li: &[Option<&[u8]>],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<String>, String> {
  let fmt = [FormatCode::Text];
  sql(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &fmt,
        param_val_li: param_li,
        result_format_li: &fmt,
      })
      .await,
  )?;
  let out = sql(session.execute_portal(portal, 0, budget, abort).await)?;
  Ok(cmd_tag(out))
}

#[test]
fn point_update_overlaps_tso_and_max_ts_read_with_one_pc_and_hot_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, trace) = setup().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    // Publish a live node lease, then warm plan cache, txid allocator, and
    // schema-fence proof before measuring.
    instance.engine_handle().publish_node_lease(budget).await?;
    sql(
      session
        .parse(
          "upd",
          "UPDATE kv SET v = $1 WHERE k = $2",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm plan cache, txid allocator, and schema lease before measuring.
    sql(
      session
        .execute_simple("UPDATE kv SET v = 'warm' WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let warm_p: [Option<&[u8]>; 2] = [Some(b"warm2"), Some(b"k1")];
    let _ = run_ext(&mut session, "pw", "upd", &warm_p, budget, &abort).await?;
    sql(session.sync(true).await)?;

    // 1. Single-statement implicit extended UPDATE under hot lease:
    // 1 TSO + 1 concurrent u64::MAX Leader Get + 1 1PC prewrite and no extra fence Get.
    trace.borrow_mut().reset_counters(true);
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_ext: [Option<&[u8]>; 2] = [Some(b"ext1"), Some(b"k1")];
    let tag = run_ext(&mut session, "p1", "upd", &p_ext, budget, &abort).await?;
    assert_eq!(tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    {
      let st = trace.borrow();
      assert_eq!(
        st.tso_cnt, 1,
        "single-stmt extended UPDATE must allocate exactly 1 TSO"
      );
      assert_eq!(st.get_li, vec![(u64::MAX, ReadMode::Leader, 1)]);
      assert_eq!(
        st.max_round1_inflight, 2,
        "tso() and u64::MAX Get must overlap concurrently"
      );
      assert_eq!(
        st.prewrite_li,
        vec![(true, 1)],
        "must commit via single-mutation 1PC prewrite"
      );
      assert_eq!(st.commit_cnt, 0);
      assert_eq!(st.pessimistic_cnt, 0);
    }

    // 2. Repeated single-statement extended UPDATE under hot lease keeps
    // exact 1 TSO + 1 u64::MAX Get + 1 1PC prewrite (no extra fence check).
    trace.borrow_mut().reset_counters(true);
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_ext2: [Option<&[u8]>; 2] = [Some(b"ext2"), Some(b"k1")];
    let tag2 = run_ext(&mut session, "p2", "upd", &p_ext2, budget, &abort).await?;
    assert_eq!(tag2.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    {
      let st = trace.borrow();
      assert_eq!(
        st.tso_cnt, 1,
        "hot-lease extended UPDATE must allocate exactly 1 TSO"
      );
      assert_eq!(st.get_li, vec![(u64::MAX, ReadMode::Leader, 1)]);
      assert_eq!(
        st.max_round1_inflight, 2,
        "tso() and u64::MAX Get must overlap concurrently"
      );
      assert_eq!(
        st.prewrite_li,
        vec![(true, 1)],
        "must commit via single-mutation 1PC prewrite"
      );
      assert_eq!(st.commit_cnt, 0);
      assert_eq!(st.pessimistic_cnt, 0);
    }

    // 3. Missing row returns UPDATE 0 with zero prewrite/commit.
    trace.borrow_mut().reset_counters(false);
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let p_miss: [Option<&[u8]>; 2] = [Some(b"ghost"), Some(b"nope")];
    let miss_tag = run_ext(&mut session, "pm", "upd", &p_miss, budget, &abort).await?;
    assert_eq!(miss_tag.as_deref(), Some("UPDATE 0"));
    sql(session.sync(true).await)?;
    {
      let st = trace.borrow();
      assert!(st.prewrite_li.is_empty(), "missing row must not prewrite");
      assert_eq!(st.commit_cnt, 0);
      assert_eq!(st.pessimistic_cnt, 0);
    }

    let got = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("ext2")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn point_update_fallbacks_and_multi_stmt_pipeline_atomicity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, trace) = setup().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      session
        .parse(
          "inc",
          "UPDATE kv SET n = n + 1 WHERE k = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    // Publish a live node lease, then warm plan cache, txid allocator, and
    // schema-fence proof before measuring.
    instance.engine_handle().publish_node_lease(budget).await?;
    sql(
      session
        .parse(
          "upd",
          "UPDATE kv SET v = $1 WHERE k = $2",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "bulk_upd",
          "UPDATE kv SET n = n + 100 WHERE k IN ($1, $2)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm plan cache, txid allocator, and schema-fence proof without mutating
    // k1.v ("v1") or k1.n (1) asserted later in the test.
    sql(
      session
        .execute_simple("UPDATE kv SET v = 'v1' WHERE k = 'k1'", budget, &abort)
        .await,
    )?;

    // 1. KeyLocked on u64::MAX Get falls back cleanly to pessimistic lock path
    // reusing the start_ts already allocated by the overlapped tso().
    trace.borrow_mut().reset_counters(false);
    trace.borrow_mut().lock_max_ts_once = true;
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let kl_tag = run_ext(&mut session, "p_kl", "inc", &k1, budget, &abort).await?;
    assert_eq!(kl_tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert_eq!(
      trace.borrow().tso_cnt,
      1,
      "KeyLocked fallback must reuse overlapped start_ts without an extra tso()"
    );
    assert!(
      trace.borrow().pessimistic_cnt >= 1,
      "KeyLocked must trigger pessimistic fallback"
    );

    // 2. WriteConflict on optimistic 1PC prewrite falls back without lost update
    // and fetches a fresh start_ts for the pessimistic retry.
    trace.borrow_mut().reset_counters(false);
    trace.borrow_mut().prewrite_write_conflict_once = true;
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let tag = run_ext(&mut session, "p_wc", "inc", &k1, budget, &abort).await?;
    assert_eq!(tag.as_deref(), Some("UPDATE 1"));
    sql(session.sync(true).await)?;
    assert!(
      trace.borrow().tso_cnt >= 2,
      "WriteConflict fallback must allocate a fresh start_ts"
    );
    assert!(
      trace.borrow().pessimistic_cnt >= 1,
      "WriteConflict on 1PC prewrite must trigger pessimistic fallback"
    );
    let got_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("3")
    );

    // 3. Multi-statement implicit extended pipeline (2 UPDATEs) rolls back atomically on sync(false).
    let both_k: [Option<&[u8]>; 2] = [Some(b"k1"), Some(b"k2")];
    let upd_k2: [Option<&[u8]>; 2] = [Some(b"rolled_back"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_ext(&mut session, "b1", "bulk_upd", &both_k, budget, &abort).await?;
    let _ = run_ext(&mut session, "b2", "upd", &upd_k2, budget, &abort).await?;
    sql(session.sync(false).await)?;
    let after_rb_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_rb_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("3")
    );
    let after_rb_v = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_rb_v
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );

    // 4. Multi-statement implicit extended pipeline commits both UPDATEs atomically on sync(true).
    let upd_k2_ok: [Option<&[u8]>; 2] = [Some(b"committed"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_ext(&mut session, "c1", "bulk_upd", &both_k, budget, &abort).await?;
    let _ = run_ext(&mut session, "c2", "upd", &upd_k2_ok, budget, &abort).await?;
    // Peer must not observe partial updates before Sync.
    let before_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_sync
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );
    sql(session.sync(true).await)?;
    let after_sync_n = sql(
      peer
        .execute_simple("SELECT n FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync_n
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("103")
    );
    let after_sync_v = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync_v
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("committed")
    );

    // 5. Explicit BEGIN with 2 point UPDATEs keeps both uncommitted until COMMIT.
    let e1: [Option<&[u8]>; 2] = [Some(b"exp1"), Some(b"k1")];
    let e2: [Option<&[u8]>; 2] = [Some(b"exp2"), Some(b"k2")];
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let _ = run_ext(&mut session, "e1", "upd", &e1, budget, &abort).await?;
    let _ = run_ext(&mut session, "e2", "upd", &e2, budget, &abort).await?;
    let mid = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      mid.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("v1")
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;
    let end1 = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      end1.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("exp1")
    );
    let end2 = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      end2.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("exp2")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
