//! Regression tests for the zero-txn point-select fast path and single-TSO
//! snapshot reuse across extended-query pipelines and explicit transactions.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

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

async fn setup_kv() -> Result<
  (
    MockCluster,
    AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>,
    EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), &cfg)?;
  let instance = AnyDbInstance::from_engine(
    cfg,
    engine,
    &PluginSet::new(),
    Tso::ZERO,
    Rc::new(cluster.clone()),
  )
  .await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let mut session = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('k1', 'v1')",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((cluster, instance, session))
}

#[test]
fn extended_point_select_uses_single_tso_and_preserves_pipeline_and_explicit_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, instance, mut session) = setup_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let text_fmt = [FormatCode::Text];

    // Prepare statements outside the measured TSO assertions.
    sql(
      session
        .parse("sel", "SELECT v FROM kv WHERE k = $1", &[], budget, &abort)
        .await,
    )?;
    sql(
      session
        .parse(
          "ins",
          "INSERT INTO kv (k, v) VALUES ($1, $2)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Warm the prepared plan once so the measured execution only covers the
    // read fast path itself.
    let warm_param: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "pw",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &warm_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let warm_out = sql(session.execute_portal("pw", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(warm_out).as_deref(), Some("v1"));
    sql(session.sync(true).await)?;

    // 1. Implicit extended pipeline with a single PK point SELECT must take the
    // zero-txn, zero-TSO fast path (0 TSO total, 0 scans).
    let scan_before = cluster.scan_call_cnt();
    let ts_before = cluster.tso_one();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p1",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &warm_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let out = sql(session.execute_portal("p1", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(out).as_deref(), Some("v1"));
    sql(session.sync(true).await)?;
    let ts_after = cluster.tso_one();
    let fast_tso = (ts_after & 0x3_ffff) - (ts_before & 0x3_ffff) - 1;
    assert_eq!(
      fast_tso, 0,
      "implicit extended point select should use 0 TSO via u64::MAX read"
    );
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      0,
      "implicit extended point select should bypass table scan"
    );

    // 2. Multi-statement implicit extended pipeline (INSERT then SELECT before
    // sync) must observe the uncommitted write from the same pipeline.
    let ins_param: [Option<&[u8]>; 2] = [Some(b"k2"), Some(b"v2")];
    let k2_param: [Option<&[u8]>; 1] = [Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "pi",
          stmt: "ins",
          param_format_li: &text_fmt,
          param_val_li: &ins_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let _ = sql(session.execute_portal("pi", 0, budget, &abort).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "ps",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &k2_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let vis_out = sql(session.execute_portal("ps", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(vis_out).as_deref(), Some("v2"));
    sql(session.sync(true).await)?;

    // 3. Explicit BEGIN; SELECT ... WHERE k = $1; COMMIT; must return the row
    // and reuse the freshly opened transaction's start_ts (1 TSO, not 2).
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let exp_before = cluster.tso_one();
    sql(
      session
        .bind(BindReq {
          portal: "pe",
          stmt: "sel",
          param_format_li: &text_fmt,
          param_val_li: &k2_param,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let exp_out = sql(session.execute_portal("pe", 0, budget, &abort).await)?;
    assert_eq!(first_cell_text(exp_out).as_deref(), Some("v2"));
    let exp_after = cluster.tso_one();
    let exp_tso = (exp_after & 0x3_ffff) - (exp_before & 0x3_ffff) - 1;
    assert_eq!(
      exp_tso, 1,
      "first select in a fresh explicit transaction should reuse start_ts"
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[derive(Default)]
struct FaultState {
  tso_cnt: u32,
  get_ts_li: Vec<u64>,
  pessimistic_cnt: u32,
  lock_max_ts_once: bool,
  prewrite_write_conflict_once: bool,
  prewrite_conflict_once: bool,
  rc_get_conflict_once: bool,
  pessimistic_write_conflict_once: bool,
}

#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  state: Rc<RefCell<FaultState>>,
}

impl FaultClient {
  fn new(inner: MockTiKvClient) -> (Self, Rc<RefCell<FaultState>>) {
    let state = Rc::new(RefCell::new(FaultState::default()));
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

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let inject = {
      let mut state = self.state.borrow_mut();
      if state.prewrite_write_conflict_once {
        state.prewrite_write_conflict_once = false;
        Some(KvError::WriteConflict {
          conflict_ts: req.start_ts.saturating_add(1),
        })
      } else if state.prewrite_conflict_once {
        state.prewrite_conflict_once = false;
        Some(KvError::Conflict)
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
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let inject = {
      let mut state = self.state.borrow_mut();
      state.pessimistic_cnt += 1;
      if state.pessimistic_write_conflict_once {
        state.pessimistic_write_conflict_once = false;
        // Equal `conflict_ts` forces `TiKvTxn::lock_inner` to return
        // `KvError::WriteConflict` to `execute_update_pessimistic`.
        Some(KvError::WriteConflict {
          conflict_ts: req.for_update_ts,
        })
      } else {
        None
      }
    };
    if let Some(err) = inject {
      return Err(err);
    }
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

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.state.borrow_mut().tso_cnt += 1;
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    let lock_key = {
      let mut state = self.state.borrow_mut();
      state.get_ts_li.push(req.ts);
      if req.ts == u64::MAX && state.lock_max_ts_once {
        state.lock_max_ts_once = false;
        req.key_li.first().cloned()
      } else {
        None
      }
    };
    if let Some(key) = lock_key {
      return Err(KvError::KeyLocked(Box::new(Self::dummy_lock(key))));
    }
    let conflict = {
      let mut state = self.state.borrow_mut();
      if req.mode == ReadMode::RcCheckTs && state.rc_get_conflict_once {
        state.rc_get_conflict_once = false;
        true
      } else {
        false
      }
    };
    if conflict {
      return Err(KvError::Conflict);
    }
    self.inner.get(req).await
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

struct FaultCdcFeed(MockCdcFeed);

impl CdcFeedSpi for FaultCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.0.next().await
  }

  fn abort(&mut self) {
    self.0.abort();
  }
}

impl CdcOpen<FaultClient> for FaultCdcFeed {
  fn open(
    client: &FaultClient,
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

async fn setup_fault_kv() -> Result<
  (
    AnyDbInstance<FaultClient, FaultCdcFeed, MockCluster>,
    EmbedSqlSession<FaultClient>,
    EmbedSqlSession<FaultClient>,
    Rc<RefCell<FaultState>>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let (client, fault_state) = FaultClient::new(MockTiKvClient::new(cluster.clone(), keyspace));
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
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT, n INT); INSERT INTO kv VALUES ('k1', 'v1', 1)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, session, peer, fault_state))
}

async fn run_extended_stmt<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  portal: &str,
  stmt: &str,
  param_li: &[Option<&[u8]>],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<Option<String>, String> {
  let text_fmt = [FormatCode::Text];
  sql(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &text_fmt,
        param_val_li: param_li,
        result_format_li: &text_fmt,
      })
      .await,
  )?;
  let out = sql(session.execute_portal(portal, 0, budget, abort).await)?;
  Ok(first_cell_text(out))
}

#[test]
fn zero_tso_point_select_falls_back_to_tso_on_key_locked() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, _peer, fault_state) = setup_fault_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    sql(
      session
        .parse("sel", "SELECT v FROM kv WHERE k = $1", &[], budget, &abort)
        .await,
    )?;

    // Warm once outside the assertion window.
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pw", "sel", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;

    {
      let mut state = fault_state.borrow_mut();
      state.tso_cnt = 0;
      state.get_ts_li.clear();
      state.lock_max_ts_once = true;
    }
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let out = run_extended_stmt(&mut session, "p1", "sel", &k1, budget, &abort).await?;
    assert_eq!(out.as_deref(), Some("v1"));
    sql(session.sync(true).await)?;

    {
      let state = fault_state.borrow();
      assert_eq!(state.tso_cnt, 1, "KeyLocked fallback must fetch 1 real TSO");
      assert_eq!(state.get_ts_li.len(), 2);
      assert_eq!(state.get_ts_li[0], u64::MAX);
      assert_ne!(state.get_ts_li[1], u64::MAX);
    }

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn implicit_extended_point_update_retries_conflicts_and_preserves_pipeline_semantics() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, mut session, mut peer, fault_state) = setup_fault_kv().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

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
          "inc",
          "UPDATE kv SET n = n + 1 WHERE k = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "ins",
          "INSERT INTO kv (k, v, n) VALUES ($1, $2, $3)",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // 1. Implicit single-statement extended UPDATE takes the optimistic path
    // (0 pessimistic locks when uncontended).
    fault_state.borrow_mut().pessimistic_cnt = 0;
    let upd_a: [Option<&[u8]>; 2] = [Some(b"va"), Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u0", "upd", &upd_a, budget, &abort).await?;
    sql(session.sync(true).await)?;
    assert_eq!(
      fault_state.borrow().pessimistic_cnt,
      0,
      "uncontended implicit extended UPDATE should use optimistic path"
    );

    // 2. WriteConflict on optimistic prewrite and pessimistic lock retries cleanly.
    fault_state.borrow_mut().prewrite_write_conflict_once = true;
    fault_state.borrow_mut().pessimistic_write_conflict_once = true;
    let upd_b: [Option<&[u8]>; 2] = [Some(b"vb"), Some(b"k1")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u1", "upd", &upd_b, budget, &abort).await?;
    sql(session.sync(true).await)?;
    assert!(
      fault_state.borrow().pessimistic_cnt >= 2,
      "WriteConflict on prewrite and lock must retry pessimistically"
    );
    let got = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      got.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("vb")
    );

    // 3. Conflict on optimistic read and prewrite retries without losing update.
    sql(
      peer
        .execute_simple("UPDATE kv SET n = 2 WHERE k = 'k1'", budget, &abort)
        .await,
    )?;
    let k1: [Option<&[u8]>; 1] = [Some(b"k1")];
    fault_state.borrow_mut().rc_get_conflict_once = true;
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u2", "inc", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;
    fault_state.borrow_mut().prewrite_conflict_once = true;
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "u3", "inc", &k1, budget, &abort).await?;
    sql(session.sync(true).await)?;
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
      Some("4")
    );

    // 4. Multi-statement implicit pipeline (INSERT then UPDATE before Sync)
    // stays uncommitted until Sync and commits both atomically.
    let ins_k2: [Option<&[u8]>; 3] = [Some(b"k2"), Some(b"v0"), Some(b"10")];
    let upd_k2: [Option<&[u8]>; 2] = [Some(b"v2"), Some(b"k2")];
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pi", "ins", &ins_k2, budget, &abort).await?;
    let _ = run_extended_stmt(&mut session, "pu", "upd", &upd_k2, budget, &abort).await?;
    let before_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_sync.into_iter().next().and_then(first_cell_text),
      None
    );
    sql(session.sync(true).await)?;
    let after_sync = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_sync
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );

    // 5. Explicit BEGIN; UPDATE; COMMIT; stays locked until COMMIT.
    let upd_exp: [Option<&[u8]>; 2] = [Some(b"ve"), Some(b"k2")];
    sql(session.execute_simple("BEGIN", budget, &abort).await)?;
    let _ = run_extended_stmt(&mut session, "pe", "upd", &upd_exp, budget, &abort).await?;
    let before_commit = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      before_commit
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("v2")
    );
    sql(session.execute_simple("COMMIT", budget, &abort).await)?;
    let after_commit = sql(
      peer
        .execute_simple("SELECT v FROM kv WHERE k = 'k2'", budget, &abort)
        .await,
    )?;
    assert_eq!(
      after_commit
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("ve")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
